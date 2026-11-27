"""Persistence: WAL + CRC + snapshots + crash recovery."""
import random
import re
import subprocess
import time

from conftest import ROOT, clip, ids, items, kill, logs, sh, start, stats, stop, volume_tool, wait_ready, wait_until


def test_durability_kill9_during_copy_loop(cluster):
    """Loop copy -s 1000 times on a; docker kill a at a random moment; restart.
    Every ID the CLI printed must be in list; no gaps in a's seq before the last printed one."""
    proc = subprocess.Popen(
        ["docker", "compose", "exec", "-T", "a", "sh", "-c",
         "for i in $(seq 1000); do clipboard copy -s value-$i || exit 1; done"],
        cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    kill_after = random.randint(100, 600)
    printed = []
    for line in proc.stdout:
        printed.append(line.strip())
        if len(printed) == kill_after:
            kill("a")
            break
    rest = proc.stdout.read()  # anything printed before the kill landed
    printed += [l.strip() for l in rest.splitlines() if l.strip()]
    proc.wait(timeout=30)
    assert printed, "loop printed nothing"
    start("a")
    wait_ready("a", "b")

    have = set(ids("a"))
    missing = [i for i in printed if i not in have]
    assert not missing, f"acknowledged copies lost after kill -9: {missing[:10]}"
    last = max(int(i[1:]) for i in printed)
    seqs = sorted(int(i[1:]) for i in have)
    assert seqs[:last] == list(range(1, last + 1)), "gap in a's sequence before the last printed ID"
    # the peer converges to the same set
    wait_until(lambda: set(ids("b")) == set(ids("a")), 10, msg="b converges")
    print(f"killed after {kill_after} printed IDs; {len(printed)} acknowledged, {len(have)} present after restart")


def _copy_n(node, n, prefix="item"):
    sh(node, f"for i in $(seq {n}); do clipboard copy -s {prefix}-$i >/dev/null || exit 1; done")


def test_torn_wal_tail(cluster):
    """Stop a, cut the last 7 bytes off wal.log, restart: starts, logs the truncation, loses only the cut record."""
    clip("b", "debug", "link", "down")  # keep b from re-teaching a the lost record
    clip("a", "debug", "link", "down")
    _copy_n("a", 10)
    stop("a")
    volume_tool("a", "cut", "/data/wal.log", "7")
    start("a")
    wait_ready("a", peers=False)
    assert ids("a") == sorted(f"a{i}" for i in range(1, 10)), ids("a")
    s = stats("a")["recovery"]
    assert s["truncated_bytes"] > 0 and s["records_replayed"] == 9
    assert re.search(r"WAL recovery: short record at offset \d+, truncating \d+ trailing byte", logs("a"))
    # appends after the truncation land on a clean tail and survive another restart
    assert clip("a", "copy", "-s", "after").stdout.strip() == "a10"
    stop("a")
    start("a")
    wait_ready("a", peers=False)
    assert "a10" in ids("a") and len(ids("a")) == 10


def test_corrupted_record(cluster):
    """Flip one byte in the middle of the last record: the CRC check catches it, same as a torn tail."""
    clip("b", "debug", "link", "down")
    clip("a", "debug", "link", "down")
    _copy_n("a", 10)
    stop("a")
    out = volume_tool("a", "flip", "/data/wal.log").stdout
    assert "flipped" in out
    start("a")
    wait_ready("a", peers=False)
    assert ids("a") == sorted(f"a{i}" for i in range(1, 10))
    assert "CRC mismatch" in logs("a")


def test_lost_record_never_reuses_ids(cluster):
    """If an acknowledged record is lost locally but the peer has it, the node must not reuse its ID."""
    _copy_n("a", 5)
    wait_until(lambda: len(ids("b")) == 5, 10, msg="b has 5 items")
    clip("b", "debug", "link", "down")
    stop("a")
    volume_tool("a", "tear", "/data/wal.log", "ITEM_PUT")
    start("a")
    wait_ready("a", peers=False)
    clip("b", "debug", "link", "up")
    wait_until(lambda: stats("a")["out_connected"], 10, msg="a reconnects")
    new = clip("a", "copy", "-s", "fresh").stdout.strip()
    assert new != "a5", "ID a5 reused although b already holds a different a5"
    assert "WARNING: peer holds my item a5" in logs("a")


def test_snapshot_and_recovery(cluster):
    """Compaction: with a tiny --wal-limit, snapshots are taken; state survives a restart via snapshot + WAL tail."""
    clip("a", "debug", "wal-limit", "64KiB")
    sh("a", "for i in $(seq 300); do clipboard copy -s $(head -c 600 /dev/zero | tr '\\0' x)-$i >/dev/null; done")
    for i in (3, 7, 11):
        clip("a", "rm", f"a{i}")
    assert "snapshot at LSN" in logs("a")
    before = ids("a")
    kill("a")
    start("a")
    wait_ready("a", "b")
    s = stats("a")["recovery"]
    assert s["snapshot_loaded"]
    assert ids("a") == before and len(before) == 297
    wait_until(lambda: ids("b") == before, 10, msg="b converges")


def test_max_string_and_validation(cluster):
    big = "x" * (1024 * 1024 + 1)
    p = subprocess.run(["docker", "compose", "exec", "-T", "a", "clipboard", "copy", "-s", "-"], cwd=ROOT,
                       input=big, capture_output=True, text=True)
    assert p.returncode == 1 and "larger than --max-string" in p.stderr
    p = clip("a", "copy", "-f", "/nonexistent", check=False)
    assert p.returncode == 1 and "No such file" in p.stderr
    p = clip("a", "copy", "-f", "/tmp", check=False)
    assert p.returncode == 1 and "not a regular file" in p.stderr
    p = clip("a", "paste", "a99", check=False)
    assert p.returncode == 1 and "unknown item" in p.stderr
    assert items("a") == []
