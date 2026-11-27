"""Distributed storage: log shipping, catch-up, convergence, conflict rules."""
import subprocess
import time

from conftest import ROOT, clip, ids, items, sh, start, stats, stop, wait_ready, wait_until


def test_string_replicates_immediately(cluster):
    i = clip("a", "copy", "-s", "hello world", "-n", "greet").stdout.strip()
    assert i == "a1"
    wait_until(lambda: ids("b") == ["a1"], 5, msg="b sees a1")
    assert clip("b", "paste", "greet").stdout == "hello world"
    wait_until(lambda: items("a")[0]["state"] == "synced", 5, msg="a1 acked by peer")


def test_catch_up_after_peer_offline(cluster):
    """docker stop b; copy 50 items and rm 5 on a; start b: both list outputs identical within 2 s."""
    stop("b")
    sh("a", "for i in $(seq 50); do clipboard copy -s v$i >/dev/null; done; "
            "for i in 3 9 17 33 49; do clipboard rm a$i >/dev/null; done")
    assert all(i["state"] == "local" for i in items("a"))
    start("b")
    wait_ready("b", peers=False)
    t0 = time.time()
    want = ids("a")
    wait_until(lambda: ids("b") == want, 2.0, interval=0.05, msg="b caught up within 2 s")
    elapsed = time.time() - t0
    assert len(want) == 45
    wait_until(lambda: all(i["state"] == "synced" for i in items("a")), 5, msg="a sees acks")
    assert clip("a", "list").stdout == clip("b", "list").stdout
    print(f"b identical {elapsed:.2f}s after its daemon came up")


def test_concurrent_copies(cluster):
    """Both nodes copy 200 items in parallel: both end with 400 items, same IDs."""
    procs = [subprocess.Popen(["docker", "compose", "exec", "-T", n, "sh", "-c",
                               f"for i in $(seq 200); do clipboard copy -s {n}-$i >/dev/null || exit 1; done"],
                              cwd=ROOT) for n in ("a", "b")]
    for p in procs:
        assert p.wait(timeout=300) == 0
    want = sorted([f"a{i}" for i in range(1, 201)] + [f"b{i}" for i in range(1, 201)])
    wait_until(lambda: ids("a") == want and ids("b") == want, 10, msg="400 items on both")


def test_name_clash(cluster):
    """Stop the link, copy -n x on both, reconnect: paste x refuses and lists both IDs."""
    clip("a", "debug", "link", "down")
    clip("b", "debug", "link", "down")
    clip("a", "copy", "-s", "from a", "-n", "x")
    clip("b", "copy", "-s", "from b", "-n", "x")
    assert clip("a", "paste", "x").stdout == "from a"  # unambiguous while partitioned
    clip("a", "debug", "link", "up")
    clip("b", "debug", "link", "up")
    wait_until(lambda: ids("a") == ["a1", "b1"] and ids("b") == ["a1", "b1"], 10, msg="converged")
    for n in ("a", "b"):
        p = clip(n, "paste", "x", check=False)
        assert p.returncode == 1
        assert "ambiguous name 'x'" in p.stderr and "a1" in p.stderr and "b1" in p.stderr
    assert clip("b", "paste", "b1").stdout == "from b"


def test_remove_wins_and_tombstones_replicate(cluster):
    clip("a", "copy", "-s", "doomed", "-n", "d")
    wait_until(lambda: ids("b") == ["a1"], 5)
    clip("a", "debug", "link", "down")
    clip("b", "rm", "d")  # remove on the non-origin node while partitioned
    assert ids("b") == [] and ids("a") == ["a1"]
    clip("a", "debug", "link", "up")
    wait_until(lambda: ids("a") == [], 10, msg="tombstone reaches origin")
    p = clip("a", "paste", "a1", check=False)
    assert p.returncode == 1 and "removed" in p.stderr
    # the ID is never reused
    assert clip("a", "copy", "-s", "next").stdout.strip() == "a2"


def test_peer_offline_copy_and_rm_succeed_locally(cluster):
    stop("b")
    assert clip("a", "copy", "-s", "offline").stdout.strip() == "a1"
    assert clip("a", "rm", "a1").stdout.strip() == "a1"
    assert clip("a", "copy", "-s", "offline2").stdout.strip() == "a2"
    start("b")
    wait_ready("a", "b")
    wait_until(lambda: ids("b") == ["a2"], 10)
