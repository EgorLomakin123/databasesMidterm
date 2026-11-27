"""Transactions: a pasted file appears whole or not at all, even if either side dies mid-transfer."""
import os
import re

from conftest import clip, job, jobs, kill, logs, sh, sha256, start, wait_ready, wait_until

BIG_MB = int(os.environ.get("CLIP_TEST_BIG_MB", "1024"))
THROTTLE = os.environ.get("CLIP_TEST_THROTTLE", "160MiB")


def make_big(node="a", path="/tmp/big.bin", mb=BIG_MB):
    sh(node, f"head -c {mb}M /dev/urandom > {path}", timeout=300)
    return sha256(node, path)


def start_paste(dest="/tmp/out/big.bin"):
    sh("b", f"mkdir -p {os.path.dirname(dest)}")
    out = clip("b", "paste", "a1", "-o", dest).stdout
    m = re.match(r"job (\d+) started: a1 -> (\S+)", out)
    assert m, out
    return int(m.group(1))


def no_temp_files(node, d):
    return sh(node, f"ls -A {d} | grep -c clip-part || true").stdout.strip() == "0"


def test_receiver_crash_resumes(cluster):
    """Paste a 1 GiB file to b; docker kill b mid-way; restart: job resumes from the last progress
    offset; final SHA-256 matches; no file at the destination before commit."""
    want = make_big()
    clip("a", "copy", "-f", "/tmp/big.bin")
    clip("a", "debug", "throttle", THROTTLE)
    jid = start_paste()
    total = BIG_MB << 20
    wait_until(lambda: job("b", jid)["done"] > total * 0.4, 120, msg="40% transferred")
    assert sh("b", "test -e /tmp/out/big.bin", check=False).returncode != 0, "file visible before commit"
    kill("b")
    start("b")
    wait_ready("b")
    # still running (sender is throttled), so nothing at the destination yet
    j = job("b", jid)
    assert j["state"] in ("running", "waiting for peer"), j
    assert sh("b", "test -e /tmp/out/big.bin", check=False).returncode != 0, "file visible before commit"
    assert j["resumed_from"] > 0 and j["resumed_from"] % (8 << 20) == 0, j
    m = re.search(r"job %d: resuming from durable offset (\d+)" % jid, logs("b"))
    assert m and int(m.group(1)) == j["resumed_from"]
    wait_until(lambda: job("b", jid)["state"] == "done", 240, interval=0.5, msg="job done")
    assert sha256("b", "/tmp/out/big.bin") == want
    assert job("b", jid)["sha256"] == want
    assert no_temp_files("b", "/tmp/out")
    print(f"resumed from {j['resumed_from'] >> 20} MiB of {BIG_MB} MiB")


def test_sender_crash_waits_and_resumes(cluster):
    """Same, but kill a: the job waits for the peer and resumes when a returns."""
    want = make_big()
    clip("a", "copy", "-f", "/tmp/big.bin")
    clip("a", "debug", "throttle", THROTTLE)
    jid = start_paste()
    wait_until(lambda: job("b", jid)["done"] > (BIG_MB << 20) * 0.3, 120, msg="30% transferred")
    kill("a")
    wait_until(lambda: job("b", jid)["state"] == "waiting for peer", 10, msg="waiting for peer")
    before = job("b", jid)["done"]
    start("a")
    wait_ready("a", "b")
    wait_until(lambda: job("b", jid)["state"] == "done", 240, interval=0.5, msg="job done")
    assert sha256("b", "/tmp/out/big.bin") == want
    assert no_temp_files("b", "/tmp/out")
    assert "streaming /tmp/big.bin to peer for job %d from offset %d" % (jid, before) in logs("a")


def test_source_changed(cluster):
    """Copy -f, then touch/append, then paste: failed: source changed, no temp file left."""
    sh("a", "echo original > /tmp/s.txt")
    clip("a", "copy", "-f", "/tmp/s.txt", "-n", "s")
    sh("a", "echo appended >> /tmp/s.txt")
    sh("b", "mkdir -p /tmp/out")
    out = clip("b", "paste", "s", "-o", "/tmp/out/", "--wait", check=False)
    assert out.returncode == 1 and "failed: source changed" in out.stderr, out.stderr
    assert jobs("b")[0]["state"] == "failed: source changed"
    assert sh("b", "ls -A /tmp/out").stdout.strip() == ""
    # touch only (same size, new mtime) is caught too; local paste refuses immediately
    sh("a", "echo same > /tmp/t.txt")
    clip("a", "copy", "-f", "/tmp/t.txt", "-n", "t")
    sh("a", "sleep 0.01; touch /tmp/t.txt")
    p = clip("a", "paste", "t", "-o", "/tmp/t2.txt", check=False)
    assert p.returncode == 1 and "source changed" in p.stderr
    out = clip("b", "paste", "t", "-o", "/tmp/out/", "--wait", check=False)
    assert "failed: source changed" in out.stderr
    assert sh("b", "ls -A /tmp/out").stdout.strip() == ""


def test_source_deleted(cluster):
    sh("a", "echo x > /tmp/gone.txt")
    clip("a", "copy", "-f", "/tmp/gone.txt")
    sh("a", "rm /tmp/gone.txt")
    out = clip("b", "paste", "a1", "-o", "/tmp/", "--wait", check=False)
    assert "failed: source changed" in out.stderr


def test_remove_during_transfer(cluster):
    """Start a paste, run rm on the other node: transfer aborts, temp file deleted."""
    make_big(mb=256)
    clip("a", "copy", "-f", "/tmp/big.bin")
    clip("a", "debug", "throttle", "32MiB")
    jid = start_paste()
    wait_until(lambda: job("b", jid)["done"] > 0, 30, msg="transfer started")
    assert not no_temp_files("b", "/tmp/out")
    clip("a", "rm", "a1")
    wait_until(lambda: job("b", jid)["state"] == "failed: item removed", 10, msg="aborted")
    assert sh("b", "ls -A /tmp/out").stdout.strip() == ""


def test_destination_exists_and_force(cluster):
    sh("a", "echo new-content > /files/doc.txt")
    clip("a", "copy", "-f", "/files/doc.txt")
    sh("b", "echo old > /tmp/doc.txt")
    p = clip("b", "paste", "a1", "-o", "/tmp/", check=False)
    assert p.returncode == 1 and "destination exists" in p.stderr
    clip("b", "paste", "a1", "-o", "/tmp/", "--force", "--wait")
    assert sh("b", "cat /tmp/doc.txt").stdout == "new-content\n"


def test_paste_waits_for_offline_peer(cluster):
    sh("a", "head -c 3M /dev/urandom > /tmp/w.bin")
    want = sha256("a", "/tmp/w.bin")
    clip("a", "copy", "-f", "/tmp/w.bin")
    wait_until(lambda: len(clip("b", "list", "--json").stdout) > 2, 5)
    from conftest import stop
    stop("a")
    out = clip("b", "paste", "a1", "-o", "/tmp/").stdout
    assert out.startswith("job 1 started")
    wait_until(lambda: job("b", 1)["state"] == "waiting for peer", 5)
    start("a")
    wait_until(lambda: job("b", 1)["state"] == "done", 30, msg="done after peer returns")
    assert sha256("b", "/tmp/w.bin") == want


def test_local_paste_and_window_sizes(cluster):
    """A file copied on this node is pasted via the same io_uring reader/writer, no network."""
    want = make_big(mb=40)
    clip("a", "copy", "-f", "/tmp/big.bin")
    for w in (1, 2, 8):
        clip("a", "debug", "window", str(w))
        clip("a", "paste", "a1", "-o", f"/tmp/local-{w}.bin", "--wait")
        assert sha256("a", f"/tmp/local-{w}.bin") == want
