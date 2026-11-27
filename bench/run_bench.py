#!/usr/bin/env python3
"""Benchmarks for the report (each configuration runs 3 times).

  python3 bench/run_bench.py [copy] [xfer] [recovery]    -> bench/results.json + printed tables

1. copy latency/throughput: fsync per record vs group commit vs no fsync, 1 and 8 clients
2. file transfer throughput vs plain cp across the shared volume, 1/2/4/8 chunks in flight
3. recovery time vs WAL size (1, 16, 64 MiB), with and without a snapshot
"""
import json
import os
import statistics
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "tests"))
from conftest import ROOT, clip, compose, job, sh, stats, wait_ready, wait_until  # noqa: E402

RUNS = 3
XFER_MB = int(os.environ.get("BENCH_XFER_MB", "512"))
OUT = os.path.join(ROOT, "bench", "results.json")


def fresh():
    compose("down", "-v", "-t", "1", check=False)
    compose("up", "-d")
    wait_ready("a", "b")


def bclient(node, *args):
    return json.loads(sh(node, "python3 /opt/clip/benchclient.py " + " ".join(map(str, args))).stdout)


def med(xs):
    return statistics.median(xs)


def bench_copy():
    fresh()
    rows = []
    for mode in ("per-record", "group", "none"):
        clip("a", "debug", "fsync", mode)
        for threads in (1, 8):
            runs = []
            for _ in range(RUNS):
                f0 = stats("a")["wal_fsyncs"]
                r = bclient("a", "copy", 800, threads, 64)
                r["fsyncs_per_op"] = (stats("a")["wal_fsyncs"] - f0) / r["ops"]
                runs.append(r)
            row = {"fsync": mode, "threads": threads,
                   "ops_per_s": med([r["ops_per_s"] for r in runs]),
                   "p50_ms": med([r["p50_ms"] for r in runs]),
                   "p99_ms": med([r["p99_ms"] for r in runs]),
                   "fsyncs_per_op": med([r["fsyncs_per_op"] for r in runs]),
                   "runs": runs}
            rows.append(row)
            print(f"copy fsync={mode:<10} clients={threads}  {row['ops_per_s']:8.0f} ops/s  "
                  f"p50 {row['p50_ms']:.2f} ms  p99 {row['p99_ms']:.2f} ms  fsyncs/op {row['fsyncs_per_op']:.2f}")
    clip("a", "debug", "fsync", "group")
    return rows


def timed(node, script):
    out = sh(node, f"s=$(date +%s%N); {script}; e=$(date +%s%N); echo $(( (e - s) / 1000000 ))").stdout
    return int(out.strip().splitlines()[-1]) / 1000.0


def bench_xfer():
    fresh()
    sh("a", f"head -c {XFER_MB}M /dev/urandom > /tmp/big.bin", timeout=600)
    clip("a", "copy", "-f", "/tmp/big.bin")
    sh("b", "mkdir -p /tmp/bench")
    rows = []
    # baseline: plain cp a:/tmp -> shared volume -> b:/tmp (with fsync, like clipd)
    cps = []
    for _ in range(RUNS):
        t1 = timed("a", "cp /tmp/big.bin /shared/big.bin && sync /shared/big.bin")
        t2 = timed("b", "cp /shared/big.bin /tmp/bench/cp.bin && sync /tmp/bench/cp.bin")
        sh("a", "rm -f /shared/big.bin")
        sh("b", "rm -f /tmp/bench/cp.bin")
        cps.append(t1 + t2)
    rows.append({"method": "cp via shared volume", "secs": med(cps), "MiB_per_s": XFER_MB / med(cps), "runs": cps})
    print(f"xfer cp via shared volume         {XFER_MB / med(cps):7.0f} MiB/s  ({med(cps):.2f} s)")
    jid = 0
    for w in (1, 2, 4, 8):
        clip("a", "debug", "window", str(w))
        secs = []
        for _ in range(RUNS):
            clip("b", "paste", "a1", "-o", "/tmp/bench/out.bin", "--wait", timeout=600)
            jid += 1
            j = job("b", jid)
            secs.append((j["end_ns"] - j["start_ns"]) / 1e9)
            sh("b", "rm -f /tmp/bench/out.bin")
        rows.append({"method": f"clipd window={w}", "window": w, "secs": med(secs),
                     "MiB_per_s": XFER_MB / med(secs), "runs": secs})
        print(f"xfer clipd window={w:<2}              {XFER_MB / med(secs):7.0f} MiB/s  ({med(secs):.2f} s)")
    clip("a", "debug", "window", "4")
    return rows


def restart_a_recovery_ms():
    compose("restart", "-t", "5", "a")
    wait_ready("a", peers=False)
    return stats("a")["recovery"]


def bench_recovery():
    rows = []
    os.environ["CLIPD_ARGS"] = "--wal-limit 0"  # survives restarts, unlike `debug wal-limit`
    for mb in (1, 16, 64):
        fresh()
        compose("stop", "b")  # measure recovery alone, no replication traffic
        clip("a", "debug", "wal-limit", "0")
        clip("a", "debug", "fsync", "none")  # fast fill; durability is not what is measured here
        bclient("a", "fill", mb << 20, 1024)
        clip("a", "debug", "fsync", "group")
        nitems = stats("a")["items_live"]
        wal = [restart_a_recovery_ms() for _ in range(RUNS)]
        clip("a", "debug", "snapshot")
        snap = [restart_a_recovery_ms() for _ in range(RUNS)]
        row = {"wal_MiB": mb, "items": nitems,
               "wal_only_ms": med([r["ms"] for r in wal]),
               "wal_records": wal[0]["records_replayed"],
               "snapshot_ms": med([r["ms"] for r in snap]),
               "snapshot_items": snap[0]["snapshot_items"],
               "runs": {"wal": [r["ms"] for r in wal], "snapshot": [r["ms"] for r in snap]}}
        assert row["wal_records"] > 0 and row["snapshot_items"] == nitems, row
        rows.append(row)
        print(f"recovery {mb:3d} MiB WAL ({row['wal_records']} records): {row['wal_only_ms']:8.1f} ms   "
              f"from snapshot: {row['snapshot_ms']:8.1f} ms")
    os.environ.pop("CLIPD_ARGS")
    return rows


def main():
    which = sys.argv[1:] or ["copy", "xfer", "recovery"]
    compose("build", timeout=900)
    res = json.load(open(OUT)) if os.path.exists(OUT) else {}
    res["env"] = {"date": time.strftime("%Y-%m-%d %H:%M"), "xfer_mb": XFER_MB, "runs": RUNS}
    for w in which:
        res[w] = {"copy": bench_copy, "xfer": bench_xfer, "recovery": bench_recovery}[w]()
        json.dump(res, open(OUT, "w"), indent=2)
    compose("down", "-v", "-t", "1", check=False)


if __name__ == "__main__":
    main()
