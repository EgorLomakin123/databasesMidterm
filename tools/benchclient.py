#!/usr/bin/env python3
"""benchclient - runs inside a container, talks to the local clipd control socket directly.

  benchclient.py copy N THREADS SIZE   N copies split over THREADS concurrent clients
                                       (one connection per request, like the CLI); prints JSON
  benchclient.py fill BYTES SIZE       copy SIZE-byte strings until wal.log reaches BYTES
"""
import json
import statistics
import sys
import threading
import time

sys.path.insert(0, "/opt/clip")
from clipcli import Client  # noqa: E402


def one_copy(payload):
    c = Client().connect()
    try:
        t0 = time.perf_counter()
        c.copy_string(payload)
        return time.perf_counter() - t0
    finally:
        c.close()


def bench_copy(n, threads, size):
    payload = b"x" * size
    lat = []
    lock = threading.Lock()
    per = n // threads

    def worker():
        mine = [one_copy(payload) for _ in range(per)]
        with lock:
            lat.extend(mine)

    ts = [threading.Thread(target=worker) for _ in range(threads)]
    t0 = time.perf_counter()
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    secs = time.perf_counter() - t0
    lat.sort()
    ms = [x * 1000 for x in lat]
    return {"ops": len(lat), "threads": threads, "secs": secs, "ops_per_s": len(lat) / secs,
            "mean_ms": statistics.mean(ms), "p50_ms": ms[len(ms) // 2], "p99_ms": ms[int(len(ms) * 0.99) - 1]}


def wal_bytes():
    c = Client().connect()
    try:
        return json.loads(c.debug("stats"))["wal_bytes"]
    finally:
        c.close()


def fill(target, size):
    payload = b"y" * size
    stop = threading.Event()

    def worker():
        while not stop.is_set():
            one_copy(payload)

    ts = [threading.Thread(target=worker) for _ in range(8)]
    for t in ts:
        t.start()
    while wal_bytes() < target:
        time.sleep(0.05)
    stop.set()
    for t in ts:
        t.join()
    return {"wal_bytes": wal_bytes()}


if __name__ == "__main__":
    if sys.argv[1] == "copy":
        print(json.dumps(bench_copy(int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]))))
    elif sys.argv[1] == "fill":
        print(json.dumps(fill(int(sys.argv[2]), int(sys.argv[3]))))
    else:
        sys.exit(__doc__)
