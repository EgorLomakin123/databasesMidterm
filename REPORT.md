# Shared Clipboard: Implementation Report

Nov 26, 2026

## 1. Summary

Everything in *Shared Clipboard Technical Design.md* is implemented and runs: the C daemon
`clipd`, the Python CLI `clipboard`, the two-container Docker Compose setup, the full test plan,
and the three benchmarks.

| Feature | Mechanism (as built) | Proven by |
| --- | --- | --- |
| Persistence | WAL with CRC32C per record, group commit via io_uring write + linked fsync, snapshots + compaction, torn-tail truncation on recovery | `docker kill` during a 1000-copy loop, torn tail, flipped byte, snapshot recovery |
| Transactions | `XFER_BEGIN / PROGRESS / COMMIT / ABORT` in the WAL, temp file + `renameat2(RENAME_NOREPLACE)`, CRC per chunk, SHA-256 end to end, resume from the last durable offset | killing the receiver and the sender in the middle of 1 GiB transfers; source changed; remove during transfer |
| Distributed storage | One-way log shipping in each direction, per-origin op sequence numbers, HELLO catch-up, idempotent apply, 2P-set semantics | catch-up after the peer was offline, 2×200 concurrent copies, name clash, tombstone replication |

**Test result: 20 / 20 pass** on the release build, and 20 / 20 again on the
AddressSanitizer + UBSan build (`docker-compose.asan.yml`). The 1 GiB crash tests were run
10 more times in a loop, and all of those passed.

Size: about 2,800 lines of C (11 modules, plus a C unit test), 330 lines for the Python CLI, and about
900 lines of tests, tools and benchmarks.

## 2. What was built

```
daemon/src/
  loop.c       single-threaded epoll loop: events -> group commit -> ACKs -> transfer pump
  conn.c/.h    transport interface (conn_listen / conn_dial / conn_send_frame / framed reads)
  proto.h      frame format + message types (shared by the control and peer sockets)
  ctl.c        control socket: one request, one reply per CLI call; debug/test hooks
  store.c      items in uthash (by ID, plus a name index with a list per name), counters, apply_record()
  wal.c        WAL append/group commit/recovery (CRC check, torn-tail truncation, LSN skipping)
  snapshot.c   snapshot.tmp -> fsync -> rename -> fsync dir -> truncate the WAL
  repl.c       peer connections, HELLO, catch-up, OP/ACK, partition hook
  xfer.c       file transfer transactions (receiver), streaming (sender), local paste
  uring.c      the io_uring copy() pieces: write-all, linked write+fsync, read window
  crc32c.c     CRC32C, slicing-by-8 table implementation (own code)
  main.c       flags, node.id, flock, daemonize, recovery, startup
cli/clipcli.py   CLI + client library (standard library only: argparse, socket, struct)
tools/waltool.py dump / cut / flip / tear a WAL (for the damage tests)
tools/benchclient.py   in-container load generator
tests/           pytest suite (drives docker compose / docker kill from the host)
bench/run_bench.py     benchmarks -> bench/results.json
```

The tech stack follows the design: C17, liburing, epoll, uthash, OpenSSL `EVP_Digest*` for SHA-256,
Python 3.11 standard library only, a Debian bookworm-slim image, and a Makefile with
`-O2 -Wall -Wextra`. It builds with zero warnings, and there is an ASan/UBSan `debug` target.

### 2.1 Commands

All commands from the design work, with the example session reproduced verbatim (see `README.md`):
`run`, `copy -s/-f [-n]`, `list`, `paste ID|NAME [-o] [--force]`, `rm`, `jobs`.

Additions:
- `paste --wait` blocks until a transfer finishes.
- `list --json` and `jobs --json` are used by the tests.
- `copy -s -` reads the string from stdin.
- `clipboard debug ...` gives test and benchmark hooks: `link up|down` (simulated partition),
  `throttle RATE`, `window N`, `fsync none|group|per-record`, `wal-limit SIZE`, `snapshot`, `stats`.

Checked behaviour rules:
- Without `--foreground`, `run` daemonizes; the parent exits once the child is listening.
- A second daemon on the same data dir is refused (the `flock` on `/data/lock` is held).
- A data dir that belongs to another node is refused (`node.id`).
- With no daemon running, the CLI prints `daemon not running, start it with clipboard run`.

### 2.2 Persistence

- **Write path.** Requests that arrive in one loop iteration are encoded into a single batch.
  The batch goes to disk as one io_uring write, linked to an `IORING_OP_FSYNC` with `IOSQE_IO_LINK`.
  Only after that completes is each record applied to memory and its continuation run
  (reply to the CLI, ship to the peer). The apply code is the same function that recovery uses,
  so the live path and the replay path cannot drift apart.
- **Short writes.** A short write severs the link, so the fsync completes with `-ECANCELED`.
  The remainder is then written and fsynced separately.
- **Recovery.** Load and CRC-check `snapshot.bin`, then replay `wal.log` record by record and stop at the
  first short or CRC-failing record. That point is truncated and fsynced. Records with an LSN at or below
  the snapshot LSN are skipped, so a crash between the snapshot rename and the WAL truncation is
  harmless. Recovery time and counters are reported by `debug stats`.
- **Compaction.** When `wal.log` passes 16 MiB the daemon writes a snapshot and truncates the WAL.
  The snapshot holds all live items and open transfers. Removed items are dropped from it only once the peer has acknowledged
  both the item and every tombstone this node wrote for it.
- **Fail-stop.** If a WAL write or fsync fails, the daemon exits rather than continue with a log it cannot trust.

### 2.3 Replication

The design's two one-way streams over `/shared/a.sock` and `/shared/b.sock` are implemented as written.
Each node's operations (the `ITEM_PUT` for its own items, and the `ITEM_RM` for each tombstone it writes)
are numbered by a per-origin **op sequence**. An `OP` frame carries the WAL record type and payload
verbatim, so the receiver appends exactly the bytes it was sent. That is log shipping in the literal sense.

1. On connect, both sides send `HELLO {node, have_up_to}`.
2. The origin replays every own operation with an op sequence above `have_up_to` from memory, in order.
3. The receiver ignores operations it already has (idempotent), otherwise appends, fsyncs and applies them.
4. After the fsync the receiver sends one coalesced `ACK` per flush, and the origin logs `PEER_ACK`.
   That drives the `local` → `synced` state in `list`.

Conflict rules from the design:

| Case | Rule |
| --- | --- |
| Same name on both nodes | Both keep it; `paste name` lists the clashing IDs and refuses |
| `rm` during a paste | Remove wins: the job is aborted and its temp file deleted |
| Tombstone before the item | A placeholder is stored; the item is born removed |

### 2.4 File transfer transaction

The protocol is implemented as designed: BEGIN (fsync) → `FILE_REQ{from}` → `CHUNK{offset, crc32c, bytes}` written at
its offset into `.<name>.clip-part-<job>` → fsync and `XFER_PROGRESS` every 8 MiB → `FILE_END{size, sha256}`
→ verify → fsync → rename with `RENAME_NOREPLACE` → fsync the directory → `XFER_COMMIT`.

The sender:
- validates size, mtime and inode before streaming;
- reads 4 × 256 KiB at a time through io_uring (completions can arrive in any order, and chunks are sent in offset order);
- re-checks the source at EOF.

A local paste reuses the same reader and writer, with the job itself as the sink instead of a socket.

All crash cases from the design table are handled on restart:

| Crash point | What recovery does |
| --- | --- |
| Receiver dies mid-stream | Truncates the temp file to the last durable offset, re-hashes that prefix, re-requests from there |
| Sender dies mid-stream | The job shows `waiting for peer` and resumes when the peer returns |
| After the rename, before `XFER_COMMIT` | Verifies the destination's size and SHA-256 against the logged final hash, then logs the commit |
| Before the rename | Completes the rename |

## 3. Deviations from the design, and why

1. **The io_uring use is synchronous at the batch level.** Each call submits a bounded batch
   (one group-commit write plus fsync, or one read window of at most 4 × 256 KiB) and reaps it before returning to epoll.
   This keeps the one-operation-at-a-time property trivially true. It still exercises the linked fsync and out-of-order
   read completions. The cost is that disk I/O briefly blocks socket handling, for one window at most.
   A fully completion-driven loop would be the next step.
2. **Separate op sequence and item sequence.** Tombstones need their own numbers in the origin's stream.
   A single counter would make IDs skip numbers (`a1`, `a3`, ...). `HELLO` and `ACK` carry op sequence numbers.
3. **`HELLO` carries a third field**, the highest item seq of yours that I hold. The tests showed that if a node
   loses an acknowledged tail of its own WAL (disk damage, as in the torn-tail test) while the peer kept the record,
   the node would otherwise **reuse that ID and op sequence**, and the two clipboards would silently diverge.
   With this field the node skips past the lost numbers and logs a warning (`test_lost_record_never_reuses_ids`).
4. **A final `XFER_PROGRESS` carries the SHA-256 before the rename.** The "after rename, before commit"
   recovery case has to verify the destination against something durable, so the hash is logged first.
5. **Extra pieces:**
   - a `FILE_CANCEL` message, so a receiver that aborts stops the sender;
   - a `queued` job state, for jobs beyond the limit of 2 active transfers (the limit is enforced on the receiving side);
   - a `--throttle` / `debug throttle` hook, so tests and the demo can kill a node mid-transfer reliably.
6. **`seccomp=unconfined` in compose.** Docker's default seccomp profile blocks io_uring. Without the setting, `clipd`
   logs a warning and falls back to `pread`/`pwrite`/`fdatasync` behind the same API.
7. **Sockets use epoll only.** `IORING_OP_RECV`/`SEND` was optional in the design and was not needed.
8. **Corrupt snapshot means refuse to start.** A snapshot is only ever installed by an atomic rename after an fsync,
   so a bad snapshot CRC means real disk corruption, and starting from it would be unsafe.

## 4. Test results

`python3 -m pytest tests -v`: **20 passed in 85 s** (release build). The same 20 also pass on the ASan/UBSan build.

| Design test | Test | Result and observed detail |
| --- | --- | --- |
| Durability | `test_durability_kill9_during_copy_loop` | ✅ `docker kill` at a random point (e.g. after 431 printed IDs). Every printed ID survived, there was no gap in `a`'s seq, and `b` converged |
| Torn WAL tail | `test_torn_wal_tail` | ✅ Cutting 7 bytes produced the log line `WAL recovery: short record ... truncating N trailing byte(s)`. Only the cut record was lost, and later appends survive another restart |
| Corrupted record | `test_corrupted_record` | ✅ After one flipped byte, `CRC mismatch` was logged, with the same outcome as a torn tail |
| Catch-up | `test_catch_up_after_peer_offline` | ✅ `b` was identical **0.23 s** after its daemon came up (pass condition: 2 s), with 45 items and the 5 removals applied |
| Concurrent copies | `test_concurrent_copies` | ✅ 400 items with the same IDs on both nodes |
| Name clash | `test_name_clash` | ✅ `paste x` gives `ambiguous name 'x' is used by a1, b1` |
| Transfer crash (receiver) | `test_receiver_crash_resumes` | ✅ 1 GiB transfer, `b` killed at about 40%. The job resumed from a durable offset that is a multiple of 8 MiB (e.g. 440 MiB). No file appeared at the destination before the commit, and the SHA-256 matches |
| Transfer crash (sender) | `test_sender_crash_waits_and_resumes` | ✅ The job showed `waiting for peer`, then resumed from the exact received offset and the SHA-256 matches |
| Source changed | `test_source_changed`, `test_source_deleted` | ✅ Append, touch (same size, new mtime) and delete each end in `failed: source changed` with no temp file left. A local paste refuses immediately |
| Remove during transfer | `test_remove_during_transfer` | ✅ `failed: item removed`, and the temp file is deleted |

Extra tests:
- snapshot + recovery with a 64 KiB `wal-limit` (297 items, with removals);
- `--max-string` and input validation;
- string replication;
- tombstones replicated from the non-origin node while partitioned, with IDs never reused;
- `copy` and `rm` while the peer is offline;
- a paste that waits for an offline peer;
- destination exists / `--force`;
- local paste with windows 1, 2 and 8;
- `make check` C unit tests: CRC32C RFC 3720 vectors, encoder round trip, rejection of a truncated payload.

### Bugs found by the tests and fixed

1. **Use-after-free in the sender (the important one).** When the receiver was killed, a failed `write()` inside the
   transfer pump closed the connection, and the close callback freed the stream being sent. Its fd number was then
   reused by a new socket, and an io_uring read on that socket blocked the daemon forever. It failed about 1 run in 4.
   The fix: streams are only marked dead from callbacks and are freed by the pump outside any step.
   It has been stable over more than 10 runs since.
2. **Slow catch-up after a peer restart.** The dial backoff (up to 5 s) delayed catch-up. Now an inbound connection
   from a returning peer triggers an immediate re-dial.
3. **ID and op-sequence reuse after local WAL loss.** See deviation 3.
4. **Compaction ran on an idle WAL.** An oversized WAL was compacted right after startup even when nothing had been
   appended. Now the size check runs only after real appends.

## 5. Benchmarks

`python3 bench/run_bench.py`. Each configuration ran 3 times and the tables show the median
(raw runs are in `bench/results.json`).

Environment: Docker Desktop on an Apple Silicon Mac (arm64 Linux VM), io_uring on. These numbers
characterise this VM and its virtual disk, not real hardware.

### 5.1 The price of durability: copy latency and throughput

Each copy is a 64-byte string, with one Unix-socket connection per request as the CLI does it, measured by an in-container client.

| fsync mode | clients | ops/s | p50 | p99 | fsyncs per copy |
| --- | --- | --- | --- | --- | --- |
| per record | 1 | 1,306 | 0.78 ms | 1.36 ms | 2.00 |
| per record | 8 | 1,953 | 4.04 ms | 4.98 ms | 1.39 |
| group commit (default) | 1 | 1,431 | 0.69 ms | 1.33 ms | 1.81 |
| **group commit (default)** | **8** | **4,782** | **1.61 ms** | **2.16 ms** | **0.38** |
| no fsync | 1 | 13,831 | 0.06 ms | 0.12 ms | 0 |
| no fsync | 8 | 13,282 | 0.29 ms | 1.29 ms | 0 |

- **Durability costs about 10× for a single client** (0.06 → 0.7 ms per copy).
- **Group commit recovers 2.4× of that under concurrency** (1,953 → 4,782 ops/s): 8 clients share one fsync
  about 2.6 copies at a time, and p50 latency is 2.5× lower than with an fsync per record.
- The "2 fsyncs per copy" in per-record mode is the `PEER_ACK` record logged when the peer's ACK arrives.
  Under group commit it rides along with other records.

### 5.2 File transfer throughput (512 MiB file, a → b)

| Method | Throughput | Time |
| --- | --- | --- |
| `cp` into the shared volume + `cp` out (each with `sync`) | 824 MiB/s | 0.62 s |
| clipd, 1 chunk in flight | 591 MiB/s | 0.87 s |
| clipd, 2 chunks in flight | 598 MiB/s | 0.86 s |
| clipd, 4 chunks in flight (default) | 542 MiB/s | 0.95 s |
| clipd, 8 chunks in flight | 461 MiB/s | 1.11 s |

clipd reaches about 70% of `cp`. On top of moving the bytes it computes CRC32C on both sides and SHA-256 on both
sides, and it fsyncs every 8 MiB.

A wider window does **not** help here, because the source is in the page cache, so there is no read latency to hide.
Larger windows only produce bigger bursts in the socket buffer. The window should pay off for files that are not cached or that sit on
slower storage. That is the honest result for this setup.

### 5.3 Recovery time vs WAL size (1 KiB strings, every item live)

| WAL size | Records | Replay of the WAL only | From snapshot |
| --- | --- | --- | --- |
| 1 MiB | 1,335 | 1.6 ms | 1.5 ms |
| 16 MiB | 16,251 | 26.4 ms | 19.3 ms |
| 64 MiB | 63,068 | 90.8 ms | 76.8 ms |

Recovery is linear at about 1.4 ms per MiB (about 700 MB/s, including the CRC check). Loading a snapshot is
15–27% faster: there is no per-record framing and CRC, and only one CRC over the whole file.

The gain is modest here because every item is live, so the snapshot holds about as many bytes as the WAL.
Compaction pays off when the log has history to drop, such as removed items, progress records and finished transfers.
The 16 MiB snapshot trigger keeps recovery around 25 ms in the worst case.

## 6. Guarantees, as verified

- **Durability.** Any command that printed a result survives `kill -9`: a `copy` or `rm` is acknowledged only after its
  WAL record is fsynced. A crash never leaves a half-applied record: a torn or corrupt tail is detected by length and
  CRC, then cut off.
- **Atomicity of a paste.** The destination name only ever refers to a complete, SHA-256-verified file, because of the
  temp file plus rename with no-replace. A failed or aborted transfer leaves no temp file.
- **Consistency of a paste.** Size, mtime and inode are checked when the transfer is requested and again at EOF, and the
  SHA-256 is compared end to end. A file that changes during the transfer cannot be committed.
- **Isolation.** Nobody sees the file before the rename, and the single-threaded loop applies one state change at a time.
- **Durability of a transfer.** There is an fsync before every logged step, and the directory is fsynced after the rename.
- **Convergence.** Once both nodes are up and connected, they hold the same set of live items: an immutable item set plus tombstones (a 2P-set).

## 7. Known limitations

- **Lost local log records are not repaired.** If a node loses acknowledged records of its own (disk damage), it no
  longer reuses their IDs, but it does not fetch the lost items back from the peer; that one item stays only on the
  peer. Fetching them back would need the peer to ship the origin's own ops back to it.
- **A resumed sender re-reads the prefix.** It hashes the `[0, offset)` prefix synchronously so it can send a
  full-file SHA-256. For an 800 MiB prefix that blocks the loop for roughly a second.
- **Job IDs are per node, and finished jobs are not kept in snapshots.** As the design says, snapshots keep only open
  transfers, so `jobs` forgets finished jobs after a compaction.
- **fsync is only as honest as the VM's virtual disk.** Docker Desktop's VM decides whether an fsync really reaches the
  Mac's SSD. The crash tests kill processes and containers, not the machine.
- **Still out of scope, as the design says:** more than two nodes, authentication and encryption, real network
  transports. `conn.c` is the single place a TCP or RFCOMM transport would plug in.

## 8. How to reproduce

```sh
docker compose up -d --build                     # two nodes
python3 -m pytest tests -v                       # full test plan (~1.5 min)
COMPOSE_FILE=docker-compose.yml:docker-compose.asan.yml python3 -m pytest tests   # sanitizers
python3 bench/run_bench.py                       # benchmarks -> bench/results.json
docker run --rm -v sharedclip_data_a:/data sharedclip python3 /opt/clip/waltool.py dump /data/wal.log
```

**5-minute demo** (the design's plan):

```sh
docker compose exec a clipboard copy -s "hello from a"
docker compose exec b clipboard list
docker compose exec a sh -c 'head -c 1G /dev/urandom > /tmp/big.bin && clipboard copy -f /tmp/big.bin && clipboard debug throttle 100MiB'
docker compose exec b clipboard paste a2 -o /tmp/
docker compose exec b clipboard jobs                         # watch it pass ~50%
docker compose kill b
docker compose start b
docker compose exec b clipboard jobs                         # resumes from the last 8 MiB boundary
docker compose exec b sha256sum /tmp/big.bin                 # same hash as on a
docker compose exec a sha256sum /tmp/big.bin
```
