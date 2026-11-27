# Shared Clipboard: Technical Design

Nov 26, 2026 · @Egor

## Overview

The project is a two-node replicated clipboard: each Docker container runs a small C daemon that keeps a durable copy of the shared clipboard and syncs it with the other container. A Python CLI (`clipboard`) drives it with four commands: `run`, `copy`, `list`, `paste` (plus `rm`).

The clipboard holds two kinds of items. A **datastring** is replicated in full to the peer the moment it is copied. A **file** is replicated only as a reference (path, size, mtime); its bytes move later, in the background, when someone pastes it on the other node.

It covers all three course features, each with a concrete mechanism:

| Feature | Where it appears | Mechanism |
| --- | --- | --- |
| Persistence | Every node survives `docker kill` with no lost acknowledged copy | Write-ahead log with CRC per record, periodic snapshots, crash recovery |
| Transactions | A pasted file appears whole or not at all, even if either container dies mid-transfer | Logged transfer begin/progress/commit, temp file + atomic rename, resume on restart |
| Distributed storage | Both nodes converge to the same clipboard, including after one was offline | Log shipping between peers, per-origin sequence numbers, catch-up on reconnect |

Out of scope for the coursework: more than two nodes, real Wi-Fi/Bluetooth/cable links, authentication and encryption (see Future work).

## Requirements

Six commands, all served by the local daemon; only `run` starts a process.

| Command | What it does | Returns when |
| --- | --- | --- |
| `clipboard run --node a --peer b [--data DIR] [--shared DIR] [--max-string 1MiB]` | Starts the daemon in the background, recovers state from disk, connects to the peer | Daemon is listening on its control socket |
| `clipboard copy -s "text" [-n name]` | Adds a datastring; its bytes are replicated to the peer | Item is fsynced to the local WAL (peer sync is async) |
| `clipboard copy -f PATH [-n name]` | Adds a file reference: absolute path, size, mtime | Reference is fsynced locally |
| `clipboard list` | Lists all live items from both nodes: ID, name, type, origin, size, sync state | Immediately (local read) |
| `clipboard paste ID\|NAME [-o PATH] [--force]` | Datastring: prints it to stdout. File: starts a background transfer into the current dir (or `-o`) | String: immediately. File: once the transfer is logged as started; prints a job ID |
| `clipboard rm ID\|NAME` | Removes the item on both nodes | Tombstone is fsynced locally |
| `clipboard jobs` | Shows background transfers and their progress | Immediately |

Item IDs are the origin node plus a counter: `a1`, `a2`, `b1`. They are identical on both nodes and never reused, so `paste a3` means the same item everywhere. Names are optional labels; if both nodes pick the same name, `paste name` refuses and asks for the ID.

Example session:

```
# on container a
$ clipboard copy -s "ssh-key-fingerprint 3f:9a:..." -n key
a1
$ clipboard copy -f /files/dataset.csv
a2

# on container b
$ clipboard list
ID  NAME  TYPE    ORIGIN  SIZE     STATE
a1  key   string  a       31 B     synced
a2  -     file    a       812 MiB  remote
$ clipboard paste key
ssh-key-fingerprint 3f:9a:...
$ clipboard paste a2 -o /tmp/
job 1 started: a2 -> /tmp/dataset.csv
```

Behaviour rules:

- **Peer offline:** `copy` and `rm` succeed locally and sync when the peer returns. A file paste waits and retries in the background; `jobs` shows `waiting for peer`.
- **Source changed:** a file paste is refused with `source changed` if the file's size or mtime differ from what was recorded at copy time, or the file is gone.
- **Destination exists:** paste refuses unless `--force`.
- **Items are immutable.** The only change after copy is removal.

Non-goals: more than two nodes, editing items, directories (files only), encryption, real network links between PCs.

## Architecture

Two identical containers, each with a long-running C daemon (`clipd`) and a thin Python CLI. The only thing they share is a Docker volume holding the two peer sockets.

&#91;embedded content: architecture · 2 containers, 1 shared volume\]

Each node's `/data` stays private, so either container can be killed or stopped on its own, which is exactly what the tests do. The CLI talks to its local daemon over `/run/clip/ctl.sock`; it never touches disk or the peer itself.

Daemon modules (one `.c`/`.h` pair each):

| Module | Responsibility |
| --- | --- |
| `loop.c` | epoll + io\_uring event loop; the only thread, so all state changes run one at a time |
| `proto.c` | Frame encode/decode, shared by control and peer sockets |
| `ctl.c` | Control socket server: one request, one reply per CLI call |
| `store.c` | In-memory items, name index, counters |
| `wal.c`, `snapshot.c` | Durable log, compaction, recovery |
| `repl.c` | Peer connection, HELLO, catch-up, OP/ACK |
| `xfer.c` | File transfers, built from your io\_uring `copy()` |
| `conn.c` | Transport interface (Unix socket now, TCP later) |

Docker Compose:

```yaml
services:
  a:
    build: .
    command: clipboard run --node a --peer b --foreground
    volumes: [data_a:/data, shared:/shared, ./files_a:/files]
  b:
    build: .
    command: clipboard run --node b --peer a --foreground
    volumes: [data_b:/data, shared:/shared, ./files_b:/files]
volumes: { data_a: {}, data_b: {}, shared: {} }
```

In the containers the daemon runs with `--foreground` as the main process, so `docker kill` / `docker start` exercises crash recovery directly. Without the flag, `clipboard run` daemonizes for use from a shell.

## Tech stack

C for everything that touches disk or the peer, Python only for the user-facing CLI.

| Part | Choice | Why |
| --- | --- | --- |
| Daemon `clipd` | C17, Linux only | Reuses your io\_uring copy; full control over fsync and file layout, which is what the course grades |
| Async I/O | liburing, one ring per daemon | File reads/writes, WAL appends and fsyncs in one event loop |
| Socket events | `epoll` (or io\_uring `IORING_OP_RECV`/`SEND` once the basics work) | epoll is simpler to debug first |
| Hash table for items | uthash (single header) | No dependency to build; O(1) lookup by ID and name |
| Checksums | CRC32C, own 40-line table implementation | Per WAL record and per transferred chunk |
| File hash | SHA-256 from OpenSSL libcrypto (`EVP_Digest*`) | End-to-end check that the pasted file equals the source |
| CLI `clipboard` | Python 3.11+, standard library only (`argparse`, `socket`, `struct`) | Thin client; no pip installs needed in the image |
| Build | Makefile, `gcc -O2 -Wall -Wextra`, AddressSanitizer in debug builds | Simple for a single-person project |
| Containers | Debian slim image, Docker Compose with two services `a` and `b` | Same image, different `--node` flag |
| Tests | pytest driving `docker compose exec` / `docker kill` | Crash and partition tests from the outside |

How your io\_uring code is reused:

- **Receiver side (paste):** the write half stays almost as is. Each incoming chunk carries its file offset, and `io_uring_prep_write` writes it at that offset into the temp file.
- **Sender side:** the read half stays, but the output becomes the peer socket instead of a file. Reads can finish out of order, so the sender holds completed buffers until the next expected offset is ready and sends chunks in order. In-order delivery keeps the receiver's SHA-256 streaming and makes resume a single offset.
- **Fixes to make while adapting it:** handle short writes (a write `cqe->res` smaller than the length must be resubmitted for the rest); don't treat a short read in the middle of a file as EOF, check against the file size from `fstat`; remove the leftover `(void) in; (void) out;`; pass the ring in from the caller instead of creating one per copy.
- **Keep the 256 KiB buffer and 4 entries** as the chunk size and transfer window; they become config values.

## Data model and persistence

Every state change is first appended to a write-ahead log and fsynced. Only then is it applied in memory and acknowledged to the CLI. Memory is a cache of the log.

### Item

| Field | Type | Notes |
| --- | --- | --- |
| `origin` | char (`a`/`b`) | Node where it was copied |
| `seq` | uint64 | Per-origin counter, starts at 1; `origin`+`seq` = the ID (`a3`) |
| `name` | string ≤ 64 B, optional | Label for `paste name` |
| `type` | `STRING` or `FILE` |  |
| `created_ns` | int64 | Wall-clock time at copy, for display and ordering in `list` |
| `data` | bytes ≤ `--max-string` | STRING only |
| `path`, `size`, `mtime_ns`, `inode` |  | FILE only; checked again at paste time |
| `removed` | bool | Set by a tombstone; removed items are hidden from `list` |
| `peer_acked` | bool | Peer has durably stored it; drives the `synced` state |

In memory: one uthash table keyed by ID, one keyed by name (a list per name, so duplicates are detectable), and per-origin counters `next_seq` and `peer_has_up_to`.

### On-disk layout (per node, in `--data`)

```
/data/
  wal.log          append-only, current segment
  snapshot.bin     full state as of LSN N
  node.id          "a", written once at first run
```

### WAL record format

```
+---------+---------+---------+---------+------------------+
| len u32 | crc u32 | lsn u64 | type u8 | payload (len B)  |
+---------+---------+---------+---------+------------------+
crc = CRC32C over lsn, type and payload
```

| Type | Payload | Written when |
| --- | --- | --- |
| `ITEM_PUT` | full item (incl. string bytes) | Local copy, or an item received from the peer |
| `ITEM_RM` | item ID | Local rm, or a tombstone received from the peer |
| `PEER_ACK` | origin, seq | Peer confirmed it stored my items up to seq |
| `XFER_BEGIN` | job ID, item ID, dest path, temp path | File paste starts |
| `XFER_PROGRESS` | job ID, durable byte offset | Every 8 MiB, after fsync of the temp file |
| `XFER_COMMIT` / `XFER_ABORT` | job ID, (reason) | Transfer finished or given up |

### Write path

1. Encode the record, append it to `wal.log` with an io\_uring write.
2. Link an `IORING_OP_FSYNC` (with `IOSQE_IO_LINK`) so the fsync runs after the write.
3. On completion, apply to memory, reply to the CLI, queue the record for the peer.
4. Group commit: if several CLI requests arrive together, write them as one batch and fsync once.

### Snapshots and compaction

When `wal.log` passes 16 MiB (config), the daemon writes all live items and open transfers to `snapshot.tmp`, fsyncs it, renames it to `snapshot.bin`, fsyncs the directory, then starts a fresh `wal.log`. Removed items are dropped from the snapshot only once the peer has acked the tombstone; otherwise the peer could re-send the item.

### Recovery at `clipboard run`

1. Load `snapshot.bin` if present (check its own CRC).
2. Read `wal.log` record by record from the start; stop at the first short or CRC-failing record. That is a torn write from a crash.
3. Truncate the file at that point, so later appends don't land after garbage.
4. Replay the good records into memory; restore `next_seq` as max seen + 1.
5. Resume open transfers (see the file transfer section).

Guarantee to state in the report: any command that printed a result survives `kill -9`, and a crash never leaves a half-applied record.

## Replication and sync protocol

Each node is the only writer of its own items, so replication is one-way log shipping in each direction and needs no leader election. The two copies converge because every operation is immutable and commutative.

### Connection over the shared volume

Each daemon listens on its own Unix socket in the shared volume and dials the other's:

```
/shared/a.sock   listened on by a, dialled by b
/shared/b.sock   listened on by b, dialled by a
```

Node `a` sends its own operations and file requests on the connection it dialled, and receives the peer's on the one it accepted. That gives two independent one-way streams with no tie-breaking. If a dial fails (peer down), retry every second with backoff up to 5 s. Remove a stale socket file before `bind()`.

### Framing (same format on the peer and control sockets)

```
+---------+---------+-----------------+
| len u32 | type u8 | payload (len B) |
+---------+---------+-----------------+
```

A stream socket doesn't keep message boundaries, so the reader loops until it has `len` bytes. Payload fields are fixed-width integers plus length-prefixed strings, so Python's `struct` can encode them too.

| Message | Direction | Meaning |
| --- | --- | --- |
| `HELLO {node, have_up_to}` | both, on connect | "I am b and I hold your items up to seq 7" |
| `OP {ITEM_PUT \| ITEM_RM}` | origin → peer | One replicated operation |
| `ACK {seq}` | peer → origin | Stored and fsynced up to seq |
| `FILE_REQ / CHUNK / FILE_END / FILE_ERR` | both | File transfer, see next section |

### Sync algorithm

1. On connect, each side sends `HELLO` with `peer_has_up_to` for the other's origin.
2. The origin sends every own operation with `seq > have_up_to`, in order, from memory (the snapshot keeps all live items and unacked tombstones, so compaction never breaks catch-up).
3. The receiver applies each `OP`: if it already has that ID, ignore it (idempotent); otherwise append to its WAL, fsync, apply.
4. After the fsync, the receiver sends `ACK seq`. The origin logs `PEER_ACK` and marks those items `synced`.
5. While connected, new local operations stream immediately; on disconnect, they pile up and step 2 sends them on reconnect.

Guarantee: once both nodes are up and connected, they hold the same set of live items (eventual consistency). Every `copy` is durable on its own node before it returns.

### Why there are almost no conflicts

The state is a set of immutable items plus a set of tombstones. That is a known conflict-free structure (a 2P-set CRDT): applying operations in any order gives the same result, and a removed item stays removed. Three edge cases remain, each with a fixed rule:

| Case | Rule |
| --- | --- |
| Both nodes give different items the same name while disconnected | Both keep the name; `paste name` lists the clashing IDs and refuses |
| One node removes an item while the other is pasting it | Remove wins: the running transfer is aborted and its temp file deleted |
| A tombstone arrives for an item not seen yet | Store the tombstone; the item is born removed when it arrives |

## File transfer as a transaction

A pasted file either appears complete and verified at its destination, or not at all. The receiver (the node running `paste`) owns the transaction; the sender only streams bytes.

### Protocol

1. **Begin (receiver).** Check that the item exists, isn't removed, and the destination doesn't exist (unless `--force`). Create a temp file next to the destination, `.<name>.clip-part-<job>`, so the final rename stays on the same filesystem. Log `XFER_BEGIN` and fsync. Print the job ID to the CLI.
2. **Request.** Send `FILE_REQ {item, from_offset}` (0 for a new job).
3. **Validate (sender).** `stat` the path; if size, mtime or inode differ from the item, reply `FILE_ERR source_changed`. The receiver logs `XFER_ABORT`.
4. **Stream.** The sender reads with your io\_uring loop (4 × 256 KiB in flight) and sends `CHUNK {offset, len, crc32c, bytes}` in offset order, feeding each chunk into a running SHA-256.
5. **Write (receiver).** Check each chunk's CRC, write it at `offset` with io\_uring, and update its own SHA-256. Every 8 MiB: `fsync` the temp file, then log `XFER_PROGRESS {offset}`.
6. **End.** The sender sends `FILE_END {size, sha256}`. The receiver compares size and hash; on a mismatch it aborts and deletes the temp file.
7. **Commit.** `fsync` the temp file, `renameat2(..., RENAME_NOREPLACE)` (or plain `rename` with `--force`), `fsync` the directory, log `XFER_COMMIT`. Only now does the file have its real name.

### Crash cases and what recovery does

| Crash point | State found on restart | Recovery |
| --- | --- | --- |
| Before `XFER_BEGIN` is durable | No record | Nothing happened; the user sees no job ID |
| Receiver dies mid-stream | `BEGIN` + last `PROGRESS` at offset X, temp file ≥ X bytes | Truncate the temp file to X, send `FILE_REQ from X`, continue (SHA-256 is recomputed over the first X bytes first) |
| Sender dies mid-stream | Receiver sees the connection drop | Job goes to `waiting for peer`, resumes from the last durable offset on reconnect |
| After rename, before `XFER_COMMIT` | `BEGIN` without commit, temp file gone, final file present | Verify the final file's size and SHA-256, then log the commit |
| Source file changed between chunks | Hash mismatch at `FILE_END` | Abort, delete the temp file, report `source changed` |

This is the ACID story for the report: **atomicity** from temp file plus rename, **consistency** from the size and SHA-256 check, **isolation** because nobody else sees the file before rename (and the event loop handles one operation at a time), **durability** from fsync before every logged step.

### Background jobs

Transfers run inside the daemon's event loop, not as extra threads, so `paste` returns at once. The daemon keeps at most 2 active transfers per direction (config). `clipboard jobs` shows the job ID, item, destination, bytes done / total, and state: `running`, `waiting for peer`, `done`, `failed: <reason>`.

## Command flows

Every CLI call opens `/run/clip/ctl.sock`, sends one framed request, waits for one framed reply, and exits. If the socket is missing, the CLI prints `daemon not running, start it with clipboard run`.

**`clipboard run`**

1. Parse flags, write `node.id` on first run (refuse to start if it disagrees with `--node`).
2. Take an exclusive `flock` on `/data/lock` so two daemons can't share one data dir.
3. Recover: snapshot, WAL replay, truncate torn tail.
4. Bind `ctl.sock` and `/shared/<node>.sock`, start dialling the peer.
5. Daemonize (fork, `setsid`, log to `/data/clipd.log`); the parent exits once the child signals it is listening.
6. Resume open transfers.

**`clipboard copy -s TEXT [-n NAME]`**

1. CLI sends `COPY_STRING {text, name}`; daemon rejects it if it exceeds `--max-string`.
2. Assign `seq = next_seq++`, build `ITEM_PUT`, append to WAL, fsync.
3. Insert into memory, reply with the ID, push `OP` to the peer if connected.

**`clipboard copy -f PATH [-n NAME]`**

1. CLI resolves `PATH` to an absolute path and sends it.
2. Daemon `stat`s it: must exist and be a regular file. It records size, mtime and inode.
3. Same as a string from step 2 on; no file bytes move.

**`clipboard list`**

1. Daemon walks the items table, skips removed ones, sorts by `created_ns` then ID.
2. State column: `local` (my item, not acked yet), `synced` (acked by peer), `remote` (peer's item; for files, bytes not here).

**`clipboard paste ID|NAME [-o PATH] [--force]`**

1. Resolve the name or ID; fail on unknown, removed or ambiguous.
2. String: return the bytes; the CLI writes them to stdout with no extra newline.
3. File, local origin: copy it locally with your io\_uring `copy()` into a temp file, then rename. Same commit steps, no network.
4. File, remote origin: run the transfer protocol above and return the job ID.

**`clipboard rm ID|NAME`**

1. Resolve, log `ITEM_RM`, fsync, mark removed, push to the peer.
2. Abort any running transfer of that item.

## Testing and demo plan

Each feature gets one test that breaks it on purpose and checks the guarantee still holds. All tests run from the host with pytest and `docker compose`.

| Test | How | Pass condition |
| --- | --- | --- |
| Durability | Loop `copy -s` 1,000 times on `a`; `docker kill a` at a random moment; restart | Every ID the CLI printed is in `list`; no gaps in `a`'s seq before the last printed one |
| Torn WAL tail | Stop `a`, cut the last 7 bytes off `wal.log`, restart | Daemon starts, logs the truncation, loses only the cut record |
| Corrupted record | Flip one byte in the middle of the last record | CRC check catches it; same as torn tail |
| Catch-up | `docker stop b`; copy 50 items and rm 5 on `a`; start `b` | Both `list` outputs are identical within 2 s |
| Concurrent copies | Both nodes copy 200 items in parallel | Both end with 400 items, same IDs |
| Name clash | Stop the link, copy `-n x` on both, reconnect | `paste x` refuses and lists both IDs |
| Transfer crash (receiver) | Paste a 1 GiB file to `b`; `docker kill b` mid-way; restart | Job resumes from the last progress offset; final SHA-256 matches; no file at the destination before commit |
| Transfer crash (sender) | Same, but kill `a` | Job waits, resumes when `a` returns |
| Source changed | Copy `-f`, then `touch` or append to the file, then paste | `failed: source changed`, no temp file left |
| Remove during transfer | Start a paste, run `rm` on the other node | Transfer aborts, temp file deleted |

Benchmarks for the report, run three times each:

- Copy latency and throughput with fsync per record vs group commit vs no fsync. This shows the price of durability.
- File transfer throughput vs plain `cp` across the shared volume, with 1, 2, 4 and 8 chunks in flight.
- Recovery time vs WAL size (1, 16, 64 MiB), with and without a snapshot.

The live demo is 5 minutes: copy a string on `a`, list on `b`; start a big paste and `docker kill` the receiver halfway; restart it and watch the job finish with a matching hash.

## Implementation roadmap

Four weeks alone is tight but doable if each week ends with a working, tested slice. Don't start the next week until its gate passes.

&#91;embedded content: roadmap · 4 weeks, 4 gates\]

Week 3 (highlighted) is the riskiest: io\_uring plus sockets plus crash recovery. If it slips, drop resume and simply restart a failed transfer from zero; the transaction guarantee (all or nothing) still holds. The items in the bottom band are nice to have; the report can describe them as designed but not built.

## Future work

The design keeps the transport behind one interface (`conn_dial`, `conn_listen`, `conn_send_frame`, `conn_recv_frame`), so going from containers to real PCs is mostly a new transport.

- **Two PCs on the same Wi-Fi:** swap Unix sockets for TCP (`AF_INET`), add discovery with mDNS (Avahi) so `--peer` can be a name instead of an address, add TLS or a pre-shared key.
- **Cable:** a direct Ethernet cable is just TCP again with static addresses.
- **Bluetooth:** RFCOMM sockets on Linux (`AF_BLUETOOTH`) also deliver a byte stream, so the framing and protocol stay the same; pairing and discovery are the real work.
- **More than two nodes:** IDs already carry their origin; you would need a per-origin `have_up_to` vector in `HELLO` (a version vector) and to forward other nodes' operations.
- **Desktop integration:** a small agent that watches the system clipboard (X11/Wayland) and calls `copy -s` automatically.
