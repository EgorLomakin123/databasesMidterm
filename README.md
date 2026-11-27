# Shared Clipboard

A two-node replicated clipboard: a C daemon (`clipd`) in each Docker container keeps a durable
copy of the clipboard (write-ahead log + snapshots) and syncs it with the peer (log shipping
over Unix sockets on a shared volume). File items are replicated as references; their bytes
move later, in the background, as a crash-safe transaction. A Python CLI (`clipboard`) drives it.

See `Shared Clipboard Technical Design.md` for the design and `REPORT.md` for the
implementation report, test results and benchmarks.

## Quick start

```sh
docker compose up -d --build            # nodes a and b

docker compose exec a clipboard copy -s "ssh-key-fingerprint 3f:9a:..." -n key    # -> a1
docker compose exec a sh -c 'head -c 100M /dev/urandom > /files/dataset.csv'
docker compose exec a clipboard copy -f /files/dataset.csv                       # -> a2

docker compose exec b clipboard list
docker compose exec b clipboard paste key
docker compose exec b clipboard paste a2 -o /tmp/          # background job
docker compose exec b clipboard jobs
docker compose exec b clipboard rm key                     # removed on both nodes
```

`./files_a` and `./files_b` on the host are mounted at `/files` in each container.

## Commands

| Command | |
| --- | --- |
| `clipboard run --node a --peer b [--data DIR] [--shared DIR] [--max-string 1MiB] [--foreground]` | start the daemon (daemonizes unless `--foreground`) |
| `clipboard copy -s TEXT [-n NAME]` / `copy -s -` | add a datastring (`-` reads stdin) |
| `clipboard copy -f PATH [-n NAME]` | add a file reference (path, size, mtime, inode) |
| `clipboard list [--json]` | live items from both nodes |
| `clipboard paste ID\|NAME [-o PATH] [--force] [--wait]` | print a string / start a file transfer |
| `clipboard rm ID\|NAME` | remove on both nodes |
| `clipboard jobs [--json]` | background transfers |
| `clipboard debug link up\|down`, `throttle RATE`, `window N`, `fsync none\|group\|per-record`, `wal-limit SIZE`, `snapshot`, `stats` | test and benchmark hooks |

Extra `clipd` flags (pass after `clipboard run ...`): `--wal-limit 16MiB`, `--chunk 256KiB`,
`--window 4`, `--progress 8MiB`, `--max-active 2`, `--fsync group`, `--throttle RATE`, `--ctl PATH`.

## Layout

```
daemon/src/    clipd: loop.c conn.c proto.h ctl.c store.c wal.c snapshot.c repl.c xfer.c uring.c crc32c.c main.c
daemon/tests/  C unit tests (make check)
cli/           clipcli.py (client + CLI), clipboard (entry point)
tools/         waltool.py (inspect/damage a WAL), benchclient.py (in-container load generator)
tests/         pytest suite driving docker compose / docker kill from the host
bench/         run_bench.py -> results.json
```

## Tests and benchmarks

```sh
pip install pytest                               # host side only
python3 -m pytest tests -v                       # ~3 min; CLIP_TEST_BIG_MB=256 for a quicker run
COMPOSE_FILE=docker-compose.yml:docker-compose.asan.yml python3 -m pytest tests   # ASan/UBSan build
python3 bench/run_bench.py                       # copy, xfer, recovery -> bench/results.json
```

Note: Docker's default seccomp profile blocks io_uring, so the compose file sets
`seccomp=unconfined`. Without it `clipd` logs a warning and falls back to pread/pwrite/fdatasync.
