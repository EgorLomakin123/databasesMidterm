"""clipboard - thin CLI for the shared clipboard daemon (clipd).

Every command except `run` opens the control socket, sends one framed request,
reads one framed reply and exits. Standard library only.

Frame: u32 len | u8 type | payload   (little-endian, strings are u32-length-prefixed)
"""
import argparse
import json
import os
import socket
import struct
import sys
import time

CTL_COPY_STRING, CTL_COPY_FILE, CTL_LIST, CTL_PASTE, CTL_RM, CTL_JOBS, CTL_DEBUG = range(1, 8)
CTL_OK, CTL_ERR = 0x80, 0x81
IT_STRING, IT_FILE = 1, 2

DEFAULT_CTL = os.environ.get("CLIP_CTL", "/run/clip/ctl.sock")


class ClipError(Exception):
    pass


class Writer:
    def __init__(self):
        self.parts = []

    def u8(self, v):
        self.parts.append(struct.pack("<B", v))
        return self

    def u64(self, v):
        self.parts.append(struct.pack("<Q", v))
        return self

    def bytes_(self, b):
        self.parts.append(struct.pack("<I", len(b)) + b)
        return self

    def str_(self, s):
        return self.bytes_((s or "").encode())

    def data(self):
        return b"".join(self.parts)


class Reader:
    def __init__(self, b):
        self.b, self.pos = b, 0

    def _take(self, n):
        if self.pos + n > len(self.b):
            raise ClipError("truncated reply from daemon")
        v = self.b[self.pos:self.pos + n]
        self.pos += n
        return v

    def u8(self):
        return self._take(1)[0]

    def u32(self):
        return struct.unpack("<I", self._take(4))[0]

    def u64(self):
        return struct.unpack("<Q", self._take(8))[0]

    def i64(self):
        return struct.unpack("<q", self._take(8))[0]

    def bytes_(self):
        return self._take(self.u32())

    def str_(self):
        return self.bytes_().decode(errors="replace")


def _recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ClipError("daemon closed the connection")
        buf += chunk
    return bytes(buf)


class Client:
    def __init__(self, path=None):
        self.path = path or DEFAULT_CTL
        self.sock = None

    def connect(self):
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            s.connect(self.path)
        except (FileNotFoundError, ConnectionRefusedError):
            s.close()
            raise ClipError("daemon not running, start it with clipboard run")
        self.sock = s
        return self

    def close(self):
        if self.sock:
            self.sock.close()
            self.sock = None

    def request(self, mtype, payload=b""):
        if not self.sock:
            self.connect()
        self.sock.sendall(struct.pack("<IB", len(payload), mtype) + payload)
        hdr = _recv_exact(self.sock, 5)
        n, rtype = struct.unpack("<IB", hdr)
        body = _recv_exact(self.sock, n)
        if rtype == CTL_ERR:
            raise ClipError(body.decode(errors="replace"))
        return Reader(body)

    # --- typed calls -------------------------------------------------------
    def copy_string(self, data, name=None):
        return self.request(CTL_COPY_STRING, Writer().str_(name).bytes_(data).data()).str_()

    def copy_file(self, path, name=None):
        return self.request(CTL_COPY_FILE, Writer().str_(name).str_(os.path.abspath(path)).data()).str_()

    def list(self):
        r = self.request(CTL_LIST)
        out = []
        for _ in range(r.u32()):
            out.append({
                "id": r.str_(), "name": r.str_(),
                "type": {IT_STRING: "string", IT_FILE: "file"}.get(r.u8(), "?"),
                "origin": chr(r.u8()), "size": r.u64(), "state": r.str_(),
                "created_ns": r.i64(), "path": r.str_(),
            })
        return out

    def paste(self, ref, dest, force=False):
        r = self.request(CTL_PASTE, Writer().str_(ref).str_(dest).u8(1 if force else 0).data())
        if r.u8() == 0:
            return {"kind": "string", "data": r.bytes_()}
        return {"kind": "job", "job": r.u64(), "item": r.str_(), "dest": r.str_()}

    def rm(self, ref):
        return self.request(CTL_RM, Writer().str_(ref).data()).str_()

    def jobs(self):
        r = self.request(CTL_JOBS)
        out = []
        for _ in range(r.u32()):
            out.append({
                "job": r.u64(), "item": r.str_(), "dest": r.str_(), "done": r.u64(), "total": r.u64(),
                "state": r.str_(), "start_ns": r.i64(), "end_ns": r.i64(), "sha256": r.str_(),
                "resumed_from": r.u64(),
            })
        return out

    def debug(self, cmd, arg=""):
        return self.request(CTL_DEBUG, Writer().str_(cmd).str_(arg).data()).str_()


def call(fn, *a, **kw):
    """One request per connection, as the design specifies."""
    c = Client().connect()
    try:
        return getattr(c, fn)(*a, **kw)
    finally:
        c.close()


def human(n):
    if n < 1024:
        return f"{n} B"
    for unit in ("KiB", "MiB", "GiB", "TiB"):
        n /= 1024.0
        if n < 1024 or unit == "TiB":
            return f"{n:.0f} {unit}" if n >= 100 else f"{n:.1f} {unit}"


def table(rows, headers):
    widths = [len(h) for h in headers]
    for row in rows:
        widths = [max(w, len(str(c))) for w, c in zip(widths, row)]
    lines = ["  ".join(str(c).ljust(w) for c, w in zip(r, widths)).rstrip() for r in [headers] + rows]
    return "\n".join(lines)


# --- commands --------------------------------------------------------------
def cmd_run(args, extra):
    argv = ["clipd", "--node", args.node, "--peer", args.peer]
    for flag in ("data", "shared", "max_string", "ctl"):
        v = getattr(args, flag)
        if v:
            argv += ["--" + flag.replace("_", "-"), v]
    if args.foreground:
        argv.append("--foreground")
    argv += extra
    binary = os.environ.get("CLIPD", "clipd")
    os.execvp(binary, [binary] + argv[1:])


def cmd_copy(args):
    if (args.string is None) == (args.file is None):
        raise ClipError("give exactly one of -s TEXT or -f PATH")
    if args.string is not None:
        text = sys.stdin.read() if args.string == "-" else args.string
        print(call("copy_string", text.encode(), args.name))
    else:
        print(call("copy_file", args.file, args.name))


def cmd_list(args):
    items = call("list")
    if args.json:
        print(json.dumps(items))
        return
    rows = [[i["id"], i["name"] or "-", i["type"], i["origin"], human(i["size"]), i["state"]] for i in items]
    print(table(rows, ["ID", "NAME", "TYPE", "ORIGIN", "SIZE", "STATE"]))


def cmd_paste(args):
    dest = os.path.abspath(args.output) + ("/" if args.output and args.output.endswith("/") else "") \
        if args.output else os.getcwd()
    res = call("paste", args.ref, dest, args.force)
    if res["kind"] == "string":
        sys.stdout.buffer.write(res["data"])
        sys.stdout.flush()
        return
    print(f"job {res['job']} started: {res['item']} -> {res['dest']}", flush=True)
    if args.wait:
        while True:
            j = next(x for x in call("jobs") if x["job"] == res["job"])
            if j["state"] == "done":
                print(f"job {j['job']} done: sha256 {j['sha256']}")
                return
            if j["state"].startswith("failed"):
                raise ClipError(f"job {j['job']} {j['state']}")
            time.sleep(0.1)


def cmd_rm(args):
    print(call("rm", args.ref))


def cmd_jobs(args):
    jobs = call("jobs")
    if args.json:
        print(json.dumps(jobs))
        return
    rows = []
    for j in jobs:
        pct = 100.0 * j["done"] / j["total"] if j["total"] else 100.0
        rows.append([j["job"], j["item"], j["dest"], f"{human(j['done'])} / {human(j['total'])} ({pct:.0f}%)",
                     j["state"]])
    print(table(rows, ["JOB", "ITEM", "DEST", "PROGRESS", "STATE"]))


def parse_size(s):
    s = s.strip()
    units = {"k": 1 << 10, "m": 1 << 20, "g": 1 << 30}
    num = s.rstrip("BbIi").rstrip()
    mult = 1
    if num and num[-1].lower() in units:
        mult = units[num[-1].lower()]
        num = num[:-1]
    return int(float(num) * mult)


def cmd_debug(args):
    arg = args.arg or ""
    if args.cmd in ("throttle", "wal-limit") and arg:
        arg = str(parse_size(arg))
    out = call("debug", args.cmd, arg)
    print(out)


def build_parser():
    p = argparse.ArgumentParser(prog="clipboard", description="Two-node replicated clipboard")
    sub = p.add_subparsers(dest="command", required=True)

    r = sub.add_parser("run", help="start the daemon")
    r.add_argument("--node", required=True)
    r.add_argument("--peer", required=True)
    r.add_argument("--data")
    r.add_argument("--shared")
    r.add_argument("--max-string", dest="max_string")
    r.add_argument("--ctl")
    r.add_argument("--foreground", action="store_true")

    c = sub.add_parser("copy", help="add a datastring (-s) or a file reference (-f)")
    c.add_argument("-s", dest="string", metavar="TEXT", help="text to copy ('-' reads stdin)")
    c.add_argument("-f", dest="file", metavar="PATH")
    c.add_argument("-n", dest="name")

    l = sub.add_parser("list", help="list live items from both nodes")
    l.add_argument("--json", action="store_true")

    pa = sub.add_parser("paste", help="print a string or start a file transfer")
    pa.add_argument("ref", metavar="ID|NAME")
    pa.add_argument("-o", dest="output", metavar="PATH")
    pa.add_argument("--force", action="store_true")
    pa.add_argument("--wait", action="store_true", help="block until the file transfer finishes")

    rm = sub.add_parser("rm", help="remove an item on both nodes")
    rm.add_argument("ref", metavar="ID|NAME")

    j = sub.add_parser("jobs", help="show background transfers")
    j.add_argument("--json", action="store_true")

    d = sub.add_parser("debug", help="test hooks: link up|down, throttle RATE, window N, fsync MODE, "
                                     "wal-limit SIZE, snapshot, stats")
    d.add_argument("cmd")
    d.add_argument("arg", nargs="?")
    return p


def main(argv=None):
    parser = build_parser()
    args, extra = parser.parse_known_args(argv)
    if extra and args.command != "run":
        parser.error("unrecognized arguments: " + " ".join(extra))
    try:
        if args.command == "run":
            cmd_run(args, extra)
        else:
            {"copy": cmd_copy, "list": cmd_list, "paste": cmd_paste, "rm": cmd_rm, "jobs": cmd_jobs,
             "debug": cmd_debug}[args.command](args)
    except ClipError as e:
        print(f"clipboard: {e}", file=sys.stderr)
        sys.exit(1)
    except BrokenPipeError:
        pass


if __name__ == "__main__":
    main()
