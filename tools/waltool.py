#!/usr/bin/env python3
"""waltool - inspect and deliberately damage a clipd wal.log (for tests).

  waltool.py dump  WAL            list records (offset, len, lsn, type, crc ok?)
  waltool.py cut   WAL N          cut the last N bytes off (torn write)
  waltool.py flip  WAL            flip one byte in the middle of the last record's payload
  waltool.py tear  WAL TYPE       truncate in the middle of the last record of TYPE (e.g. ITEM_PUT),
                                  as a crash during that write would (later records go too)
"""
import struct
import sys

TYPES = {1: "ITEM_PUT", 2: "ITEM_RM", 3: "PEER_ACK", 4: "XFER_BEGIN", 5: "XFER_PROGRESS",
         6: "XFER_COMMIT", 7: "XFER_ABORT"}
HDR = 17


def crc32c(data, crc=0):
    tbl = crc32c.table
    crc ^= 0xFFFFFFFF
    for b in data:
        crc = tbl[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFF


def _mk():
    t = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = (c >> 1) ^ 0x82F63B78 if c & 1 else c >> 1
        t.append(c)
    return t


crc32c.table = _mk()


def records(data):
    pos = 0
    while pos + HDR <= len(data):
        ln, crc, lsn, typ = struct.unpack_from("<IIQB", data, pos)
        if pos + HDR + ln > len(data):
            break
        ok = crc32c(data[pos + 8:pos + HDR + ln]) == crc
        yield pos, ln, lsn, typ, ok
        if not ok:
            break
        pos += HDR + ln


def main():
    cmd, path = sys.argv[1], sys.argv[2]
    data = bytearray(open(path, "rb").read())
    recs = list(records(data))
    if cmd == "dump":
        for off, ln, lsn, typ, ok in recs:
            print(f"{off:10d} len={ln:<8d} lsn={lsn:<8d} {TYPES.get(typ, typ):<14} {'ok' if ok else 'BAD CRC'}")
        print(f"{len(recs)} records, {len(data)} bytes")
    elif cmd == "cut":
        n = int(sys.argv[3])
        open(path, "r+b").truncate(len(data) - n)
        print(f"cut {n} bytes: {len(data)} -> {len(data) - n}")
    elif cmd == "flip":
        off, ln, lsn, typ, ok = recs[-1]
        at = off + HDR + ln // 2
        data[at] ^= 0xFF
        open(path, "wb").write(data)
        print(f"flipped byte {at} inside record lsn={lsn} ({TYPES.get(typ, typ)})")
    elif cmd == "tear":
        want = {v: k for k, v in TYPES.items()}[sys.argv[3]]
        off, ln, lsn, typ, ok = [r for r in recs if r[3] == want][-1]
        cut = off + HDR + ln // 2
        open(path, "r+b").truncate(cut)
        print(f"tore record lsn={lsn} ({sys.argv[3]}) at byte {cut}: {len(data)} -> {cut}")
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
