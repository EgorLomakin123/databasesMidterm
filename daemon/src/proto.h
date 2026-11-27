/* proto.h - wire format shared by the control socket and the peer socket.
 *
 *   +---------+---------+-----------------+
 *   | len u32 | type u8 | payload (len B) |
 *   +---------+---------+-----------------+
 *
 * All integers are little-endian; strings/bytes are u32-length-prefixed.
 * The Python CLI (cli/clipcli.py) mirrors these constants. */
#pragma once
#include "common.h"

#define FRAME_HDR 5
#define MAX_FRAME (256u * 1024 * 1024)

/* control requests (CLI -> daemon) */
enum {
    CTL_COPY_STRING = 1, /* str name, bytes data */
    CTL_COPY_FILE = 2,   /* str name, str abs path */
    CTL_LIST = 3,
    CTL_PASTE = 4,       /* str ref, str dest, u8 force */
    CTL_RM = 5,          /* str ref */
    CTL_JOBS = 6,
    CTL_DEBUG = 7,       /* str cmd, str arg */
};
/* control replies */
enum { CTL_OK = 0x80, CTL_ERR = 0x81 /* str message */ };

/* peer messages */
enum {
    P_HELLO = 0x10,      /* u8 node, u64 have_up_to (I hold your ops up to), u64 max seq of your items I hold */
    P_OP = 0x11,         /* u8 wal_type, wal payload (log shipping: stored verbatim) */
    P_ACK = 0x12,        /* u64 opseq */
    P_FILE_REQ = 0x20,   /* u64 job, u8 origin, u64 seq, u64 from_offset */
    P_CHUNK = 0x21,      /* u64 job, u64 offset, u32 crc32c, bytes data */
    P_FILE_END = 0x22,   /* u64 job, u64 size, 32B sha256 */
    P_FILE_ERR = 0x23,   /* u64 job, str reason */
    P_FILE_CANCEL = 0x24 /* u64 job */
};

/* item types */
enum { IT_NONE = 0, IT_STRING = 1, IT_FILE = 2 };
