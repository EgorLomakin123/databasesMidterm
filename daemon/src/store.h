/* store.h - in-memory clipboard state: items (uthash by ID and by name) and counters.
 * Memory is a cache of the WAL: it changes only through apply_record(). */
#pragma once
#include <uthash.h>

#include "common.h"

typedef struct item {
    uint64_t key; /* origin << 56 | seq */
    char origin;
    uint64_t seq;
    uint64_t put_opseq; /* origin's op sequence number of the ITEM_PUT */
    char *name;
    uint8_t type;
    int64_t created_ns;
    uint8_t *data; /* STRING */
    uint32_t data_len;
    char *path; /* FILE */
    uint64_t size;
    int64_t mtime_ns;
    uint64_t inode;
    uint8_t removed;
    uint8_t placeholder; /* tombstone arrived before the item ("born removed") */
    uint64_t rm_opseq;   /* op seq of *my* tombstone for it, 0 if none */
    UT_hash_handle hh;
} item_t;

struct state {
    uint64_t next_item_seq; /* my next item seq (IDs a1, a2, ...) */
    uint64_t next_op_seq;   /* my next replication op seq */
    uint64_t peer_acked;    /* peer durably holds my ops up to this */
    uint64_t recv_upto;     /* I durably hold the peer's ops up to this */
    uint64_t next_job;
};
extern struct state st;

/* WAL record types */
enum {
    WAL_ITEM_PUT = 1,
    WAL_ITEM_RM = 2,
    WAL_PEER_ACK = 3,
    WAL_XFER_BEGIN = 4,
    WAL_XFER_PROGRESS = 5,
    WAL_XFER_COMMIT = 6,
    WAL_XFER_ABORT = 7,
};

item_t *store_find(char origin, uint64_t seq);
item_t *store_resolve(const char *ref, char *err, size_t errlen);
void item_encode(buf_t *b, const item_t *it);
item_t *item_decode(rd_t *r);
void item_free(item_t *it);
const char *item_state(const item_t *it);
size_t store_count(int live_only);
uint64_t store_max_seq(char origin);

/* payload of an ITEM_RM: author, opseq, target origin, target seq */
void rm_encode(buf_t *b, char author, uint64_t opseq, char origin, uint64_t seq);

/* apply one durable record to memory; live=1 when it was just fsynced (not replay) */
void apply_record(uint8_t type, const uint8_t *p, size_t n, int live);

/* encode my ops with opseq > after into OP frames, in opseq order; returns highest opseq */
typedef void (*op_sink)(uint64_t opseq, const uint8_t *frame, size_t len);
uint64_t store_ship_ops(uint64_t after, op_sink sink);
void store_encode_put_op(buf_t *b, const item_t *it);
void store_encode_rm_op(buf_t *b, const item_t *it);

void store_list(buf_t *out);
void store_snapshot_encode(buf_t *b);
int store_snapshot_load(rd_t *r);
