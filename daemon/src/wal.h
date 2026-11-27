/* wal.h - write-ahead log.
 *
 *   +---------+---------+---------+---------+------------------+
 *   | len u32 | crc u32 | lsn u64 | type u8 | payload (len B)  |
 *   +---------+---------+---------+---------+------------------+
 *   crc = CRC32C over lsn, type and payload
 *
 * wal_append() only queues a record. wal_flush() writes all queued records in one
 * io_uring write with a linked fsync (group commit), then, for each record in
 * order, applies it to memory and runs its continuation (reply to CLI, ship to
 * peer, ...). Nothing is visible or acknowledged before it is durable. */
#pragma once
#include "common.h"

#define WAL_HDR 17

typedef void (*wal_cb)(void *arg);

struct recov_stats {
    int snapshot_loaded;
    uint64_t snapshot_lsn;
    uint64_t snapshot_items;
    uint64_t records;
    uint64_t skipped;
    uint64_t truncated_bytes;
    uint64_t wal_bytes;
    double ms;
};
extern struct recov_stats rstats;

int wal_open_and_recover(const char *path, uint64_t after_lsn);
void wal_append(uint8_t type, const void *payload, size_t len, wal_cb cb, void *arg);
void wal_flush(void);
uint64_t wal_size(void);
uint64_t wal_last_lsn(void);
void wal_reset(void); /* after a snapshot covers everything: truncate to 0 */
uint64_t wal_fsyncs(void);
