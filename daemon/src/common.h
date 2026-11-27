/* common.h - shared helpers: buffers, readers, logging, configuration. */
#pragma once
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <limits.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/types.h>

#define MAX_NAME 64
#define MAX_WINDOW 16

enum { FSYNC_NONE = 0, FSYNC_GROUP = 1, FSYNC_PER_RECORD = 2 };

struct config {
    char node, peer;
    char data_dir[PATH_MAX];
    char shared_dir[PATH_MAX];
    char ctl_path[PATH_MAX];
    size_t max_string;      /* --max-string */
    int foreground;
    size_t chunk_size;      /* transfer chunk, default 256 KiB */
    int window;             /* chunks in flight, default 4 */
    uint64_t progress_every;/* XFER_PROGRESS interval, default 8 MiB */
    uint64_t wal_limit;     /* snapshot when wal.log exceeds this; 0 = never */
    int max_active;         /* active transfers per direction */
    int fsync_mode;
    uint64_t throttle_bps;  /* sender rate limit, 0 = unlimited (test/demo aid) */
    int link_enabled;       /* debug: simulate a partition */
};
extern struct config cfg;

/* growable byte buffer, little-endian encoders */
typedef struct {
    uint8_t *p;
    size_t len, cap;
} buf_t;

void buf_reserve(buf_t *b, size_t extra);
void buf_put(buf_t *b, const void *p, size_t n);
void buf_u8(buf_t *b, uint8_t v);
void buf_u32(buf_t *b, uint32_t v);
void buf_u64(buf_t *b, uint64_t v);
void buf_i64(buf_t *b, int64_t v);
void buf_bytes(buf_t *b, const void *p, uint32_t n); /* u32 length prefix */
void buf_str(buf_t *b, const char *s);               /* u32 length prefix */
void buf_free(buf_t *b);

/* bounds-checked reader; any overrun sets err and returns zeros */
typedef struct {
    const uint8_t *p;
    size_t len, pos;
    int err;
} rd_t;

rd_t rd_make(const void *p, size_t n);
const uint8_t *rd_raw(rd_t *r, size_t n);
uint8_t rd_u8(rd_t *r);
uint32_t rd_u32(rd_t *r);
uint64_t rd_u64(rd_t *r);
int64_t rd_i64(rd_t *r);
const uint8_t *rd_bytes(rd_t *r, uint32_t *n);
char *rd_strdup(rd_t *r);

void put_le32(uint8_t *p, uint32_t v);
void put_le64(uint8_t *p, uint64_t v);
uint32_t get_le32(const uint8_t *p);
uint64_t get_le64(const uint8_t *p);

void *xmalloc(size_t n);
void *xcalloc(size_t a, size_t b);
void *xrealloc(void *p, size_t n);
char *xstrdup(const char *s);

int64_t now_ns(void);   /* wall clock */
int64_t mono_ms(void);  /* monotonic */
int64_t mono_ns(void);

void log_open_file(const char *path);
void logmsg(const char *fmt, ...) __attribute__((format(printf, 1, 2)));

void format_id(char *out, size_t n, char origin, uint64_t seq);
int fsync_dir_of(const char *path);
void sha_hex(const uint8_t sha[32], char out[65]);
