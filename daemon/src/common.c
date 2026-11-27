#include "common.h"

#include <errno.h>
#include <fcntl.h>
#include <libgen.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

struct config cfg;
static FILE *logfp;

void *xmalloc(size_t n) {
    void *p = malloc(n ? n : 1);
    if (!p) { perror("malloc"); abort(); }
    return p;
}
void *xcalloc(size_t a, size_t b) {
    void *p = calloc(a ? a : 1, b ? b : 1);
    if (!p) { perror("calloc"); abort(); }
    return p;
}
void *xrealloc(void *p, size_t n) {
    p = realloc(p, n ? n : 1);
    if (!p) { perror("realloc"); abort(); }
    return p;
}
char *xstrdup(const char *s) {
    char *d = strdup(s ? s : "");
    if (!d) abort();
    return d;
}

void put_le32(uint8_t *p, uint32_t v) { for (int i = 0; i < 4; i++) p[i] = (uint8_t)(v >> (8 * i)); }
void put_le64(uint8_t *p, uint64_t v) { for (int i = 0; i < 8; i++) p[i] = (uint8_t)(v >> (8 * i)); }
uint32_t get_le32(const uint8_t *p) {
    uint32_t v = 0;
    for (int i = 0; i < 4; i++) v |= (uint32_t)p[i] << (8 * i);
    return v;
}
uint64_t get_le64(const uint8_t *p) {
    uint64_t v = 0;
    for (int i = 0; i < 8; i++) v |= (uint64_t)p[i] << (8 * i);
    return v;
}

void buf_reserve(buf_t *b, size_t extra) {
    if (b->len + extra <= b->cap) return;
    size_t nc = b->cap ? b->cap * 2 : 256;
    while (nc < b->len + extra) nc *= 2;
    b->p = xrealloc(b->p, nc);
    b->cap = nc;
}
void buf_put(buf_t *b, const void *p, size_t n) {
    if (!n) return;
    buf_reserve(b, n);
    memcpy(b->p + b->len, p, n);
    b->len += n;
}
void buf_u8(buf_t *b, uint8_t v) { buf_put(b, &v, 1); }
void buf_u32(buf_t *b, uint32_t v) { uint8_t t[4]; put_le32(t, v); buf_put(b, t, 4); }
void buf_u64(buf_t *b, uint64_t v) { uint8_t t[8]; put_le64(t, v); buf_put(b, t, 8); }
void buf_i64(buf_t *b, int64_t v) { buf_u64(b, (uint64_t)v); }
void buf_bytes(buf_t *b, const void *p, uint32_t n) { buf_u32(b, n); buf_put(b, p, n); }
void buf_str(buf_t *b, const char *s) { buf_bytes(b, s, s ? (uint32_t)strlen(s) : 0); }
void buf_free(buf_t *b) { free(b->p); b->p = NULL; b->len = b->cap = 0; }

rd_t rd_make(const void *p, size_t n) { rd_t r = {p, n, 0, 0}; return r; }
const uint8_t *rd_raw(rd_t *r, size_t n) {
    if (r->err || r->len - r->pos < n) { r->err = 1; return NULL; }
    const uint8_t *p = r->p + r->pos;
    r->pos += n;
    return p;
}
uint8_t rd_u8(rd_t *r) { const uint8_t *p = rd_raw(r, 1); return p ? p[0] : 0; }
uint32_t rd_u32(rd_t *r) { const uint8_t *p = rd_raw(r, 4); return p ? get_le32(p) : 0; }
uint64_t rd_u64(rd_t *r) { const uint8_t *p = rd_raw(r, 8); return p ? get_le64(p) : 0; }
int64_t rd_i64(rd_t *r) { return (int64_t)rd_u64(r); }
const uint8_t *rd_bytes(rd_t *r, uint32_t *n) {
    *n = rd_u32(r);
    const uint8_t *p = rd_raw(r, *n);
    if (!p) *n = 0;
    return p;
}
char *rd_strdup(rd_t *r) {
    uint32_t n;
    const uint8_t *p = rd_bytes(r, &n);
    char *s = xmalloc((size_t)n + 1);
    if (p) memcpy(s, p, n);
    s[p ? n : 0] = 0;
    return s;
}

int64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}
int64_t mono_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}
int64_t mono_ms(void) { return mono_ns() / 1000000; }

void log_open_file(const char *path) {
    logfp = fopen(path, "a");
    if (logfp) setvbuf(logfp, NULL, _IOLBF, 0);
}

void logmsg(const char *fmt, ...) {
    char msg[2048];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    struct tm tm;
    gmtime_r(&ts.tv_sec, &tm);
    char line[2200];
    snprintf(line, sizeof line, "%02d:%02d:%02d.%03ld clipd[%c] %s\n", tm.tm_hour, tm.tm_min, tm.tm_sec,
             ts.tv_nsec / 1000000, cfg.node ? cfg.node : '?', msg);
    fputs(line, stderr);
    fflush(stderr);
    if (logfp) fputs(line, logfp);
}

void format_id(char *out, size_t n, char origin, uint64_t seq) {
    snprintf(out, n, "%c%llu", origin, (unsigned long long)seq);
}

int fsync_dir_of(const char *path) {
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof tmp, "%s", path);
    int fd = open(dirname(tmp), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) return -1;
    int r = fsync(fd);
    close(fd);
    return r;
}

void sha_hex(const uint8_t sha[32], char out[65]) {
    static const char *hx = "0123456789abcdef";
    for (int i = 0; i < 32; i++) { out[2 * i] = hx[sha[i] >> 4]; out[2 * i + 1] = hx[sha[i] & 15]; }
    out[64] = 0;
}
