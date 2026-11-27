#include "wal.h"

#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "crc32c.h"
#include "snapshot.h"
#include "store.h"
#include "uring.h"

struct recov_stats rstats;

typedef struct {
    uint8_t type;
    size_t off, len; /* payload position inside the batch buffer */
    wal_cb cb;
    void *arg;
} pending_t;

static int wal_fd = -1;
static uint64_t wal_off;
static uint64_t next_lsn = 1;
static buf_t batch;
static pending_t *pend;
static size_t npend, cappend;
static uint64_t nfsyncs;
static int in_flush;

uint64_t wal_size(void) { return wal_off; }
uint64_t wal_last_lsn(void) { return next_lsn - 1; }
uint64_t wal_fsyncs(void) { return nfsyncs; }

static uint32_t rec_crc(const uint8_t *lsn8, uint8_t type, const uint8_t *payload, size_t len) {
    uint32_t c = crc32c_update(0, lsn8, 8);
    c = crc32c_update(c, &type, 1);
    return crc32c_update(c, payload, len);
}

int wal_open_and_recover(const char *path, uint64_t after_lsn) {
    wal_fd = open(path, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (wal_fd < 0) return -1;
    struct stat sb;
    if (fstat(wal_fd, &sb) < 0) return -1;
    size_t size = (size_t)sb.st_size;
    uint8_t *data = xmalloc(size ? size : 1);
    size_t got = 0;
    while (got < size) {
        ssize_t r = pread(wal_fd, data + got, size - got, (off_t)got);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) break;
        got += (size_t)r;
    }
    size = got;
    rstats.wal_bytes = size;
    next_lsn = after_lsn + 1;

    size_t pos = 0;
    const char *why = NULL;
    while (pos < size) {
        if (size - pos < WAL_HDR) { why = "short header"; break; }
        const uint8_t *h = data + pos;
        uint32_t len = get_le32(h);
        uint32_t crc = get_le32(h + 4);
        uint64_t lsn = get_le64(h + 8);
        uint8_t type = h[16];
        if (len > (256u << 20) || size - pos - WAL_HDR < len) { why = "short record"; break; }
        if (rec_crc(h + 8, type, h + WAL_HDR, len) != crc) { why = "CRC mismatch"; break; }
        if (lsn <= after_lsn) {
            rstats.skipped++; /* already covered by the snapshot */
        } else {
            apply_record(type, h + WAL_HDR, len, 0);
            rstats.records++;
        }
        if (lsn >= next_lsn) next_lsn = lsn + 1;
        pos += WAL_HDR + len;
    }
    if (pos < size) {
        /* torn or corrupt tail from a crash: cut it so later appends don't land after garbage */
        logmsg("WAL recovery: %s at offset %zu, truncating %zu trailing byte(s)", why, pos, size - pos);
        rstats.truncated_bytes = size - pos;
        if (ftruncate(wal_fd, (off_t)pos) < 0 || fsync(wal_fd) < 0) {
            free(data);
            return -1;
        }
    }
    free(data);
    wal_off = pos;
    return 0;
}

void wal_append(uint8_t type, const void *payload, size_t len, wal_cb cb, void *arg) {
    uint8_t h[WAL_HDR];
    uint64_t lsn = next_lsn++;
    put_le32(h, (uint32_t)len);
    put_le64(h + 8, lsn);
    h[16] = type;
    put_le32(h + 4, rec_crc(h + 8, type, payload, len));
    buf_put(&batch, h, WAL_HDR);
    if (npend == cappend) {
        cappend = cappend ? cappend * 2 : 64;
        pend = xrealloc(pend, cappend * sizeof *pend);
    }
    pend[npend++] = (pending_t){type, batch.len, len, cb, arg};
    buf_put(&batch, payload, len);
}

static void fatal_io(const char *what, int err) {
    logmsg("FATAL: WAL %s failed: %s; stopping (fail-stop keeps the log consistent)", what, strerror(-err));
    exit(2);
}

void wal_flush(void) {
    if (in_flush || !npend) return; /* continuations append; the outer loop picks them up */
    in_flush = 1;
    while (npend) {
        buf_t b = batch;
        pending_t *p = pend;
        size_t n = npend;
        batch = (buf_t){0};
        pend = NULL;
        npend = cappend = 0;

        if (cfg.fsync_mode == FSYNC_PER_RECORD) {
            for (size_t i = 0; i < n; i++) {
                size_t start = p[i].off - WAL_HDR, len = WAL_HDR + p[i].len;
                int r = uio_write_fsync(wal_fd, b.p + start, len, wal_off + start, 1);
                if (r < 0) fatal_io("write+fsync", r);
                nfsyncs++;
            }
        } else {
            int r = uio_write_fsync(wal_fd, b.p, b.len, wal_off, cfg.fsync_mode == FSYNC_GROUP);
            if (r < 0) fatal_io("write+fsync", r);
            if (cfg.fsync_mode == FSYNC_GROUP) nfsyncs++;
        }
        wal_off += b.len;

        for (size_t i = 0; i < n; i++) {
            apply_record(p[i].type, b.p + p[i].off, p[i].len, 1);
            if (p[i].cb) p[i].cb(p[i].arg);
        }
        buf_free(&b);
        free(p);
    }
    in_flush = 0;
    if (cfg.wal_limit && wal_off > cfg.wal_limit) snapshot_take();
}

void wal_reset(void) {
    if (ftruncate(wal_fd, 0) < 0 || fsync(wal_fd) < 0) fatal_io("truncate", -errno);
    wal_off = 0;
}
