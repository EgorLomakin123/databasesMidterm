/* snapshot.c - compaction: write full state to snapshot.tmp, fsync, rename to
 * snapshot.bin, fsync the directory, then start a fresh wal.log. Records whose
 * LSN is <= the snapshot LSN are skipped on replay, so a crash between the
 * rename and the WAL truncation is harmless. */
#include "snapshot.h"

#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "common.h"
#include "crc32c.h"
#include "store.h"
#include "uring.h"
#include "wal.h"
#include "xfer.h"

static const char MAGIC[8] = {'C', 'L', 'I', 'P', 'S', 'N', 'P', '1'};
static uint64_t nsnapshots;

int snapshot_load(uint64_t *lsn_out) {
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/snapshot.bin", cfg.data_dir);
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) return errno == ENOENT ? 0 : -1;
    struct stat sb;
    fstat(fd, &sb);
    size_t size = (size_t)sb.st_size;
    uint8_t *d = xmalloc(size ? size : 1);
    size_t got = 0;
    while (got < size) {
        ssize_t r = pread(fd, d + got, size - got, (off_t)got);
        if (r <= 0) break;
        got += (size_t)r;
    }
    close(fd);
    if (got != size || size < 8 + 8 + 1 + 4 || memcmp(d, MAGIC, 8) ||
        crc32c(d, size - 4) != get_le32(d + size - 4)) {
        free(d);
        logmsg("snapshot.bin failed its CRC/format check");
        return -1;
    }
    rd_t r = rd_make(d + 8, size - 12);
    uint64_t lsn = rd_u64(&r);
    char node = (char)rd_u8(&r);
    if (node != cfg.node) {
        free(d);
        logmsg("snapshot.bin belongs to node %c", node);
        return -1;
    }
    int nitems = store_snapshot_load(&r);
    int njobs = nitems >= 0 ? xfer_snapshot_load(&r) : -1;
    free(d);
    if (nitems < 0 || njobs < 0) return -1;
    rstats.snapshot_loaded = 1;
    rstats.snapshot_lsn = lsn;
    rstats.snapshot_items = (uint64_t)nitems;
    *lsn_out = lsn;
    logmsg("loaded snapshot at LSN %llu: %d items, %d open transfers", (unsigned long long)lsn, nitems, njobs);
    return 1;
}

int snapshot_take(void) {
    int64_t t0 = mono_ns();
    buf_t b = {0};
    uint64_t lsn = wal_last_lsn();
    buf_put(&b, MAGIC, 8);
    buf_u64(&b, lsn);
    buf_u8(&b, (uint8_t)cfg.node);
    store_snapshot_encode(&b);
    xfer_snapshot_encode(&b);
    buf_u32(&b, crc32c(b.p, b.len));

    char tmp[PATH_MAX], fin[PATH_MAX];
    snprintf(tmp, sizeof tmp, "%s/snapshot.tmp", cfg.data_dir);
    snprintf(fin, sizeof fin, "%s/snapshot.bin", cfg.data_dir);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    int ok = fd >= 0 && uio_pwrite_all(fd, b.p, b.len, 0) == 0 && fsync(fd) == 0;
    if (fd >= 0) close(fd);
    ok = ok && rename(tmp, fin) == 0 && fsync_dir_of(fin) == 0;
    if (!ok) {
        logmsg("snapshot failed: %s (WAL kept)", strerror(errno));
        unlink(tmp);
        buf_free(&b);
        return -1;
    }
    uint64_t old = wal_size();
    wal_reset();
    nsnapshots++;
    logmsg("snapshot at LSN %llu written (%zu bytes, WAL was %llu bytes) in %.1f ms", (unsigned long long)lsn, b.len,
           (unsigned long long)old, (mono_ns() - t0) / 1e6);
    buf_free(&b);
    return 0;
}
