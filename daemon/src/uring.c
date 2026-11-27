#include "uring.h"

#include <errno.h>
#include <liburing.h>
#include <string.h>
#include <unistd.h>

#include "common.h"

static struct io_uring ring;
static int ring_ok;

int uio_init(unsigned entries) {
    int r = io_uring_queue_init(entries, &ring, 0);
    if (r < 0) {
        logmsg("io_uring unavailable (%s); using synchronous pread/pwrite fallback", strerror(-r));
        ring_ok = 0;
        return -1;
    }
    ring_ok = 1;
    return 0;
}

int uio_enabled(void) { return ring_ok; }

static struct io_uring_sqe *get_sqe(void) {
    struct io_uring_sqe *s = io_uring_get_sqe(&ring);
    if (!s) {
        io_uring_submit(&ring);
        s = io_uring_get_sqe(&ring);
    }
    return s;
}

static int wait_one(uint64_t *data, int *res) {
    struct io_uring_cqe *cqe;
    int r;
    do r = io_uring_wait_cqe(&ring, &cqe); while (r == -EINTR);
    if (r < 0) return r;
    *data = (uint64_t)(uintptr_t)io_uring_cqe_get_data(cqe);
    *res = cqe->res;
    io_uring_cqe_seen(&ring, cqe);
    return 0;
}

/* Short writes are resubmitted for the rest (fix from the original copy()). */
int uio_pwrite_all(int fd, const void *buf, size_t len, uint64_t off) {
    const uint8_t *p = buf;
    while (len) {
        ssize_t r;
        size_t n = len > (1u << 30) ? (1u << 30) : len;
        if (ring_ok) {
            struct io_uring_sqe *s = get_sqe();
            io_uring_prep_write(s, fd, p, (unsigned)n, off);
            io_uring_sqe_set_data(s, NULL);
            io_uring_submit(&ring);
            uint64_t d;
            int res;
            if (wait_one(&d, &res) < 0) return -EIO;
            r = res;
        } else {
            r = pwrite(fd, p, n, (off_t)off);
            if (r < 0) r = -errno;
        }
        if (r == -EINTR || r == -EAGAIN) continue;
        if (r < 0) return (int)r;
        if (r == 0) return -EIO;
        p += r;
        len -= (size_t)r;
        off += (uint64_t)r;
    }
    return 0;
}

int uio_fsync(int fd) {
    if (!ring_ok) return fdatasync(fd) < 0 ? -errno : 0;
    struct io_uring_sqe *s = get_sqe();
    io_uring_prep_fsync(s, fd, IORING_FSYNC_DATASYNC);
    io_uring_sqe_set_data(s, NULL);
    io_uring_submit(&ring);
    uint64_t d;
    int res;
    if (wait_one(&d, &res) < 0) return -EIO;
    return res < 0 ? res : 0;
}

/* WAL append: write, then a linked fsync (IOSQE_IO_LINK) in the same submission.
 * A short write severs the link (fsync completes with -ECANCELED); then the
 * remainder is written and the fsync issued separately. */
int uio_write_fsync(int fd, const void *buf, size_t len, uint64_t off, int do_fsync) {
    if (!ring_ok || len > (1u << 30)) {
        int r = uio_pwrite_all(fd, buf, len, off);
        if (r < 0 || !do_fsync) return r;
        return uio_fsync(fd);
    }
    struct io_uring_sqe *w = get_sqe();
    io_uring_prep_write(w, fd, buf, (unsigned)len, off);
    io_uring_sqe_set_data(w, (void *)1);
    if (do_fsync) {
        w->flags |= IOSQE_IO_LINK;
        struct io_uring_sqe *f = get_sqe();
        io_uring_prep_fsync(f, fd, IORING_FSYNC_DATASYNC);
        io_uring_sqe_set_data(f, (void *)2);
    }
    io_uring_submit(&ring);
    int wres = 0, fres = 0;
    for (int i = 0; i < (do_fsync ? 2 : 1); i++) {
        uint64_t d;
        int res;
        if (wait_one(&d, &res) < 0) return -EIO;
        if (d == 1) wres = res;
        else fres = res;
    }
    if (wres < 0 && wres != -EINTR && wres != -EAGAIN) return wres;
    if (wres < 0) wres = 0;
    if ((size_t)wres < len) {
        int r = uio_pwrite_all(fd, (const uint8_t *)buf + wres, len - (size_t)wres, off + (uint64_t)wres);
        if (r < 0) return r;
        return do_fsync ? uio_fsync(fd) : 0;
    }
    if (do_fsync && fres < 0) {
        if (fres == -ECANCELED || fres == -EINTR) return uio_fsync(fd);
        return fres;
    }
    return 0;
}

int uio_read_window(int fd, uint8_t **bufs, size_t *lens, int n, size_t chunk, uint64_t off, uint64_t end) {
    int cnt = 0;
    size_t want[MAX_WINDOW];
    if (n > MAX_WINDOW) n = MAX_WINDOW;
    for (int i = 0; i < n; i++) {
        uint64_t o = off + (uint64_t)i * chunk;
        if (o >= end) break;
        want[i] = (end - o) < chunk ? (size_t)(end - o) : chunk;
        lens[i] = 0;
        cnt++;
    }
    if (!ring_ok) {
        for (int i = 0; i < cnt; i++) {
            while (lens[i] < want[i]) {
                ssize_t r = pread(fd, bufs[i] + lens[i], want[i] - lens[i], (off_t)(off + (uint64_t)i * chunk + lens[i]));
                if (r < 0 && errno == EINTR) continue;
                if (r < 0) return -errno;
                if (r == 0) return -ENODATA; /* file shorter than recorded size */
                lens[i] += (size_t)r;
            }
        }
        return cnt;
    }
    for (int i = 0; i < cnt; i++) {
        struct io_uring_sqe *s = get_sqe();
        io_uring_prep_read(s, fd, bufs[i], (unsigned)want[i], off + (uint64_t)i * chunk);
        io_uring_sqe_set_data(s, (void *)(uintptr_t)(i + 1));
    }
    io_uring_submit(&ring);
    int inflight = cnt, err = 0;
    while (inflight) {
        uint64_t d;
        int res;
        if (wait_one(&d, &res) < 0) return -EIO;
        inflight--;
        int i = (int)d - 1;
        if (i < 0 || i >= cnt) continue;
        if (res == -EINTR || res == -EAGAIN) res = 0; /* resubmit below */
        else if (res < 0) { err = res; continue; }
        else if (res == 0) { err = -ENODATA; continue; } /* a mid-file 0 is not EOF: file shrank */
        lens[i] += (size_t)res;
        if (lens[i] < want[i] && !err) { /* short read: resubmit the rest */
            struct io_uring_sqe *s = get_sqe();
            io_uring_prep_read(s, fd, bufs[i] + lens[i], (unsigned)(want[i] - lens[i]),
                               off + (uint64_t)i * chunk + lens[i]);
            io_uring_sqe_set_data(s, (void *)(uintptr_t)(i + 1));
            io_uring_submit(&ring);
            inflight++;
        }
    }
    return err ? err : cnt;
}
