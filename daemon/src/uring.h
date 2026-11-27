/* uring.h - disk I/O through one io_uring per daemon (the adapted io_uring copy()).
 * Every call submits a bounded batch and reaps it before returning, so the
 * single-threaded loop never has disk I/O and state changes interleaving.
 * If io_uring is unavailable (e.g. blocked by a seccomp profile) the same API
 * falls back to pread/pwrite/fdatasync. */
#pragma once
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

int uio_init(unsigned entries);
int uio_enabled(void);
int uio_pwrite_all(int fd, const void *buf, size_t len, uint64_t off);
int uio_fsync(int fd);
int uio_write_fsync(int fd, const void *buf, size_t len, uint64_t off, int do_fsync);
/* Read up to n chunks of `chunk` bytes from [off, end). Chunks are issued together
 * and may complete in any order; each is completed (short reads resubmitted)
 * before returning, so the caller sees them in offset order.
 * Returns the number of chunks read (lens[] filled) or -errno. */
int uio_read_window(int fd, uint8_t **bufs, size_t *lens, int n, size_t chunk, uint64_t off, uint64_t end);
