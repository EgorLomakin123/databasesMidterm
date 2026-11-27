/* xfer.c - file transfers, built from the io_uring copy() (uring.c).
 *
 * Receiver (the node running paste) owns the transaction:
 *   XFER_BEGIN (fsync) -> FILE_REQ{from} -> CHUNKs written at their offset into
 *   .<name>.clip-part-<job>, every 8 MiB fsync + XFER_PROGRESS -> FILE_END{size,sha256}
 *   -> verify -> fsync -> XFER_PROGRESS{final sha} -> rename(NOREPLACE) -> fsync dir
 *   -> XFER_COMMIT.
 * Sender: validates size/mtime/inode, reads a window of chunks with io_uring
 * (completions in any order, sent in offset order), streams CHUNKs + FILE_END.
 * A paste of a file copied on this node uses the same reader and writer with the
 * network removed (the stream's sink is the local job). */
#include "xfer.h"

#include <errno.h>
#include <fcntl.h>
#include <libgen.h>
#include <openssl/evp.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "crc32c.h"
#include "ctl.h"
#include "proto.h"
#include "repl.h"
#include "uring.h"
#include "wal.h"

enum { JS_QUEUED, JS_RUNNING, JS_WAITING, JS_DONE, JS_FAILED };
static const char *js_name[] = {"queued", "running", "waiting for peer", "done", "failed"};

typedef struct job {
    uint64_t id;
    char origin;
    uint64_t seq;
    char *dest, *temp;
    uint8_t force, local;
    uint64_t total;
    int64_t start_ns, end_ns;
    int state;
    char *reason;
    uint64_t done;         /* bytes written to temp (in memory) */
    uint64_t durable_off;  /* last XFER_PROGRESS offset */
    uint64_t last_progress;
    uint8_t final_sha[32];
    uint8_t has_final_sha;
    uint64_t resumed_from;
    int fd;
    EVP_MD_CTX *sha;
    int finishing;
    UT_hash_handle hh;
} job_t;

typedef struct stream {
    uint64_t job;
    uint64_t conn_id; /* remote sink */
    job_t *local;     /* local sink */
    int fd;
    uint64_t off, size;
    int64_t mtime_ns;
    uint64_t inode;
    EVP_MD_CTX *sha;
    char origin;
    uint64_t seq;
    int dead; /* freed only by xfer_pump, never from inside a callback */
    struct stream *next;
} stream_t;

static job_t *jobs;
static stream_t *streams;
static uint8_t *rbufs[MAX_WINDOW];
static size_t rbuf_size;
static double tokens;
static int64_t tok_last;
static uint64_t bytes_sent, bytes_recv;

#define OUT_HIGH (8u << 20)

static job_t *job_find(uint64_t id) {
    job_t *j;
    HASH_FIND(hh, jobs, &id, sizeof id, j);
    return j;
}

static EVP_MD_CTX *sha_new(void) {
    EVP_MD_CTX *c = EVP_MD_CTX_new();
    EVP_DigestInit_ex(c, EVP_sha256(), NULL);
    return c;
}

static void ensure_bufs(void) {
    if (rbuf_size == cfg.chunk_size) return;
    for (int i = 0; i < MAX_WINDOW; i++) {
        free(rbufs[i]);
        rbufs[i] = xmalloc(cfg.chunk_size);
    }
    rbuf_size = cfg.chunk_size;
}

static void job_close(job_t *j) {
    if (j->fd >= 0) close(j->fd);
    j->fd = -1;
    if (j->sha) EVP_MD_CTX_free(j->sha);
    j->sha = NULL;
}

static int running_count(void) {
    int n = 0;
    for (job_t *j = jobs; j; j = j->hh.next) n += j->state == JS_RUNNING;
    return n;
}

static void stream_free(stream_t *s) {
    if (s->fd >= 0) close(s->fd);
    if (s->sha) EVP_MD_CTX_free(s->sha);
    free(s);
}

/* Mark streams dead instead of freeing them: this can run from a conn close callback
 * triggered by a failed write in the middle of stream_step(). */
static void streams_drop_if(int (*pred)(stream_t *, const void *), const void *arg) {
    for (stream_t *s = streams; s; s = s->next)
        if (pred(s, arg)) s->dead = 1;
}
static int pred_conn(stream_t *s, const void *a) { return !s->local && s->conn_id == *(const uint64_t *)a; }
static int pred_conn_job(stream_t *s, const void *a) {
    const uint64_t *v = a;
    return !s->local && s->conn_id == v[0] && s->job == v[1];
}

static void start_queued(void);

static void job_fail(job_t *j, const char *reason) {
    if (j->state == JS_DONE || j->state == JS_FAILED) return;
    logmsg("job %llu failed: %s", (unsigned long long)j->id, reason);
    if (!j->local && j->state == JS_RUNNING && repl_out()) {
        buf_t b = {0};
        buf_u64(&b, j->id);
        conn_send_frame(repl_out(), P_FILE_CANCEL, b.p, b.len);
        buf_free(&b);
    }
    /* a local stream is dropped by xfer_pump once it sees the job is no longer running */
    job_close(j);
    unlink(j->temp);
    j->state = JS_FAILED;
    free(j->reason);
    j->reason = xstrdup(reason);
    j->end_ns = now_ns();
    buf_t b = {0};
    buf_u64(&b, j->id);
    buf_str(&b, reason);
    buf_i64(&b, j->end_ns);
    wal_append(WAL_XFER_ABORT, b.p, b.len, NULL, NULL);
    buf_free(&b);
    start_queued();
}

static int rename_noreplace(const char *from, const char *to) {
    if (renameat2(AT_FDCWD, from, AT_FDCWD, to, RENAME_NOREPLACE) == 0) return 0;
    if (errno != EINVAL && errno != ENOSYS) return -1;
    /* filesystem without RENAME_NOREPLACE: link() also refuses to replace */
    if (link(from, to) == 0) return unlink(from), 0;
    if (errno == EEXIST) return -1;
    if (access(to, F_OK) == 0) return errno = EEXIST, -1;
    return rename(from, to);
}

static void log_commit(job_t *j) {
    j->state = JS_DONE;
    j->done = j->total;
    j->end_ns = now_ns();
    buf_t b = {0};
    buf_u64(&b, j->id);
    buf_i64(&b, j->end_ns);
    wal_append(WAL_XFER_COMMIT, b.p, b.len, NULL, NULL);
    buf_free(&b);
    char hex[65];
    sha_hex(j->final_sha, hex);
    double secs = (j->end_ns - j->start_ns) / 1e9;
    logmsg("job %llu committed: %s (%llu bytes, sha256 %s, %.2f s)", (unsigned long long)j->id, j->dest,
           (unsigned long long)j->total, hex, secs);
    start_queued();
}

/* temp is complete, verified, fsynced and its final hash is logged */
static void job_rename_commit(job_t *j) {
    int r = j->force ? rename(j->temp, j->dest) : rename_noreplace(j->temp, j->dest);
    if (r < 0) {
        job_fail(j, errno == EEXIST ? "destination exists" : strerror(errno));
        return;
    }
    fsync_dir_of(j->dest);
    job_close(j);
    log_commit(j);
}

static void after_final_progress(void *arg) {
    job_t *j = job_find((uint64_t)(uintptr_t)arg);
    if (j && j->state == JS_RUNNING) job_rename_commit(j);
}

static void recv_chunk(job_t *j, uint64_t off, const uint8_t *data, uint32_t len, uint32_t crc, int check) {
    if (j->state != JS_RUNNING || j->finishing) return;
    if (check && crc32c(data, len) != crc) { job_fail(j, "chunk checksum mismatch"); return; }
    if (off != j->done) { job_fail(j, "out-of-order chunk"); return; }
    if (off + len > j->total) { job_fail(j, "source changed"); return; }
    int r = uio_pwrite_all(j->fd, data, len, off);
    if (r < 0) { job_fail(j, strerror(-r)); return; }
    EVP_DigestUpdate(j->sha, data, len);
    j->done += len;
    bytes_recv += len;
    if (j->done - j->last_progress >= cfg.progress_every && j->done < j->total) {
        if ((r = uio_fsync(j->fd)) < 0) { job_fail(j, strerror(-r)); return; }
        j->last_progress = j->done;
        buf_t b = {0};
        buf_u64(&b, j->id);
        buf_u64(&b, j->done);
        buf_u8(&b, 0);
        wal_append(WAL_XFER_PROGRESS, b.p, b.len, NULL, NULL);
        buf_free(&b);
    }
}

static void recv_end(job_t *j, uint64_t size, const uint8_t sha[32]) {
    if (j->state != JS_RUNNING || j->finishing) return;
    if (size != j->done || size != j->total) {
        logmsg("job %llu: size mismatch (sender %llu, received %llu, recorded %llu)", (unsigned long long)j->id,
               (unsigned long long)size, (unsigned long long)j->done, (unsigned long long)j->total);
        job_fail(j, "source changed");
        return;
    }
    uint8_t mine[32];
    unsigned int ml = 0;
    EVP_DigestFinal_ex(j->sha, mine, &ml);
    if (memcmp(mine, sha, 32)) {
        logmsg("job %llu: SHA-256 mismatch between sender and received bytes", (unsigned long long)j->id);
        job_fail(j, "source changed");
        return;
    }
    int r = uio_fsync(j->fd);
    if (r < 0) { job_fail(j, strerror(-r)); return; }
    j->finishing = 1;
    memcpy(j->final_sha, mine, 32);
    buf_t b = {0};
    buf_u64(&b, j->id);
    buf_u64(&b, j->done);
    buf_u8(&b, 1);
    buf_put(&b, mine, 32);
    wal_append(WAL_XFER_PROGRESS, b.p, b.len, after_final_progress, (void *)(uintptr_t)j->id);
    buf_free(&b);
}

static int hash_file_prefix(int fd, EVP_MD_CTX *sha, uint64_t len) {
    ensure_bufs();
    size_t lens[MAX_WINDOW];
    uint64_t off = 0;
    while (off < len) {
        int n = uio_read_window(fd, rbufs, lens, cfg.window, cfg.chunk_size, off, len);
        if (n <= 0) return n < 0 ? n : -EIO;
        for (int i = 0; i < n; i++) {
            EVP_DigestUpdate(sha, rbufs[i], lens[i]);
            off += lens[i];
        }
    }
    return 0;
}

static int file_sha(const char *path, uint64_t size, uint8_t out[32]) {
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) return -1;
    struct stat sb;
    if (fstat(fd, &sb) < 0 || (uint64_t)sb.st_size != size) { close(fd); return -1; }
    EVP_MD_CTX *c = sha_new();
    int r = hash_file_prefix(fd, c, size);
    unsigned int l;
    EVP_DigestFinal_ex(c, out, &l);
    EVP_MD_CTX_free(c);
    close(fd);
    return r;
}

/* open the temp file for a new or recovered job; may also finish a commit interrupted by a crash */
static int job_open(job_t *j) {
    if (j->has_final_sha) {
        if (access(j->temp, F_OK) == 0) {
            logmsg("job %llu: crashed before rename; completing commit", (unsigned long long)j->id);
            j->done = j->total;
            j->state = JS_RUNNING;
            job_rename_commit(j);
            return -1;
        }
        uint8_t got[32];
        if (file_sha(j->dest, j->total, got) == 0 && !memcmp(got, j->final_sha, 32)) {
            logmsg("job %llu: crashed after rename; destination verified, logging commit", (unsigned long long)j->id);
            log_commit(j);
        } else {
            job_fail(j, "lost during commit");
        }
        return -1;
    }
    int fd = open(j->temp, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) { job_fail(j, strerror(errno)); return -1; }
    struct stat sb;
    fstat(fd, &sb);
    uint64_t off = j->durable_off;
    if ((uint64_t)sb.st_size < off) off = 0; /* shorter than the logged progress: start over */
    if (ftruncate(fd, (off_t)off) < 0) { close(fd); job_fail(j, strerror(errno)); return -1; }
    j->sha = sha_new();
    if (off && hash_file_prefix(fd, j->sha, off) < 0) { close(fd); job_fail(j, "cannot re-read temp file"); return -1; }
    j->fd = fd;
    j->done = j->last_progress = off;
    if (off) {
        j->resumed_from = off;
        logmsg("job %llu: resuming from durable offset %llu of %llu", (unsigned long long)j->id,
               (unsigned long long)off, (unsigned long long)j->total);
    }
    return 0;
}

static int source_matches(int fd, const item_t *it) {
    struct stat sb;
    if (fstat(fd, &sb) < 0 || !S_ISREG(sb.st_mode)) return 0;
    int64_t m = (int64_t)sb.st_mtim.tv_sec * 1000000000LL + sb.st_mtim.tv_nsec;
    return (uint64_t)sb.st_size == it->size && m == it->mtime_ns && (uint64_t)sb.st_ino == it->inode;
}

/* open + validate the source and hash [0, from) so FILE_END carries the full-file hash */
static stream_t *stream_open(const item_t *it, uint64_t from, const char **err) {
    int fd = open(it->path, O_RDONLY | O_CLOEXEC);
    if (fd < 0 || !source_matches(fd, it)) {
        if (fd >= 0) close(fd);
        *err = "source changed";
        return NULL;
    }
    if (from > it->size) { close(fd); *err = "bad offset"; return NULL; }
    stream_t *s = xcalloc(1, sizeof *s);
    s->fd = fd;
    s->size = it->size;
    s->mtime_ns = it->mtime_ns;
    s->inode = it->inode;
    s->origin = it->origin;
    s->seq = it->seq;
    s->sha = sha_new();
    if (from && hash_file_prefix(fd, s->sha, from) < 0) { stream_free(s); *err = "source changed"; return NULL; }
    s->off = from;
    return s;
}

static void job_start(job_t *j) {
    if (j->state == JS_DONE || j->state == JS_FAILED || j->state == JS_RUNNING) return;
    item_t *it = store_find(j->origin, j->seq);
    if (!it || it->removed || it->placeholder) { job_fail(j, "item removed"); return; }
    if (running_count() >= cfg.max_active) { j->state = JS_QUEUED; return; }
    if (j->fd < 0 && job_open(j) < 0) return;
    if (j->local) {
        const char *err = NULL;
        stream_t *s = stream_open(it, j->done, &err);
        if (!s) { j->state = JS_RUNNING; job_fail(j, err); return; }
        s->job = j->id;
        s->local = j;
        s->next = streams;
        streams = s;
        j->state = JS_RUNNING;
        return;
    }
    conn_t *c = repl_out();
    if (!c) { j->state = JS_WAITING; return; }
    buf_t b = {0};
    buf_u64(&b, j->id);
    buf_u8(&b, (uint8_t)j->origin);
    buf_u64(&b, j->seq);
    buf_u64(&b, j->done);
    conn_send_frame(c, P_FILE_REQ, b.p, b.len);
    buf_free(&b);
    j->state = JS_RUNNING;
}

static void start_queued(void) {
    for (job_t *j = jobs; j; j = j->hh.next)
        if (j->state == JS_QUEUED && running_count() < cfg.max_active) job_start(j);
}

typedef struct {
    uint64_t ctl;
    uint64_t job;
} begin_ctx_t;

static void after_begin(void *arg) {
    begin_ctx_t *c = arg;
    job_t *j = job_find(c->job);
    if (j) {
        buf_t b = {0};
        char id[32];
        format_id(id, sizeof id, j->origin, j->seq);
        buf_u8(&b, 1);
        buf_u64(&b, j->id);
        buf_str(&b, id);
        buf_str(&b, j->dest);
        ctl_reply(c->ctl, CTL_OK, b.p, b.len);
        buf_free(&b);
        job_start(j);
    }
    free(c);
}

int xfer_paste(item_t *it, const char *dest_in, int force, uint64_t ctl_conn, char *err, size_t errlen) {
    char dest[PATH_MAX], tmp[PATH_MAX], base[PATH_MAX];
    snprintf(tmp, sizeof tmp, "%s", it->path);
    snprintf(base, sizeof base, "%s", basename(tmp));
    struct stat sb;
    size_t dl = strlen(dest_in);
    if (stat(dest_in, &sb) == 0 && S_ISDIR(sb.st_mode)) {
        snprintf(dest, sizeof dest, "%s%s%s", dest_in, dl && dest_in[dl - 1] == '/' ? "" : "/", base);
    } else if (dl && dest_in[dl - 1] == '/') {
        snprintf(err, errlen, "no such directory: %s", dest_in);
        return -1;
    } else {
        snprintf(dest, sizeof dest, "%s", dest_in);
    }
    snprintf(tmp, sizeof tmp, "%s", dest);
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s", dirname(tmp));
    if (stat(dir, &sb) < 0 || !S_ISDIR(sb.st_mode)) {
        snprintf(err, errlen, "destination directory does not exist: %s", dir);
        return -1;
    }
    if (lstat(dest, &sb) == 0) {
        if (S_ISDIR(sb.st_mode)) { snprintf(err, errlen, "destination is a directory: %s", dest); return -1; }
        if (!force) { snprintf(err, errlen, "destination exists: %s (use --force)", dest); return -1; }
    }
    int local = it->origin == cfg.node;
    if (local) {
        int fd = open(it->path, O_RDONLY | O_CLOEXEC);
        int ok = fd >= 0 && source_matches(fd, it);
        if (fd >= 0) close(fd);
        if (!ok) { snprintf(err, errlen, "source changed"); return -1; }
    }
    uint64_t id = st.next_job++;
    snprintf(tmp, sizeof tmp, "%s", dest);
    char tbase[PATH_MAX];
    snprintf(tbase, sizeof tbase, "%s", basename(tmp));
    char temp[PATH_MAX + 64];
    snprintf(temp, sizeof temp, "%s/.%s.clip-part-%llu", dir, tbase, (unsigned long long)id);

    buf_t b = {0};
    buf_u64(&b, id);
    buf_u8(&b, (uint8_t)it->origin);
    buf_u64(&b, it->seq);
    buf_str(&b, dest);
    buf_str(&b, temp);
    buf_u8(&b, (uint8_t)!!force);
    buf_u64(&b, it->size);
    buf_u8(&b, (uint8_t)local);
    buf_i64(&b, now_ns());
    begin_ctx_t *ctx = xmalloc(sizeof *ctx);
    ctx->ctl = ctl_conn;
    ctx->job = id;
    wal_append(WAL_XFER_BEGIN, b.p, b.len, after_begin, ctx);
    buf_free(&b);
    return 0;
}

static job_t *decode_begin(rd_t *r) {
    job_t *j = xcalloc(1, sizeof *j);
    j->id = rd_u64(r);
    j->origin = (char)rd_u8(r);
    j->seq = rd_u64(r);
    j->dest = rd_strdup(r);
    j->temp = rd_strdup(r);
    j->force = rd_u8(r);
    j->total = rd_u64(r);
    j->local = rd_u8(r);
    j->start_ns = rd_i64(r);
    j->fd = -1;
    j->state = JS_QUEUED;
    return j;
}

static void encode_begin(buf_t *b, const job_t *j) {
    buf_u64(b, j->id);
    buf_u8(b, (uint8_t)j->origin);
    buf_u64(b, j->seq);
    buf_str(b, j->dest);
    buf_str(b, j->temp);
    buf_u8(b, j->force);
    buf_u64(b, j->total);
    buf_u8(b, j->local);
    buf_i64(b, j->start_ns);
}

void xfer_apply(uint8_t type, rd_t *r, int live) {
    (void)live;
    if (type == WAL_XFER_BEGIN) {
        job_t *j = decode_begin(r);
        if (r->err || job_find(j->id)) { free(j->dest); free(j->temp); free(j); return; }
        if (j->id >= st.next_job) st.next_job = j->id + 1;
        HASH_ADD(hh, jobs, id, sizeof j->id, j);
        return;
    }
    job_t *j = job_find(rd_u64(r));
    if (!j) return;
    switch (type) {
    case WAL_XFER_PROGRESS:
        j->durable_off = rd_u64(r);
        if (rd_u8(r)) {
            const uint8_t *s = rd_raw(r, 32);
            if (s) { memcpy(j->final_sha, s, 32); j->has_final_sha = 1; }
        }
        if (!live) j->done = j->durable_off;
        break;
    case WAL_XFER_COMMIT:
        j->state = JS_DONE;
        j->done = j->total;
        j->end_ns = rd_i64(r);
        job_close(j);
        break;
    case WAL_XFER_ABORT: {
        char *reason = rd_strdup(r);
        j->end_ns = rd_i64(r);
        j->state = JS_FAILED;
        free(j->reason);
        j->reason = reason;
        job_close(j);
        break;
    }
    }
}

void xfer_resume_all(void) {
    /* recovered jobs open (and truncate/re-hash) their temp file, then wait for the peer */
    for (job_t *j = jobs; j; j = j->hh.next)
        if (j->state != JS_DONE && j->state != JS_FAILED) j->state = JS_QUEUED;
    start_queued();
}

void xfer_peer_ready(void) {
    for (job_t *j = jobs; j; j = j->hh.next)
        if (!j->local && j->state == JS_WAITING) j->state = JS_QUEUED;
    start_queued();
}

void xfer_peer_down(void) {
    for (job_t *j = jobs; j; j = j->hh.next)
        if (!j->local && (j->state == JS_RUNNING && !j->finishing)) j->state = JS_WAITING;
    start_queued();
}

void xfer_on_out_frame(uint8_t type, rd_t *r) {
    job_t *j = job_find(rd_u64(r));
    if (!j || j->local) return;
    if (type == P_CHUNK) {
        uint64_t off = rd_u64(r);
        uint32_t crc = rd_u32(r);
        uint32_t n;
        const uint8_t *d = rd_bytes(r, &n);
        if (!r->err) recv_chunk(j, off, d, n, crc, 1);
    } else if (type == P_FILE_END) {
        uint64_t size = rd_u64(r);
        const uint8_t *sha = rd_raw(r, 32);
        if (sha) recv_end(j, size, sha);
    } else if (type == P_FILE_ERR) {
        char *reason = rd_strdup(r);
        if (j->state == JS_RUNNING) {
            j->state = JS_WAITING; /* don't send a CANCEL back for a stream the sender already ended */
            job_fail(j, reason);
        }
        free(reason);
    }
}

static void send_file_err(conn_t *c, uint64_t job, const char *reason) {
    buf_t b = {0};
    buf_u64(&b, job);
    buf_str(&b, reason);
    conn_send_frame(c, P_FILE_ERR, b.p, b.len);
    buf_free(&b);
}

void xfer_on_in_frame(conn_t *c, uint8_t type, rd_t *r) {
    uint64_t job = rd_u64(r);
    uint64_t key[2] = {c->id, job};
    streams_drop_if(pred_conn_job, key); /* a re-request replaces the old stream */
    if (type == P_FILE_CANCEL) return;
    char origin = (char)rd_u8(r);
    uint64_t seq = rd_u64(r);
    uint64_t from = rd_u64(r);
    item_t *it = store_find(origin, seq);
    if (!it || it->removed || it->placeholder) { send_file_err(c, job, "item removed"); return; }
    if (it->type != IT_FILE || it->origin != cfg.node) { send_file_err(c, job, "not a local file item"); return; }
    const char *err = NULL;
    stream_t *s = stream_open(it, from, &err);
    if (!s) {
        logmsg("FILE_REQ job %llu for %c%llu refused: %s", (unsigned long long)job, origin, (unsigned long long)seq, err);
        send_file_err(c, job, err);
        return;
    }
    s->job = job;
    s->conn_id = c->id;
    s->next = streams;
    streams = s;
    logmsg("streaming %s to peer for job %llu from offset %llu", it->path, (unsigned long long)job,
           (unsigned long long)from);
}

void xfer_conn_closed(uint64_t conn_id) { streams_drop_if(pred_conn, &conn_id); }

void xfer_item_removed(const item_t *it) {
    for (job_t *j = jobs; j; j = j->hh.next)
        if (j->origin == it->origin && j->seq == it->seq) job_fail(j, "item removed");
    for (stream_t *s = streams; s; s = s->next) {
        if (s->dead || s->origin != it->origin || s->seq != it->seq) continue;
        conn_t *c = s->local ? NULL : conn_by_id(s->conn_id);
        if (c) send_file_err(c, s->job, "item removed");
        s->dead = 1;
    }
}

/* returns 1 if the stream is finished (and should be dropped) */
static int stream_step(stream_t *s, conn_t *c, int *throttled) {
    size_t lens[MAX_WINDOW];
    ensure_bufs();
    if (s->off < s->size) {
        if (cfg.throttle_bps) {
            int64_t now = mono_ns();
            tokens += (now - tok_last) / 1e9 * (double)cfg.throttle_bps;
            tok_last = now;
            double cap = (double)cfg.chunk_size * cfg.window;
            if (cap < cfg.throttle_bps / 20.0) cap = cfg.throttle_bps / 20.0;
            if (tokens > cap) tokens = cap;
            if (tokens < (double)cfg.chunk_size) { *throttled = 1; return 0; }
        }
        int n = uio_read_window(s->fd, rbufs, lens, cfg.window, cfg.chunk_size, s->off, s->size);
        if (n <= 0) {
            const char *why = n == -ENODATA ? "source changed" : "source read error";
            if (s->local) job_fail(s->local, why);
            else send_file_err(c, s->job, why);
            return 1;
        }
        for (int i = 0; i < n; i++) {
            EVP_DigestUpdate(s->sha, rbufs[i], lens[i]);
            if (s->local) {
                recv_chunk(s->local, s->off, rbufs[i], (uint32_t)lens[i], 0, 0);
                if (s->local->state != JS_RUNNING) return 1;
            } else {
                uint8_t h[24];
                put_le64(h, s->job);
                put_le64(h + 8, s->off);
                put_le32(h + 16, crc32c(rbufs[i], lens[i]));
                put_le32(h + 20, (uint32_t)lens[i]);
                conn_send_frame2(c, P_CHUNK, h, sizeof h, rbufs[i], lens[i]);
                bytes_sent += lens[i];
                if (c->closed || s->dead) return 1; /* peer went away during the write */
            }
            s->off += lens[i];
            if (cfg.throttle_bps) tokens -= (double)lens[i];
        }
    }
    if (s->dead) return 1;
    if (s->off < s->size) return 0;
    /* end of file: re-check the source so a change during the stream is caught */
    item_t probe = {.size = s->size, .mtime_ns = s->mtime_ns, .inode = s->inode};
    if (!source_matches(s->fd, &probe)) {
        if (s->local) job_fail(s->local, "source changed");
        else send_file_err(c, s->job, "source changed");
        return 1;
    }
    uint8_t sha[32];
    unsigned int l;
    EVP_DigestFinal_ex(s->sha, sha, &l);
    if (s->local) {
        recv_end(s->local, s->size, sha);
    } else {
        buf_t b = {0};
        buf_u64(&b, s->job);
        buf_u64(&b, s->size);
        buf_put(&b, sha, 32);
        conn_send_frame(c, P_FILE_END, b.p, b.len);
        buf_free(&b);
    }
    return 1;
}

static void stream_unlink(stream_t *s) {
    for (stream_t **pp = &streams; *pp; pp = &(*pp)->next)
        if (*pp == s) { *pp = s->next; return; }
}

int xfer_pump(void) {
    int more = 0, throttled = 0;
    if (!tok_last) tok_last = mono_ns();
    for (stream_t **pp = &streams; *pp;) { /* reap streams killed by callbacks */
        stream_t *s = *pp;
        if (s->dead) { *pp = s->next; stream_free(s); }
        else pp = &s->next;
    }
    /* work on a copy of the list: a step can push new streams (a queued job starting) */
    stream_t *v[64];
    int n = 0;
    for (stream_t *s = streams; s && n < 64; s = s->next) v[n++] = s;
    for (int i = 0; i < n; i++) {
        stream_t *s = v[i];
        conn_t *c = NULL;
        int drop;
        if (s->dead) {
            drop = 1;
        } else if (s->local) {
            drop = s->local->state != JS_RUNNING;
        } else {
            c = conn_by_id(s->conn_id);
            drop = !c;
            if (c && conn_out_pending(c) > OUT_HIGH) continue; /* wait for EPOLLOUT */
        }
        if (!drop) {
            int th = 0;
            drop = stream_step(s, c, &th);
            if (th) throttled = 1;
            else if (!drop) more = 1;
        }
        if (drop) {
            stream_unlink(s);
            stream_free(s);
        }
    }
    if (n == 64) more = 1;
    return more ? 1 : throttled ? 2 : 0;
}

void xfer_list(buf_t *out) {
    uint32_t n = HASH_COUNT(jobs);
    buf_u32(out, n);
    for (job_t *j = jobs; j; j = j->hh.next) {
        char id[32], st_s[300], hex[65] = "";
        format_id(id, sizeof id, j->origin, j->seq);
        if (j->state == JS_FAILED) snprintf(st_s, sizeof st_s, "failed: %s", j->reason ? j->reason : "?");
        else snprintf(st_s, sizeof st_s, "%s", js_name[j->state]);
        if (j->has_final_sha) sha_hex(j->final_sha, hex);
        buf_u64(out, j->id);
        buf_str(out, id);
        buf_str(out, j->dest);
        buf_u64(out, j->done);
        buf_u64(out, j->total);
        buf_str(out, st_s);
        buf_i64(out, j->start_ns);
        buf_i64(out, j->end_ns);
        buf_str(out, hex);
        buf_u64(out, j->resumed_from);
    }
}

void xfer_snapshot_encode(buf_t *b) {
    uint32_t n = 0;
    for (job_t *j = jobs; j; j = j->hh.next) n += j->state != JS_DONE && j->state != JS_FAILED;
    buf_u32(b, n);
    for (job_t *j = jobs; j; j = j->hh.next) {
        if (j->state == JS_DONE || j->state == JS_FAILED) continue;
        encode_begin(b, j);
        buf_u64(b, j->durable_off);
        buf_u8(b, j->has_final_sha);
        buf_put(b, j->final_sha, 32);
    }
}

int xfer_snapshot_load(rd_t *r) {
    uint32_t n = rd_u32(r);
    for (uint32_t i = 0; i < n && !r->err; i++) {
        job_t *j = decode_begin(r);
        j->durable_off = j->done = rd_u64(r);
        j->has_final_sha = rd_u8(r);
        const uint8_t *s = rd_raw(r, 32);
        if (s) memcpy(j->final_sha, s, 32);
        if (r->err) { free(j); return -1; }
        HASH_ADD(hh, jobs, id, sizeof j->id, j);
    }
    return r->err ? -1 : (int)n;
}

void xfer_status(buf_t *b) {
    char s[256];
    int nstreams = 0;
    for (stream_t *x = streams; x; x = x->next) nstreams++;
    snprintf(s, sizeof s, "\"jobs\":%u,\"active_streams\":%d,\"bytes_sent\":%llu,\"bytes_recv\":%llu",
             HASH_COUNT(jobs), nstreams, (unsigned long long)bytes_sent, (unsigned long long)bytes_recv);
    buf_put(b, s, strlen(s));
}
