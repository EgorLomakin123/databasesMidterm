#include "ctl.h"

#include <errno.h>
#include <libgen.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include "conn.h"
#include "loop.h"
#include "proto.h"
#include "repl.h"
#include "snapshot.h"
#include "store.h"
#include "uring.h"
#include "wal.h"
#include "xfer.h"

static handler_t listen_h;
static int listen_fd = -1;

void ctl_reply(uint64_t conn_id, uint8_t type, const void *p, size_t n) {
    conn_t *c = conn_by_id(conn_id);
    if (c) conn_send_frame(c, type, p, n);
}

void ctl_reply_err(uint64_t conn_id, const char *msg) { ctl_reply(conn_id, CTL_ERR, msg, strlen(msg)); }

static void reply_str(uint64_t conn_id, const char *s) {
    buf_t b = {0};
    buf_str(&b, s);
    ctl_reply(conn_id, CTL_OK, b.p, b.len);
    buf_free(&b);
}

typedef struct {
    uint64_t conn;
    char origin;
    uint64_t seq;
    int rm;
} op_ctx_t;

/* runs after the ITEM_PUT / ITEM_RM is durable and applied */
static void after_local_op(void *arg) {
    op_ctx_t *x = arg;
    item_t *it = store_find(x->origin, x->seq);
    char id[32];
    format_id(id, sizeof id, x->origin, x->seq);
    reply_str(x->conn, id);
    if (it) {
        if (x->rm) repl_ship_rm(it);
        else repl_ship_put(it);
    }
    free(x);
}

static void put_item(conn_t *c, item_t *it) {
    it->origin = cfg.node;
    it->seq = st.next_item_seq++;
    it->put_opseq = st.next_op_seq++;
    it->created_ns = now_ns();
    buf_t b = {0};
    item_encode(&b, it);
    op_ctx_t *x = xmalloc(sizeof *x);
    *x = (op_ctx_t){c->id, it->origin, it->seq, 0};
    wal_append(WAL_ITEM_PUT, b.p, b.len, after_local_op, x);
    buf_free(&b);
}

static int valid_name(conn_t *c, const char *name) {
    if (strlen(name) > MAX_NAME) {
        ctl_reply_err(c->id, "name longer than 64 bytes");
        return 0;
    }
    return 1;
}

static uint64_t parse_size(const char *s) {
    char *end;
    double v = strtod(s, &end);
    while (*end == ' ') end++;
    uint64_t m = 1;
    if (*end == 'k' || *end == 'K') m = 1ull << 10;
    else if (*end == 'm' || *end == 'M') m = 1ull << 20;
    else if (*end == 'g' || *end == 'G') m = 1ull << 30;
    return (uint64_t)(v * (double)m);
}

static void do_debug(conn_t *c, const char *cmd, const char *arg) {
    char out[2048];
    if (!strcmp(cmd, "link")) {
        repl_set_link(strcmp(arg, "down") != 0);
        snprintf(out, sizeof out, "link %s", cfg.link_enabled ? "up" : "down");
    } else if (!strcmp(cmd, "throttle")) {
        cfg.throttle_bps = parse_size(arg);
        snprintf(out, sizeof out, "throttle %llu B/s", (unsigned long long)cfg.throttle_bps);
    } else if (!strcmp(cmd, "window")) {
        int w = atoi(arg);
        if (w < 1 || w > MAX_WINDOW) { ctl_reply_err(c->id, "window must be 1..16"); return; }
        cfg.window = w;
        snprintf(out, sizeof out, "window %d", w);
    } else if (!strcmp(cmd, "fsync")) {
        if (!strcmp(arg, "none")) cfg.fsync_mode = FSYNC_NONE;
        else if (!strcmp(arg, "group")) cfg.fsync_mode = FSYNC_GROUP;
        else if (!strcmp(arg, "per-record")) cfg.fsync_mode = FSYNC_PER_RECORD;
        else { ctl_reply_err(c->id, "fsync mode: none|group|per-record"); return; }
        snprintf(out, sizeof out, "fsync %s", arg);
    } else if (!strcmp(cmd, "wal-limit")) {
        cfg.wal_limit = parse_size(arg);
        snprintf(out, sizeof out, "wal-limit %llu", (unsigned long long)cfg.wal_limit);
    } else if (!strcmp(cmd, "snapshot")) {
        wal_flush();
        int r = snapshot_take();
        snprintf(out, sizeof out, r == 0 ? "snapshot written" : "snapshot failed");
    } else if (!strcmp(cmd, "stats")) {
        buf_t b = {0};
        char s[1024];
        static const char *fs[] = {"none", "group", "per-record"};
        snprintf(s, sizeof s,
                 "{\"node\":\"%c\",\"io_uring\":%s,\"items_live\":%zu,\"items_total\":%zu,\"wal_bytes\":%llu,"
                 "\"wal_fsyncs\":%llu,\"fsync\":\"%s\",\"window\":%d,\"chunk\":%zu,\"next_item_seq\":%llu,"
                 "\"next_op_seq\":%llu,\"recovery\":{\"ms\":%.3f,\"snapshot_loaded\":%s,\"snapshot_items\":%llu,"
                 "\"records_replayed\":%llu,\"records_skipped\":%llu,\"wal_bytes\":%llu,\"truncated_bytes\":%llu},",
                 cfg.node, uio_enabled() ? "true" : "false", store_count(1), store_count(0),
                 (unsigned long long)wal_size(), (unsigned long long)wal_fsyncs(), fs[cfg.fsync_mode], cfg.window,
                 cfg.chunk_size, (unsigned long long)st.next_item_seq, (unsigned long long)st.next_op_seq, rstats.ms,
                 rstats.snapshot_loaded ? "true" : "false", (unsigned long long)rstats.snapshot_items,
                 (unsigned long long)rstats.records, (unsigned long long)rstats.skipped,
                 (unsigned long long)rstats.wal_bytes, (unsigned long long)rstats.truncated_bytes);
        buf_put(&b, s, strlen(s));
        repl_status(&b);
        buf_u8(&b, ',');
        xfer_status(&b);
        buf_u8(&b, '}');
        buf_u8(&b, 0);
        reply_str(c->id, (char *)b.p);
        buf_free(&b);
        return;
    } else {
        ctl_reply_err(c->id, "unknown debug command (link, throttle, window, fsync, wal-limit, snapshot, stats)");
        return;
    }
    reply_str(c->id, out);
}

static void ctl_frame(conn_t *c, uint8_t type, const uint8_t *p, uint32_t n) {
    rd_t r = rd_make(p, n);
    char err[700];
    switch (type) {
    case CTL_COPY_STRING: {
        char *name = rd_strdup(&r);
        uint32_t len;
        const uint8_t *data = rd_bytes(&r, &len);
        if (r.err) { ctl_reply_err(c->id, "malformed request"); free(name); return; }
        if (len > cfg.max_string) {
            snprintf(err, sizeof err, "string is %u bytes, larger than --max-string (%zu)", len, cfg.max_string);
            ctl_reply_err(c->id, err);
            free(name);
            return;
        }
        if (!valid_name(c, name)) { free(name); return; }
        item_t it = {0};
        it.name = name;
        it.type = IT_STRING;
        it.data = (uint8_t *)data;
        it.data_len = len;
        put_item(c, &it);
        free(name);
        break;
    }
    case CTL_COPY_FILE: {
        char *name = rd_strdup(&r);
        char *path = rd_strdup(&r);
        struct stat sb;
        if (r.err || path[0] != '/') {
            ctl_reply_err(c->id, "path must be absolute");
        } else if (stat(path, &sb) < 0) {
            snprintf(err, sizeof err, "%s: %s", path, strerror(errno));
            ctl_reply_err(c->id, err);
        } else if (!S_ISREG(sb.st_mode)) {
            snprintf(err, sizeof err, "%s: not a regular file (directories are not supported)", path);
            ctl_reply_err(c->id, err);
        } else if (valid_name(c, name)) {
            item_t it = {0};
            it.name = name;
            it.type = IT_FILE;
            it.path = path;
            it.size = (uint64_t)sb.st_size;
            it.mtime_ns = (int64_t)sb.st_mtim.tv_sec * 1000000000LL + sb.st_mtim.tv_nsec;
            it.inode = (uint64_t)sb.st_ino;
            put_item(c, &it);
        }
        free(name);
        free(path);
        break;
    }
    case CTL_LIST: {
        buf_t b = {0};
        store_list(&b);
        ctl_reply(c->id, CTL_OK, b.p, b.len);
        buf_free(&b);
        break;
    }
    case CTL_PASTE: {
        char *ref = rd_strdup(&r);
        char *dest = rd_strdup(&r);
        int force = rd_u8(&r);
        item_t *it = store_resolve(ref, err, sizeof err);
        if (!it) {
            ctl_reply_err(c->id, err);
        } else if (it->type == IT_STRING) {
            buf_t b = {0};
            buf_u8(&b, 0);
            buf_bytes(&b, it->data, it->data_len);
            ctl_reply(c->id, CTL_OK, b.p, b.len);
            buf_free(&b);
        } else if (!dest[0] || dest[0] != '/') {
            ctl_reply_err(c->id, "destination must be an absolute path");
        } else if (xfer_paste(it, dest, force, c->id, err, sizeof err) < 0) {
            ctl_reply_err(c->id, err);
        }
        free(ref);
        free(dest);
        break;
    }
    case CTL_RM: {
        char *ref = rd_strdup(&r);
        item_t *it = store_resolve(ref, err, sizeof err);
        free(ref);
        if (!it) { ctl_reply_err(c->id, err); return; }
        buf_t b = {0};
        rm_encode(&b, cfg.node, st.next_op_seq++, it->origin, it->seq);
        op_ctx_t *x = xmalloc(sizeof *x);
        *x = (op_ctx_t){c->id, it->origin, it->seq, 1};
        wal_append(WAL_ITEM_RM, b.p, b.len, after_local_op, x);
        buf_free(&b);
        break;
    }
    case CTL_JOBS: {
        buf_t b = {0};
        xfer_list(&b);
        ctl_reply(c->id, CTL_OK, b.p, b.len);
        buf_free(&b);
        break;
    }
    case CTL_DEBUG: {
        char *cmd = rd_strdup(&r);
        char *arg = rd_strdup(&r);
        do_debug(c, cmd, arg);
        free(cmd);
        free(arg);
        break;
    }
    default:
        ctl_reply_err(c->id, "unknown request");
    }
}

static void on_accept(handler_t *h, uint32_t ev) {
    (void)h;
    (void)ev;
    for (;;) {
        int fd = accept4(listen_fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) return;
        conn_new(fd, CONN_CTL, ctl_frame, NULL);
    }
}

int ctl_init(void) {
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof tmp, "%s", cfg.ctl_path);
    mkdir(dirname(tmp), 0755);
    listen_fd = conn_listen(cfg.ctl_path);
    if (listen_fd < 0) {
        logmsg("cannot listen on %s: %s", cfg.ctl_path, strerror(errno));
        return -1;
    }
    listen_h.cb = on_accept;
    loop_add(listen_fd, EPOLLIN, &listen_h);
    return 0;
}
