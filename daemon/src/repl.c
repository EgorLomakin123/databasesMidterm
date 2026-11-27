/* repl.c - HELLO, catch-up, OP/ACK.
 *
 * Each node is the only writer of its own ops (ITEM_PUT for its items, ITEM_RM for
 * tombstones it wrote), numbered by a per-origin op sequence. The origin streams
 * ops with opseq > the peer's have_up_to; the receiver logs each one verbatim to
 * its own WAL, fsyncs, applies, and ACKs. Applying is idempotent, and the state
 * is a 2P-set, so both nodes converge. */
#include "repl.h"

#include <errno.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "loop.h"
#include "proto.h"
#include "wal.h"
#include "xfer.h"

static handler_t listen_h;
static int listen_fd = -1;
static conn_t *in_c;          /* accepted: peer -> me */
static conn_t *out_c;         /* dialled: me -> peer */
static int out_ready;         /* HELLO received on out_c */
static uint64_t out_sent_upto;/* highest own opseq sent on out_c */
static int64_t next_dial_ms;
static int backoff_ms = 1000;
static uint64_t recv_logged_upto; /* peer ops appended to my WAL (maybe not yet flushed) */
static uint64_t ack_pending, ack_sent;
static uint64_t peer_ack_logged;
static uint64_t ops_sent, ops_recv;

static char peer_path[PATH_MAX], my_path[PATH_MAX];

static void send_hello(conn_t *c) {
    buf_t b = {0};
    buf_u8(&b, (uint8_t)cfg.node);
    buf_u64(&b, st.recv_upto);
    buf_u64(&b, store_max_seq(cfg.peer)); /* highest item seq of yours that I hold */
    conn_send_frame(c, P_HELLO, b.p, b.len);
    buf_free(&b);
}

static uint64_t op_opseq(const uint8_t *p, uint32_t n) {
    /* OP = u8 wal_type + payload. PUT: origin(1) seq(8) put_opseq(8)...; RM: author(1) opseq(8) ... */
    if (n < 1 + 17) return 0;
    if (p[0] == WAL_ITEM_PUT) return get_le64(p + 1 + 9);
    if (p[0] == WAL_ITEM_RM) return get_le64(p + 1 + 1);
    return 0;
}

static void after_peer_op(void *arg) {
    uint64_t opseq = (uint64_t)(uintptr_t)arg;
    if (opseq > ack_pending) ack_pending = opseq;
}

/* ---- inbound: the peer's operations ---- */
static void in_frame(conn_t *c, uint8_t type, const uint8_t *p, uint32_t n) {
    rd_t r = rd_make(p, n);
    switch (type) {
    case P_HELLO: {
        char node = (char)rd_u8(&r);
        if (node != cfg.peer) {
            logmsg("inbound HELLO from unexpected node '%c', closing", node);
            conn_close(c);
            return;
        }
        logmsg("peer %c connected (inbound stream)", node);
        break;
    }
    case P_OP: {
        uint64_t opseq = op_opseq(p, n);
        if (!opseq || (p[0] != WAL_ITEM_PUT && p[0] != WAL_ITEM_RM)) {
            logmsg("malformed OP from peer ignored");
            return;
        }
        ops_recv++;
        if (opseq <= recv_logged_upto) { /* duplicate after reconnect: already stored */
            if (opseq <= st.recv_upto && opseq > ack_pending) ack_pending = opseq;
            return;
        }
        recv_logged_upto = opseq;
        wal_append(p[0], p + 1, n - 1, after_peer_op, (void *)(uintptr_t)opseq);
        break;
    }
    case P_FILE_REQ:
    case P_FILE_CANCEL:
        xfer_on_in_frame(c, type, &r);
        break;
    default:
        logmsg("unexpected frame 0x%x on inbound peer stream", type);
    }
}

static void in_close(conn_t *c) {
    if (in_c == c) in_c = NULL;
    xfer_conn_closed(c->id);
    logmsg("inbound peer stream closed");
}

static void on_accept(handler_t *h, uint32_t ev) {
    (void)h;
    (void)ev;
    for (;;) {
        int fd = accept4(listen_fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) return;
        if (!cfg.link_enabled) { close(fd); continue; }
        if (in_c) conn_close(in_c); /* peer restarted: newest connection wins */
        in_c = conn_new(fd, CONN_PEER_IN, in_frame, in_close);
        ack_sent = 0;
        send_hello(in_c);
        if (!out_c) { /* the peer is back: dial now instead of waiting out the backoff */
            next_dial_ms = 0;
            backoff_ms = 1000;
        }
    }
}

/* ---- outbound: my operations ---- */
static void ship_sink(uint64_t opseq, const uint8_t *frame, size_t len) {
    conn_send_frame(out_c, P_OP, frame, len);
    if (opseq > out_sent_upto) out_sent_upto = opseq;
    ops_sent++;
}

static void log_peer_ack(uint64_t upto) {
    if (upto <= peer_ack_logged) return;
    peer_ack_logged = upto;
    buf_t b = {0};
    buf_u64(&b, upto);
    wal_append(WAL_PEER_ACK, b.p, b.len, NULL, NULL);
    buf_free(&b);
}

static void out_frame(conn_t *c, uint8_t type, const uint8_t *p, uint32_t n) {
    rd_t r = rd_make(p, n);
    switch (type) {
    case P_HELLO: {
        char node = (char)rd_u8(&r);
        uint64_t have = rd_u64(&r);
        if (node != cfg.peer) {
            logmsg("outbound HELLO from unexpected node '%c', closing", node);
            conn_close(c);
            return;
        }
        uint64_t max_seq = rd_u64(&r);
        /* The peer holds ops/items of mine that my log no longer has (local disk damage cut
         * acknowledged records). Never reuse those numbers, or the streams would diverge. */
        if (have >= st.next_op_seq) {
            logmsg("WARNING: peer holds my ops up to %llu but my log ends at %llu; skipping ahead",
                   (unsigned long long)have, (unsigned long long)(st.next_op_seq - 1));
            st.next_op_seq = have + 1;
        }
        if (max_seq >= st.next_item_seq) {
            logmsg("WARNING: peer holds my item %c%llu that my log lost; new IDs continue after it", cfg.node,
                   (unsigned long long)max_seq);
            st.next_item_seq = max_seq + 1;
        }
        out_ready = 1;
        out_sent_upto = have;
        log_peer_ack(have);
        uint64_t before = ops_sent;
        store_ship_ops(have, ship_sink); /* catch-up from memory */
        logmsg("peer %c connected (outbound stream): peer has my ops up to %llu, sent %llu op(s) to catch up", node,
               (unsigned long long)have, (unsigned long long)(ops_sent - before));
        xfer_peer_ready();
        break;
    }
    case P_ACK:
        log_peer_ack(rd_u64(&r));
        break;
    case P_CHUNK:
    case P_FILE_END:
    case P_FILE_ERR:
        xfer_on_out_frame(type, &r);
        break;
    default:
        logmsg("unexpected frame 0x%x on outbound peer stream", type);
    }
}

static void out_close(conn_t *c) {
    if (out_c != c) return;
    int was_ready = out_ready;
    out_c = NULL;
    out_ready = 0;
    next_dial_ms = mono_ms() + 1000;
    if (was_ready) logmsg("outbound peer stream closed");
    xfer_peer_down();
}

static void dial(void) {
    int fd = conn_dial(peer_path);
    if (fd < 0) {
        next_dial_ms = mono_ms() + backoff_ms;
        backoff_ms = backoff_ms * 2 > 5000 ? 5000 : backoff_ms * 2;
        return;
    }
    backoff_ms = 1000;
    out_c = conn_new(fd, CONN_PEER_OUT, out_frame, out_close);
    send_hello(out_c);
}

int repl_init(void) {
    snprintf(my_path, sizeof my_path, "%s/%c.sock", cfg.shared_dir, cfg.node);
    snprintf(peer_path, sizeof peer_path, "%s/%c.sock", cfg.shared_dir, cfg.peer);
    listen_fd = conn_listen(my_path);
    if (listen_fd < 0) {
        logmsg("cannot listen on %s: %s", my_path, strerror(errno));
        return -1;
    }
    listen_h.cb = on_accept;
    loop_add(listen_fd, EPOLLIN, &listen_h);
    recv_logged_upto = st.recv_upto;
    peer_ack_logged = st.peer_acked;
    return 0;
}

void repl_tick(void) {
    if (!out_c && cfg.link_enabled && mono_ms() >= next_dial_ms) dial();
}

int repl_timeout_ms(void) {
    if (out_c || !cfg.link_enabled) return 1000;
    int64_t d = next_dial_ms - mono_ms();
    return d < 0 ? 0 : d > 1000 ? 1000 : (int)d;
}

void repl_after_flush(void) {
    if (in_c && ack_pending > ack_sent) {
        buf_t b = {0};
        buf_u64(&b, ack_pending);
        conn_send_frame(in_c, P_ACK, b.p, b.len);
        buf_free(&b);
        ack_sent = ack_pending;
    }
}

void repl_ship_put(const item_t *it) {
    if (!out_ready || it->put_opseq <= out_sent_upto) return;
    buf_t b = {0};
    store_encode_put_op(&b, it);
    ship_sink(it->put_opseq, b.p, b.len);
    buf_free(&b);
}

void repl_ship_rm(const item_t *it) {
    if (!out_ready || it->rm_opseq <= out_sent_upto) return;
    buf_t b = {0};
    store_encode_rm_op(&b, it);
    ship_sink(it->rm_opseq, b.p, b.len);
    buf_free(&b);
}

conn_t *repl_out(void) { return out_ready ? out_c : NULL; }

void repl_set_link(int up) {
    cfg.link_enabled = up;
    if (!up) {
        if (out_c) conn_close(out_c);
        if (in_c) conn_close(in_c);
        logmsg("link to peer disabled (simulated partition)");
    } else {
        next_dial_ms = 0;
        backoff_ms = 1000;
        logmsg("link to peer enabled");
    }
}

void repl_status(buf_t *b) {
    char s[512];
    snprintf(s, sizeof s,
             "\"link\":%s,\"out_connected\":%s,\"in_connected\":%s,\"ops_sent\":%llu,\"ops_recv\":%llu,"
             "\"peer_acked\":%llu,\"recv_upto\":%llu",
             cfg.link_enabled ? "true" : "false", out_ready ? "true" : "false", in_c ? "true" : "false",
             (unsigned long long)ops_sent, (unsigned long long)ops_recv, (unsigned long long)st.peer_acked,
             (unsigned long long)st.recv_upto);
    buf_put(b, s, strlen(s));
}
