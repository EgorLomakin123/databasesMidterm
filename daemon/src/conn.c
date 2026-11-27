#include "conn.h"

#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include "proto.h"

static conn_t *all;
static uint64_t next_id = 1;

static int set_nonblock(int fd) {
    int fl = fcntl(fd, F_GETFL);
    return fcntl(fd, F_SETFL, fl | O_NONBLOCK);
}

static int mkaddr(struct sockaddr_un *a, const char *path) {
    memset(a, 0, sizeof *a);
    a->sun_family = AF_UNIX;
    if (strlen(path) >= sizeof a->sun_path) { errno = ENAMETOOLONG; return -1; }
    strcpy(a->sun_path, path);
    return 0;
}

int conn_listen(const char *path) {
    struct sockaddr_un a;
    if (mkaddr(&a, path) < 0) return -1;
    unlink(path); /* stale socket file from a crashed run */
    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    if (fd < 0) return -1;
    if (bind(fd, (struct sockaddr *)&a, sizeof a) < 0 || listen(fd, 64) < 0) {
        int e = errno;
        close(fd);
        errno = e;
        return -1;
    }
    return fd;
}

int conn_dial(const char *path) {
    struct sockaddr_un a;
    if (mkaddr(&a, path) < 0) return -1;
    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) return -1;
    if (connect(fd, (struct sockaddr *)&a, sizeof a) < 0) {
        int e = errno;
        close(fd);
        errno = e;
        return -1;
    }
    set_nonblock(fd);
    return fd;
}

static void conn_io(handler_t *h, uint32_t ev);

conn_t *conn_new(int fd, int kind, frame_fn on_frame, close_fn on_close) {
    conn_t *c = xcalloc(1, sizeof *c);
    c->h.cb = conn_io;
    c->fd = fd;
    c->id = next_id++;
    c->kind = kind;
    c->on_frame = on_frame;
    c->on_close = on_close;
    if (kind != CONN_CTL) {
        int sz = 4 << 20;
        setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sz, sizeof sz);
        setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &sz, sizeof sz);
    }
    c->ev = EPOLLIN;
    loop_add(fd, c->ev, &c->h);
    c->next = all;
    all = c;
    return c;
}

conn_t *conn_by_id(uint64_t id) {
    for (conn_t *c = all; c; c = c->next)
        if (c->id == id && !c->closed) return c;
    return NULL;
}

void conn_close(conn_t *c) {
    if (!c || c->closed) return;
    c->closed = 1;
    loop_del(c->fd);
    close(c->fd);
    c->fd = -1;
    if (c->on_close) c->on_close(c);
}

size_t conn_out_pending(const conn_t *c) { return c->out.len - c->out_off; }

static void update_events(conn_t *c) {
    uint32_t want = EPOLLIN | (conn_out_pending(c) ? EPOLLOUT : 0);
    if (want != c->ev) {
        c->ev = want;
        loop_mod(c->fd, want, &c->h);
    }
}

static void try_write(conn_t *c) {
    while (!c->closed && conn_out_pending(c)) {
        ssize_t n = write(c->fd, c->out.p + c->out_off, conn_out_pending(c));
        if (n < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            conn_close(c);
            return;
        }
        c->out_off += (size_t)n;
    }
    if (c->closed) return;
    if (c->out_off == c->out.len) c->out_off = c->out.len = 0;
    else if (c->out_off > (1u << 20) && c->out_off * 2 > c->out.len) {
        memmove(c->out.p, c->out.p + c->out_off, c->out.len - c->out_off);
        c->out.len -= c->out_off;
        c->out_off = 0;
    }
    update_events(c);
}

void conn_send_frame2(conn_t *c, uint8_t type, const void *p1, size_t n1, const void *p2, size_t n2) {
    if (!c || c->closed) return;
    uint8_t hdr[FRAME_HDR];
    put_le32(hdr, (uint32_t)(n1 + n2));
    hdr[4] = type;
    buf_put(&c->out, hdr, sizeof hdr);
    buf_put(&c->out, p1, n1);
    buf_put(&c->out, p2, n2);
    if (conn_out_pending(c) == FRAME_HDR + n1 + n2) try_write(c); /* was empty: write now */
}

void conn_send_frame(conn_t *c, uint8_t type, const void *p, size_t len) {
    conn_send_frame2(c, type, p, len, NULL, 0);
}

static void handle_input(conn_t *c) {
    for (;;) {
        size_t avail = c->in.len - c->in_off;
        if (avail < FRAME_HDR) break;
        const uint8_t *p = c->in.p + c->in_off;
        uint32_t len = get_le32(p);
        if (len > MAX_FRAME) {
            logmsg("conn %llu: oversized frame (%u bytes), closing", (unsigned long long)c->id, len);
            conn_close(c);
            return;
        }
        if (avail < FRAME_HDR + (size_t)len) {
            buf_reserve(&c->in, FRAME_HDR + (size_t)len - avail);
            break;
        }
        c->in_off += FRAME_HDR + len;
        c->on_frame(c, p[4], p + FRAME_HDR, len);
        if (c->closed) return;
    }
    if (c->in_off == c->in.len) c->in_off = c->in.len = 0;
    else if (c->in_off) {
        memmove(c->in.p, c->in.p + c->in_off, c->in.len - c->in_off);
        c->in.len -= c->in_off;
        c->in_off = 0;
    }
}

static void conn_io(handler_t *h, uint32_t ev) {
    conn_t *c = (conn_t *)h;
    if (c->closed) return;
    if (ev & EPOLLOUT) try_write(c);
    if (c->closed) return;
    if (ev & (EPOLLIN | EPOLLHUP | EPOLLERR)) {
        size_t budget = 8u << 20; /* don't let one connection starve the loop */
        while (budget) {
            buf_reserve(&c->in, 256 * 1024);
            ssize_t n = read(c->fd, c->in.p + c->in.len, c->in.cap - c->in.len);
            if (n < 0) {
                if (errno == EINTR) continue;
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                conn_close(c);
                return;
            }
            if (n == 0) {
                handle_input(c);
                conn_close(c);
                return;
            }
            c->in.len += (size_t)n;
            budget = (size_t)n > budget ? 0 : budget - (size_t)n;
            handle_input(c);
            if (c->closed) return;
        }
    }
}

void conn_flush_all(void) {
    for (conn_t *c = all; c; c = c->next)
        if (!c->closed && conn_out_pending(c)) try_write(c);
}

void conn_reap(void) {
    conn_t **pp = &all;
    while (*pp) {
        conn_t *c = *pp;
        if (c->closed) {
            *pp = c->next;
            buf_free(&c->in);
            buf_free(&c->out);
            free(c);
        } else {
            pp = &c->next;
        }
    }
}
