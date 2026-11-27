/* loop.c - the daemon's single thread: epoll for sockets, io_uring (uring.c) for disk.
 *
 * One iteration:
 *   1. wait for socket events (requests, peer frames)       -> handlers append WAL records
 *   2. wal_flush(): group commit (one write + linked fsync)  -> continuations reply / ship
 *   3. send coalesced ACKs to the peer
 *   4. pump file transfers (one read window per stream)
 *   5. flush again, write socket buffers, free closed conns
 * Because there is only this thread, all state changes run one at a time. */
#include "loop.h"

#include <errno.h>
#include <string.h>
#include <unistd.h>

#include "common.h"
#include "conn.h"
#include "repl.h"
#include "wal.h"
#include "xfer.h"

static int epfd = -1;
static volatile int running = 1;

int loop_init(void) {
    epfd = epoll_create1(EPOLL_CLOEXEC);
    return epfd < 0 ? -1 : 0;
}

void loop_add(int fd, uint32_t events, handler_t *h) {
    struct epoll_event e = {.events = events, .data.ptr = h};
    if (epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &e) < 0) logmsg("epoll add %d: %s", fd, strerror(errno));
}
void loop_mod(int fd, uint32_t events, handler_t *h) {
    struct epoll_event e = {.events = events, .data.ptr = h};
    epoll_ctl(epfd, EPOLL_CTL_MOD, fd, &e);
}
void loop_del(int fd) { epoll_ctl(epfd, EPOLL_CTL_DEL, fd, NULL); }
void loop_stop(void) { running = 0; }

static void settle(void) {
    wal_flush();
    repl_after_flush();
}

void loop_run(void) {
    struct epoll_event evs[64];
    while (running) {
        repl_tick();
        int pump = xfer_pump();
        settle();
        conn_flush_all();
        conn_reap();

        int tmo = repl_timeout_ms();
        if (pump == 1) tmo = 0;
        else if (pump == 2 && tmo > 5) tmo = 5;

        int n = epoll_wait(epfd, evs, 64, tmo);
        if (n < 0) {
            if (errno == EINTR) continue;
            logmsg("epoll_wait: %s", strerror(errno));
            break;
        }
        for (int i = 0; i < n; i++) {
            handler_t *h = evs[i].data.ptr;
            h->cb(h, evs[i].events);
        }
        settle();
    }
    settle();
    conn_flush_all();
}
