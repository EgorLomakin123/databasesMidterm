/* conn.h - transport interface. Unix stream sockets today; a TCP/RFCOMM transport
 * would only need to replace conn_dial / conn_listen (framing stays the same). */
#pragma once
#include "common.h"
#include "loop.h"

enum { CONN_CTL = 1, CONN_PEER_IN = 2, CONN_PEER_OUT = 3 };

typedef struct conn conn_t;
typedef void (*frame_fn)(conn_t *c, uint8_t type, const uint8_t *p, uint32_t len);
typedef void (*close_fn)(conn_t *c);

struct conn {
    handler_t h;          /* must be first */
    int fd;
    uint64_t id;
    int kind;
    int closed;
    uint32_t ev;
    buf_t in;
    size_t in_off;
    buf_t out;
    size_t out_off;
    frame_fn on_frame;
    close_fn on_close;
    conn_t *next;
};

int conn_listen(const char *path);
int conn_dial(const char *path);
conn_t *conn_new(int fd, int kind, frame_fn on_frame, close_fn on_close);
conn_t *conn_by_id(uint64_t id);
void conn_send_frame(conn_t *c, uint8_t type, const void *p, size_t len);
void conn_send_frame2(conn_t *c, uint8_t type, const void *p1, size_t n1, const void *p2, size_t n2);
size_t conn_out_pending(const conn_t *c);
void conn_close(conn_t *c);
void conn_flush_all(void);
void conn_reap(void);
