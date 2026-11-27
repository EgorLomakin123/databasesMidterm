#pragma once
#include <stdint.h>
#include <sys/epoll.h>

/* Every fd registered with the loop embeds a handler; epoll data.ptr points at it. */
typedef struct handler {
    void (*cb)(struct handler *h, uint32_t events);
} handler_t;

int loop_init(void);
void loop_add(int fd, uint32_t events, handler_t *h);
void loop_mod(int fd, uint32_t events, handler_t *h);
void loop_del(int fd);
void loop_run(void);
void loop_stop(void);
