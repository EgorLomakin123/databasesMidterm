/* ctl.h - control socket: one framed request, one framed reply per CLI call. */
#pragma once
#include "common.h"

int ctl_init(void);
void ctl_reply(uint64_t conn_id, uint8_t type, const void *p, size_t n);
void ctl_reply_err(uint64_t conn_id, const char *msg);
