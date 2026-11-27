/* repl.h - peer replication: one-way log shipping in each direction.
 *   /shared/<me>.sock   listened on by me: the peer's OPs and FILE_REQs arrive here
 *   /shared/<peer>.sock dialled by me:     my OPs and FILE_REQs go out here */
#pragma once
#include "common.h"
#include "conn.h"
#include "store.h"

int repl_init(void);
void repl_tick(void);
int repl_timeout_ms(void);
void repl_after_flush(void);
void repl_ship_put(const item_t *it);
void repl_ship_rm(const item_t *it);
conn_t *repl_out(void); /* dialled connection once HELLO completed, else NULL */
void repl_set_link(int up);
void repl_status(buf_t *json);
