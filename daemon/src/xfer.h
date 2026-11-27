/* xfer.h - file transfers as transactions (receiver owns the transaction). */
#pragma once
#include "common.h"
#include "conn.h"
#include "store.h"

/* start a paste of a FILE item; on success the reply is sent once XFER_BEGIN is durable */
int xfer_paste(item_t *it, const char *dest_in, int force, uint64_t ctl_conn, char *err, size_t errlen);
void xfer_apply(uint8_t type, rd_t *r, int live);
void xfer_resume_all(void);
void xfer_peer_ready(void);
void xfer_peer_down(void);
void xfer_on_out_frame(uint8_t type, rd_t *r);         /* CHUNK / FILE_END / FILE_ERR */
void xfer_on_in_frame(conn_t *c, uint8_t type, rd_t *r); /* FILE_REQ / FILE_CANCEL */
void xfer_conn_closed(uint64_t conn_id);
void xfer_item_removed(const item_t *it);
int xfer_pump(void); /* 0 idle, 1 more work now, 2 throttled */
void xfer_list(buf_t *out);
void xfer_snapshot_encode(buf_t *b);
int xfer_snapshot_load(rd_t *r);
void xfer_status(buf_t *json);
