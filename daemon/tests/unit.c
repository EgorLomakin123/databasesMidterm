/* unit.c - quick checks for CRC32C and the item/record encoders. */
#include <assert.h>
#include <stdio.h>
#include <string.h>

#include "common.h"
#include "crc32c.h"
#include "proto.h"
#include "store.h"

int main(void) {
    /* standard CRC32C check value */
    assert(crc32c("123456789", 9) == 0xE3069283u);
    /* chained updates equal one-shot */
    assert(crc32c_update(crc32c("1234", 4), "56789", 5) == 0xE3069283u);
    /* 32 zero bytes (RFC 3720 B.4) */
    uint8_t z[32] = {0};
    assert(crc32c(z, 32) == 0x8A9136AAu);
    uint8_t ff[32];
    memset(ff, 0xff, 32);
    assert(crc32c(ff, 32) == 0x62A8AB43u);

    cfg.node = 'a';
    cfg.peer = 'b';
    item_t it = {0};
    it.origin = 'a';
    it.seq = 7;
    it.put_opseq = 9;
    it.name = "key";
    it.type = IT_STRING;
    it.data = (uint8_t *)"hello";
    it.data_len = 5;
    it.created_ns = 123456789;
    buf_t b = {0};
    item_encode(&b, &it);
    rd_t r = rd_make(b.p, b.len);
    item_t *d = item_decode(&r);
    assert(d && d->seq == 7 && d->put_opseq == 9 && !strcmp(d->name, "key") && d->data_len == 5 &&
           !memcmp(d->data, "hello", 5) && r.pos == b.len);
    /* truncated payload is rejected */
    r = rd_make(b.p, b.len - 1);
    assert(item_decode(&r) == NULL);
    item_free(d);
    buf_free(&b);
    puts("unit tests passed");
    return 0;
}
