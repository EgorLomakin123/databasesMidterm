#pragma once
#include <stdint.h>

/* snapshot.bin: "CLIPSNP1" | u64 lsn | u8 node | store state | open jobs | u32 crc32c(all before) */
int snapshot_load(uint64_t *lsn_out); /* 0 = none, 1 = loaded, -1 = corrupt */
int snapshot_take(void);
