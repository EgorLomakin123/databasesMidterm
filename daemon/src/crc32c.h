#pragma once
#include <stddef.h>
#include <stdint.h>

uint32_t crc32c_update(uint32_t crc, const void *buf, size_t n);
uint32_t crc32c(const void *buf, size_t n);
