CC      ?= gcc
CFLAGS  ?= -std=c17 -O2 -g -Wall -Wextra -Wno-format-truncation -D_GNU_SOURCE
LDLIBS  = -luring -lcrypto
SRCS    = $(wildcard src/*.c)
HDRS    = $(wildcard src/*.h)
LIBSRCS = $(filter-out src/main.c,$(SRCS))

all: clipd

clipd: $(SRCS) $(HDRS)
	$(CC) $(CFLAGS) -o $@ $(SRCS) $(LDLIBS)

# AddressSanitizer + UBSan build
debug: $(SRCS) $(HDRS)
	$(CC) -std=c17 -O1 -g -fno-omit-frame-pointer -fsanitize=address,undefined -Wall -Wextra -Wno-format-truncation -D_GNU_SOURCE \
	      -o clipd-debug $(SRCS) $(LDLIBS)

# unit tests for the pure pieces (CRC32C vectors, encoders)
check: tests/unit.c $(LIBSRCS) $(HDRS)
	$(CC) $(CFLAGS) -Isrc -o unit tests/unit.c $(LIBSRCS) $(LDLIBS)
	./unit

clean:
	rm -f clipd clipd-debug unit

.PHONY: all debug check clean
