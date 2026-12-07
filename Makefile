CC      ?= gcc
SRC      = $(wildcard src/*.c)
WARN     = -Wall -Wextra -Wpedantic
CFLAGS  ?= -O2 -g
override CFLAGS += -std=gnu11 -pthread $(WARN)
LDFLAGS += -pthread

all: proxy

proxy: $(SRC) $(wildcard src/*.h)
	$(CC) $(CFLAGS) $(SRC) -o $@ $(LDFLAGS)

tsan: $(SRC) $(wildcard src/*.h)
	$(CC) -O1 -g -fsanitize=thread -std=gnu11 -pthread $(WARN) $(SRC) -o proxy-tsan -fsanitize=thread

strict:
	$(MAKE) -B proxy CFLAGS="-O2 -g -Werror"

clean:
	rm -f proxy proxy-tsan

.PHONY: all tsan strict clean
