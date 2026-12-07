#ifndef CACHE_H
#define CACHE_H
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

struct cache;
struct entry;
struct chunk;

struct reader {
    struct reader *prev, *next;
    struct chunk *cur;
    size_t off;
    uint64_t pos;
    int wake_fd;
};

enum { RD_WAIT = 2, RD_DATA = 1, RD_EOF = 0, RD_FAILED = -1, RD_ABORT = -2, RD_TIMEOUT = -3 };

struct cache *cache_create(size_t init, size_t max, int ttl_sec);

void cache_shutdown(struct cache *c);

void cache_destroy(struct cache *c);

struct entry *cache_acquire(struct cache *c, const char *key, bool shared, int wake_fd,
                            struct reader *rd, bool *created);

void cache_release(struct cache *c, struct entry *e, struct reader *rd);

void entry_unref(struct cache *c, struct entry *e);

const char *entry_key(const struct entry *e);

int entry_head(struct cache *c, struct entry *e, const char **head, size_t *len,
               int *err_status, const char **err_msg);

int entry_read(struct cache *c, struct entry *e, struct reader *rd, void *buf, size_t cap, size_t *n);

bool entry_cancelled(struct cache *c, struct entry *e);

void entry_set_head(struct cache *c, struct entry *e, int status, char *head, size_t len,
                    bool has_cl, uint64_t cl);

int entry_write(struct cache *c, struct entry *e, const unsigned char *data, size_t len);

void entry_complete(struct cache *c, struct entry *e);

void entry_fail(struct cache *c, struct entry *e, int status, const char *msg);

#endif
