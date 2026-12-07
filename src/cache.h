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
    struct chunk *current_chunk;
    size_t chunk_offset;
    uint64_t position;
    int wake_fd;
};

enum { RD_WAIT = 2, RD_DATA = 1, RD_EOF = 0, RD_FAILED = -1, RD_ABORT = -2, RD_TIMEOUT = -3 };

struct cache *cache_create(size_t initial_capacity, size_t maximum_capacity, int ttl_seconds);

void cache_shutdown(struct cache *cache);

void cache_destroy(struct cache *cache);

struct entry *cache_acquire(struct cache *cache, const char *key, bool shared, int wake_fd,
                            struct reader *reader, bool *created);

void cache_release(struct cache *cache, struct entry *entry, struct reader *reader);

void entry_unref(struct cache *cache, struct entry *entry);

const char *entry_key(const struct entry *entry);

int entry_head(struct cache *cache, struct entry *entry, const char **headers_out, size_t *header_length_out,
               int *error_status, const char **error_message);

int entry_read(struct cache *cache, struct entry *entry, struct reader *reader,
               void *buffer, size_t buffer_capacity, size_t *bytes_read);

bool entry_cancelled(struct cache *cache, struct entry *entry);

void entry_set_head(struct cache *cache, struct entry *entry, int status, char *headers, size_t header_length,
                    bool has_content_length, uint64_t content_length);

int entry_write(struct cache *cache, struct entry *entry, const unsigned char *data, size_t remaining_length);

void entry_complete(struct cache *cache, struct entry *entry);

void entry_fail(struct cache *cache, struct entry *entry, int status, const char *message);

#endif
