#define _GNU_SOURCE
#include "cache.h"

#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "log.h"
#include "net.h"
#include "upstream.h"

#define NBUCKETS 4096
#define CHUNK_MAX 16384
#define STREAM_CHUNK_MAX (64 * 1024)
#define STREAM_ENTRY_LIMIT (256 * 1024)
#define STREAM_GLOBAL_LIMIT (4 * 1024 * 1024)

struct chunk {
    struct chunk *next;
    size_t length, capacity;
    unsigned char data[];
};

enum estate { E_LOADING, E_READY, E_FAILED };

enum entry_mode { MODE_CACHE, MODE_STREAM };

struct buffer_bytes {
    size_t cached, stream;
};

struct entry {
    char *key;
    size_t hash;
    bool shared;
    struct entry *bucket_next, *lru_prev, *lru_next, *all_prev, *all_next, *gc_next;
    bool in_map, in_lru;
    int reference_count;
    int64_t expires;
    pthread_mutex_t mutex;
    pthread_cond_t space_available;
    enum estate state;
    enum entry_mode mode;
    bool cancel;
    char *headers;
    size_t header_length;
    int error_status;
    const char *error_message;
    struct chunk *first, *last;
    size_t cached_capacity, cached_blocks, stream_bytes, cache_limit;
    uint64_t buffer_start, cached_data_end, bytes_written;
    struct reader *readers;
    size_t reader_count;
};

struct retired_entries {
    struct entry *head;
    struct buffer_bytes bytes;
};

struct cache {
    pthread_mutex_t mutex;
    pthread_cond_t cleanup_requested, cleanup_finished, stream_space_available;
    struct entry **buckets;
    struct entry *lru_head, *lru_tail, *all;
    struct retired_entries retired;
    size_t used, capacity, stream_used;
    bool need_gc;
    size_t gc_request;
    uint64_t gc_started, gc_done;
    atomic_bool closing;
    size_t maximum_capacity;
    int64_t ttl_ms;
    pthread_t manager_thread;
    bool manager_started;
};

static int64_t now_ms(void) {
    struct timespec timestamp;
    clock_gettime(CLOCK_MONOTONIC, &timestamp);
    return (int64_t) timestamp.tv_sec * 1000 + timestamp.tv_nsec / 1000000;
}

static size_t hash_key(const char *key) {
    size_t hash = 1469598103934665603ULL;
    for (; *key; key++)
        hash = (hash ^ (unsigned char) *key) * 1099511628211ULL;
    return hash;
}

static void lru_push_front(struct cache *cache, struct entry *entry) {
    entry->lru_prev = NULL;
    entry->lru_next = cache->lru_head;
    if (cache->lru_head)
        cache->lru_head->lru_prev = entry;
    cache->lru_head = entry;
    if (!cache->lru_tail)
        cache->lru_tail = entry;
    entry->in_lru = true;
}

static void lru_unlink(struct cache *cache, struct entry *entry) {
    if (!entry->in_lru)
        return;
    if (entry->lru_prev)
        entry->lru_prev->lru_next = entry->lru_next;
    else
        cache->lru_head = entry->lru_next;
    if (entry->lru_next)
        entry->lru_next->lru_prev = entry->lru_prev;
    else
        cache->lru_tail = entry->lru_prev;
    entry->lru_prev = entry->lru_next = NULL;
    entry->in_lru = false;
}

static struct entry *find_locked(struct cache *cache, const char *key) {
    struct entry *entry = cache->buckets[hash_key(key) % NBUCKETS];
    while (entry && strcmp(entry->key, key) != 0)
        entry = entry->bucket_next;
    return entry;
}

static void unmap_locked(struct cache *cache, struct entry *entry) {
    struct entry **bucket_link;
    if (!entry->in_map)
        return;
    bucket_link = &cache->buckets[entry->hash % NBUCKETS];
    while (*bucket_link && *bucket_link != entry)
        bucket_link = &(*bucket_link)->bucket_next;
    if (*bucket_link)
        *bucket_link = entry->bucket_next;
    entry->bucket_next = NULL;
    entry->in_map = false;
    lru_unlink(cache, entry);
}

static void free_chunks(struct chunk *chunk) {
    while (chunk) {
        struct chunk *next_chunk = chunk->next;
        free(chunk);
        chunk = next_chunk;
    }
}

static void retire_locked(struct cache *cache, struct entry *entry) {
    if (entry->all_prev)
        entry->all_prev->all_next = entry->all_next;
    else
        cache->all = entry->all_next;
    if (entry->all_next)
        entry->all_next->all_prev = entry->all_prev;
    entry->gc_next = cache->retired.head;
    cache->retired.head = entry;
    cache->retired.bytes.cached += entry->cached_capacity;
    cache->retired.bytes.stream += entry->stream_bytes;
    pthread_cond_signal(&cache->cleanup_requested);
}

static void destroy_entry(struct entry *entry) {
    free_chunks(entry->first);
    free(entry->headers);
    free(entry->key);
    pthread_cond_destroy(&entry->space_available);
    pthread_mutex_destroy(&entry->mutex);
    free(entry);
}

static void destroy_retired(struct entry *entry) {
    while (entry) {
        struct entry *next = entry->gc_next;
        destroy_entry(entry);
        entry = next;
    }
}

static void unref_locked(struct cache *cache, struct entry *entry) {
    if (--entry->reference_count == 0 && !entry->in_map)
        retire_locked(cache, entry);
}

static struct entry *entry_new(const char *key, bool shared, int *sync_error) {
    struct entry *entry = calloc(1, sizeof *entry);
    if (!entry)
        return NULL;
    entry->key = strdup(key);
    if (!entry->key) {
        free(entry);
        return NULL;
    }
    *sync_error = pthread_mutex_init(&entry->mutex, NULL);
    if (!*sync_error) {
        *sync_error = pthread_cond_init(&entry->space_available, NULL);
        if (!*sync_error) {
            entry->hash = hash_key(key);
            entry->shared = shared;
            return entry;
        }
        pthread_mutex_destroy(&entry->mutex);
    }
    free(entry->key);
    free(entry);
    return NULL;
}

static size_t gc_pass_locked(struct cache *cache) {
    int64_t now = now_ms();
    size_t evicted = 0;

    for (struct entry *entry = cache->lru_tail; entry;) {
        struct entry *prev = entry->lru_prev;
        if (entry->expires <= now) {
            unmap_locked(cache, entry);
            if (entry->reference_count == 0)
                retire_locked(cache, entry);
        }
        entry = prev;
    }
    size_t remaining = cache->used - cache->retired.bytes.cached;
    while (cache->capacity < cache->maximum_capacity && cache->gc_request > cache->capacity - remaining)
        cache->capacity = cache->capacity > cache->maximum_capacity / 2 ? cache->maximum_capacity : cache->capacity * 2;
    for (struct entry *entry = cache->lru_tail;
         entry && (cache->gc_request > cache->capacity - remaining ||
               remaining > cache->capacity - cache->capacity / 4);) {
        struct entry *prev = entry->lru_prev;
        if (entry->reference_count == 0) {
            unmap_locked(cache, entry);
            remaining -= entry->cached_capacity;
            retire_locked(cache, entry);
            evicted++;
        }
        entry = prev;
    }
    cache->gc_request = 0;
    return evicted;
}

static void release_buffers_locked(struct cache *cache, struct buffer_bytes bytes) {
    cache->used -= bytes.cached;
    cache->stream_used -= bytes.stream;
    if (bytes.stream)
        pthread_cond_broadcast(&cache->stream_space_available);
}

static void *mgr_main(void *arg) {
    struct cache *cache = arg;

    pthread_mutex_lock(&cache->mutex);
    for (;;) {
        while (!cache->need_gc && !cache->retired.head && !atomic_load(&cache->closing))
            pthread_cond_wait(&cache->cleanup_requested, &cache->mutex);
        if (atomic_load(&cache->closing))
            break;
        size_t evicted = cache->need_gc ? gc_pass_locked(cache) : 0;
        cache->need_gc = false;
        uint64_t cleanup_generation = ++cache->gc_started;
        struct retired_entries batch = cache->retired;
        cache->retired = (struct retired_entries){0};
        pthread_mutex_unlock(&cache->mutex);

        destroy_retired(batch.head);

        pthread_mutex_lock(&cache->mutex);
        release_buffers_locked(cache, batch.bytes);
        cache->gc_done = cleanup_generation;
        size_t used = cache->used, capacity = cache->capacity;
        pthread_cond_broadcast(&cache->cleanup_finished);
        pthread_mutex_unlock(&cache->mutex);
        if (evicted)
            log_msg(LL_NOTICE, "cache: evicted %zu LRU entries, used %zu of %zu", evicted, used, capacity);
        pthread_mutex_lock(&cache->mutex);
    }
    pthread_mutex_unlock(&cache->mutex);
    return NULL;
}

static bool reserve_locked(struct cache *cache, size_t requested_bytes) {
    if (atomic_load(&cache->closing))
        return false;
    if (requested_bytes <= cache->capacity - cache->used) {
        cache->used += requested_bytes;
        return true;
    }
    cache->need_gc = true;
    if (requested_bytes > cache->gc_request)
        cache->gc_request = requested_bytes;
    pthread_cond_signal(&cache->cleanup_requested);
    uint64_t cleanup_generation = cache->gc_started + 1;
    while (cache->gc_done < cleanup_generation && !atomic_load(&cache->closing))
        pthread_cond_wait(&cache->cleanup_finished, &cache->mutex);
    if (!atomic_load(&cache->closing) && requested_bytes <= cache->capacity - cache->used) {
        cache->used += requested_bytes;
        return true;
    }
    return false;
}

struct cache *cache_create(size_t initial_capacity, size_t maximum_capacity, int ttl_seconds) {
    struct cache *cache = calloc(1, sizeof *cache);
    int thread_error;

    if (!cache)
        return NULL;
    atomic_init(&cache->closing, false);
    cache->buckets = calloc(NBUCKETS, sizeof *cache->buckets);
    if (!cache->buckets || pthread_mutex_init(&cache->mutex, NULL) != 0) {
        free(cache->buckets);
        free(cache);
        return NULL;
    }
    if (pthread_cond_init(&cache->cleanup_requested, NULL) != 0)
        goto mutex_only;
    if (pthread_cond_init(&cache->cleanup_finished, NULL) != 0) {
        pthread_cond_destroy(&cache->cleanup_requested);
        goto mutex_only;
    }
    if (pthread_cond_init(&cache->stream_space_available, NULL) != 0) {
        pthread_cond_destroy(&cache->cleanup_finished);
        pthread_cond_destroy(&cache->cleanup_requested);
        goto mutex_only;
    }
    cache->maximum_capacity = maximum_capacity;
    cache->capacity = initial_capacity > maximum_capacity ? maximum_capacity : initial_capacity;
    cache->ttl_ms = (int64_t) ttl_seconds * 1000;
    thread_error = pthread_create(&cache->manager_thread, NULL, mgr_main, cache);
    if (thread_error) {
        char error_buffer[64];
        log_msg(LL_ERROR, "cache manager: pthread_create failed: %s",
                log_errstr(thread_error, error_buffer, sizeof error_buffer));
        cache_destroy(cache);
        return NULL;
    }
    cache->manager_started = true;
    return cache;

mutex_only:
    pthread_mutex_destroy(&cache->mutex);
    free(cache->buckets);
    free(cache);
    return NULL;
}

void cache_shutdown(struct cache *cache) {
    pthread_mutex_lock(&cache->mutex);
    atomic_store(&cache->closing, true);
    pthread_cond_broadcast(&cache->cleanup_requested);
    pthread_cond_broadcast(&cache->cleanup_finished);
    pthread_cond_broadcast(&cache->stream_space_available);
    for (struct entry *entry = cache->all; entry; entry = entry->all_next) {
        pthread_mutex_lock(&entry->mutex);
        entry->cancel = true;
        pthread_cond_broadcast(&entry->space_available);
        pthread_mutex_unlock(&entry->mutex);
    }
    pthread_mutex_unlock(&cache->mutex);
}

void cache_destroy(struct cache *cache) {
    if (cache->manager_started) {
        cache_shutdown(cache);
        pthread_join(cache->manager_thread, NULL);
    }
    destroy_retired(cache->retired.head);
    while (cache->all) {
        struct entry *entry = cache->all;
        cache->all = entry->all_next;
        unmap_locked(cache, entry);
        destroy_entry(entry);
    }
    pthread_cond_destroy(&cache->cleanup_requested);
    pthread_cond_destroy(&cache->cleanup_finished);
    pthread_cond_destroy(&cache->stream_space_available);
    pthread_mutex_destroy(&cache->mutex);
    free(cache->buckets);
    free(cache);
}

const char *entry_key(const struct entry *entry) { return entry->key; }

static void notify_readers(struct entry *entry) {
    for (struct reader *reader = entry->readers; reader; reader = reader->next)
        net_notify(reader->wake_fd);
}

static struct buffer_bytes reclaim_stream_locked(struct entry *entry) {
    struct buffer_bytes freed = {0};
    uint64_t consumed = entry->bytes_written;

    for (struct reader *reader = entry->readers; reader; reader = reader->next)
        if (reader->position < consumed)
            consumed = reader->position;

    uint64_t previous_buffer_start = entry->buffer_start;
    while (entry->first && entry->first->length <= consumed - entry->buffer_start) {
        struct chunk *chunk = entry->first;
        if (entry->buffer_start < entry->cached_data_end) {
            freed.cached += chunk->capacity;
            entry->cached_blocks--;
        } else {
            freed.stream += sizeof *chunk + chunk->capacity;
        }
        entry->buffer_start += chunk->length;
        entry->first = chunk->next;
        free(chunk);
    }
    if (entry->buffer_start != previous_buffer_start) {
        for (struct reader *reader = entry->readers; reader; reader = reader->next) {
            if (reader->position == entry->buffer_start) {
                reader->current_chunk = NULL;
                reader->chunk_offset = 0;
            }
        }
        if (!entry->first)
            entry->last = NULL;
        entry->cached_capacity -= freed.cached;
        entry->stream_bytes -= freed.stream;
        pthread_cond_signal(&entry->space_available);
    }
    return freed;
}

static void release_buffers(struct cache *cache, struct buffer_bytes bytes) {
    if (bytes.cached || bytes.stream) {
        pthread_mutex_lock(&cache->mutex);
        release_buffers_locked(cache, bytes);
        pthread_mutex_unlock(&cache->mutex);
    }
}

struct entry *cache_acquire(struct cache *cache, const char *key, bool shared, int wake_fd,
                            struct reader *reader, bool *created) {
    struct entry *entry;
    int sync_error = 0;

    *created = false;
    pthread_mutex_lock(&cache->mutex);
    entry = shared ? find_locked(cache, key) : NULL;
    if (entry && entry->in_lru && now_ms() >= entry->expires) {
        unmap_locked(cache, entry);
        if (entry->reference_count == 0)
            retire_locked(cache, entry);
        entry = NULL;
    }
    if (entry) {
        pthread_mutex_lock(&entry->mutex);
        if (entry->mode == MODE_STREAM && (entry->buffer_start || entry->cancel)) {
            unmap_locked(cache, entry);
            pthread_mutex_unlock(&entry->mutex);
            if (entry->reference_count == 0)
                retire_locked(cache, entry);
            entry = NULL;
        }
    }
    if (!entry) {
        entry = entry_new(key, shared, &sync_error);
        if (!entry) {
            pthread_mutex_unlock(&cache->mutex);
            if (sync_error) {
                char error_buffer[64];
                log_msg(LL_ERROR, "cache entry: synchronization initialization failed: %s",
                        log_errstr(sync_error, error_buffer, sizeof error_buffer));
            }
            return NULL;
        }
        entry->all_next = cache->all;
        if (cache->all)
            cache->all->all_prev = entry;
        cache->all = entry;
        entry->reference_count = 1;
        entry->in_map = shared;
        if (shared) {
            entry->bucket_next = cache->buckets[entry->hash % NBUCKETS];
            cache->buckets[entry->hash % NBUCKETS] = entry;
        }
        *created = true;
        pthread_mutex_lock(&entry->mutex);
    }
    entry->reference_count++;
    if (entry->in_lru) {
        lru_unlink(cache, entry);
        lru_push_front(cache, entry);
    }
    memset(reader, 0, sizeof *reader);
    reader->wake_fd = wake_fd;
    reader->next = entry->readers;
    if (entry->readers)
        entry->readers->prev = reader;
    entry->readers = reader;
    entry->reader_count++;
    pthread_mutex_unlock(&entry->mutex);
    pthread_mutex_unlock(&cache->mutex);
    return entry;
}

void cache_release(struct cache *cache, struct entry *entry, struct reader *reader) {
    struct buffer_bytes freed = {0};
    bool cancelled = false;

    pthread_mutex_lock(&entry->mutex);
    if (reader->prev)
        reader->prev->next = reader->next;
    else
        entry->readers = reader->next;
    if (reader->next)
        reader->next->prev = reader->prev;
    entry->reader_count--;
    if (!entry->reader_count && entry->state == E_LOADING && (!entry->shared || entry->mode == MODE_STREAM)) {
        entry->cancel = true;
        cancelled = true;
        pthread_cond_signal(&entry->space_available);
    }
    if (entry->mode == MODE_STREAM)
        freed = reclaim_stream_locked(entry);
    pthread_mutex_unlock(&entry->mutex);

    pthread_mutex_lock(&cache->mutex);
    release_buffers_locked(cache, freed);
    if (cancelled && !freed.stream)
        pthread_cond_broadcast(&cache->stream_space_available);
    unref_locked(cache, entry);
    pthread_mutex_unlock(&cache->mutex);
}

void entry_unref(struct cache *cache, struct entry *entry) {
    pthread_mutex_lock(&cache->mutex);
    unref_locked(cache, entry);
    pthread_mutex_unlock(&cache->mutex);
}

int entry_head(struct cache *cache, struct entry *entry, const char **headers_out, size_t *header_length_out,
               int *error_status, const char **error_message) {
    int result = RD_WAIT;

    pthread_mutex_lock(&entry->mutex);
    if (atomic_load(&cache->closing)) {
        result = RD_ABORT;
    } else if (entry->state == E_FAILED) {
        *error_status = entry->error_status;
        *error_message = entry->error_message;
        result = RD_FAILED;
    } else if (entry->headers) {
        *headers_out = entry->headers;
        *header_length_out = entry->header_length;
        result = RD_DATA;
    }
    pthread_mutex_unlock(&entry->mutex);
    return result;
}

int entry_read(struct cache *cache, struct entry *entry, struct reader *reader,
               void *buffer, size_t buffer_capacity, size_t *bytes_read) {
    int result = RD_WAIT;
    struct buffer_bytes freed = {0};

    pthread_mutex_lock(&entry->mutex);
    if (atomic_load(&cache->closing)) {
        result = RD_ABORT;
    } else if (entry->state == E_FAILED) {
        result = RD_FAILED;
    } else if (reader->position < entry->bytes_written) {
        struct chunk *chunk = reader->current_chunk ? reader->current_chunk : entry->first;

        if (reader->chunk_offset == chunk->length) {
            chunk = chunk->next;
            reader->chunk_offset = 0;
        }
        reader->current_chunk = chunk;
        *bytes_read = chunk->length - reader->chunk_offset;
        if (*bytes_read > buffer_capacity)
            *bytes_read = buffer_capacity;
        memcpy(buffer, chunk->data + reader->chunk_offset, *bytes_read);
        reader->chunk_offset += *bytes_read;
        reader->position += *bytes_read;
        if (entry->mode == MODE_STREAM)
            freed = reclaim_stream_locked(entry);
        result = RD_DATA;
    } else if (entry->state == E_READY) {
        result = RD_EOF;
    }
    pthread_mutex_unlock(&entry->mutex);
    release_buffers(cache, freed);
    return result;
}

bool entry_cancelled(struct cache *cache, struct entry *entry) {
    pthread_mutex_lock(&entry->mutex);
    bool cancelled = entry->cancel || atomic_load(&cache->closing);
    pthread_mutex_unlock(&entry->mutex);
    return cancelled;
}

void entry_set_head(struct cache *cache, struct entry *entry, int status, char *headers, size_t header_length,
                    bool has_content_length, uint64_t content_length) {
    pthread_mutex_lock(&entry->mutex);
    if (!entry->shared || status != 200 || (has_content_length && content_length > cache->maximum_capacity)) {
        entry->mode = MODE_STREAM;
        entry->cancel = !entry->reader_count || entry->cancel;
    }
    entry->cache_limit = has_content_length && content_length < cache->maximum_capacity
                             ? (size_t) content_length : cache->maximum_capacity;
    entry->headers = headers;
    entry->header_length = header_length;
    notify_readers(entry);
    pthread_mutex_unlock(&entry->mutex);
}

static struct timespec stream_deadline(void) {
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += UP_TIMEOUT_MS / 1000;
    deadline.tv_nsec += (UP_TIMEOUT_MS % 1000) * 1000000L;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec++;
        deadline.tv_nsec -= 1000000000L;
    }
    return deadline;
}

static size_t stream_room_locked(const struct entry *entry) {
    if (entry->cached_capacity >= STREAM_ENTRY_LIMIT)
        return 0;
    size_t occupied = entry->cached_capacity + entry->cached_blocks * sizeof(struct chunk) + entry->stream_bytes;
    size_t overhead = sizeof(struct chunk);
    return occupied < STREAM_ENTRY_LIMIT - overhead ? STREAM_ENTRY_LIMIT - occupied - overhead : 0;
}

static int reserve_stream(struct cache *cache, struct entry *entry, size_t *requested_bytes,
                          const struct timespec *deadline) {
    int error = 0;

    pthread_mutex_lock(&cache->mutex);
    for (;;) {
        if (entry_cancelled(cache, entry)) {
            pthread_mutex_unlock(&cache->mutex);
            return RD_ABORT;
        }
        size_t available = STREAM_GLOBAL_LIMIT - cache->stream_used;
        if (available > sizeof(struct chunk)) {
            size_t room = available - sizeof(struct chunk);
            if (*requested_bytes > room)
                *requested_bytes = room;
            cache->stream_used += sizeof(struct chunk) + *requested_bytes;
            pthread_mutex_unlock(&cache->mutex);
            return 0;
        }
        if (error) {
            pthread_mutex_unlock(&cache->mutex);
            return error == ETIMEDOUT ? RD_TIMEOUT : RD_FAILED;
        }
        error = pthread_cond_timedwait(&cache->stream_space_available, &cache->mutex, deadline);
    }
}

static int write_stream(struct cache *cache, struct entry *entry, const unsigned char *data, size_t remaining_length) {
    while (remaining_length) {
        struct timespec deadline = stream_deadline();
        int error = 0;

        pthread_mutex_lock(&entry->mutex);
        size_t chunk_length = stream_room_locked(entry);
        while (!chunk_length && !entry->cancel && !atomic_load(&cache->closing) && !error) {
            error = pthread_cond_timedwait(&entry->space_available, &entry->mutex, &deadline);
            chunk_length = stream_room_locked(entry);
        }
        bool cancelled = entry->cancel || atomic_load(&cache->closing);
        pthread_mutex_unlock(&entry->mutex);
        if (cancelled)
            return RD_ABORT;
        if (!chunk_length)
            return error == ETIMEDOUT ? RD_TIMEOUT : RD_FAILED;
        if (chunk_length > STREAM_CHUNK_MAX)
            chunk_length = STREAM_CHUNK_MAX;
        if (chunk_length > remaining_length)
            chunk_length = remaining_length;
        int result = reserve_stream(cache, entry, &chunk_length, &deadline);
        if (result != 0)
            return result;

        size_t bytes = sizeof(struct chunk) + chunk_length;
        struct chunk *chunk = malloc(bytes);
        if (!chunk) {
            release_buffers(cache, (struct buffer_bytes){.stream = bytes});
            return RD_FAILED;
        }
        chunk->next = NULL;
        chunk->length = chunk->capacity = chunk_length;
        memcpy(chunk->data, data, chunk_length);

        pthread_mutex_lock(&entry->mutex);
        cancelled = entry->cancel || atomic_load(&cache->closing);
        if (cancelled || chunk_length > UINT64_MAX - entry->bytes_written) {
            pthread_mutex_unlock(&entry->mutex);
            free(chunk);
            release_buffers(cache, (struct buffer_bytes){.stream = bytes});
            return cancelled ? RD_ABORT : RD_FAILED;
        }
        if (entry->last)
            entry->last->next = chunk;
        else
            entry->first = chunk;
        entry->last = chunk;
        entry->stream_bytes += bytes;
        entry->bytes_written += chunk_length;
        notify_readers(entry);
        pthread_mutex_unlock(&entry->mutex);
        data += chunk_length;
        remaining_length -= chunk_length;
    }
    return 0;
}

static int alloc_chunk(struct cache *cache, size_t chunk_capacity, size_t data_length, struct chunk **chunk_out) {
    pthread_mutex_lock(&cache->mutex);
    if (chunk_capacity > data_length && chunk_capacity > cache->capacity - cache->used)
        chunk_capacity = data_length;
    bool reserved = reserve_locked(cache, chunk_capacity);
    pthread_mutex_unlock(&cache->mutex);

    *chunk_out = NULL;
    if (!reserved)
        return 0;
    struct chunk *chunk = malloc(sizeof *chunk + chunk_capacity);
    if (!chunk) {
        release_buffers(cache, (struct buffer_bytes){.cached = chunk_capacity});
        return RD_FAILED;
    }
    chunk->next = NULL;
    chunk->length = 0;
    chunk->capacity = chunk_capacity;
    *chunk_out = chunk;
    return 0;
}

int entry_write(struct cache *cache, struct entry *entry, const unsigned char *data, size_t remaining_length) {
    pthread_mutex_lock(&entry->mutex);
    if (atomic_load(&cache->closing) || entry->cancel) {
        pthread_mutex_unlock(&entry->mutex);
        return RD_ABORT;
    }
    uint64_t initial_bytes_written = entry->bytes_written;
    while (remaining_length && entry->mode == MODE_CACHE) {
        struct chunk *chunk = entry->last;
        size_t space = chunk ? chunk->capacity - chunk->length : 0;
        if (!space) {
            size_t chunk_capacity = entry->cache_limit - entry->cached_capacity;
            if (!chunk_capacity)
                break;
            if (chunk_capacity > CHUNK_MAX)
                chunk_capacity = CHUNK_MAX;

            if (entry->bytes_written > initial_bytes_written)
                notify_readers(entry);
            pthread_mutex_unlock(&entry->mutex);
            int result = alloc_chunk(cache, chunk_capacity, remaining_length, &chunk);
            if (result != 0)
                return result;
            pthread_mutex_lock(&entry->mutex);
            if (atomic_load(&cache->closing) || entry->cancel) {
                pthread_mutex_unlock(&entry->mutex);
                if (chunk) {
                    size_t bytes = chunk->capacity;
                    free(chunk);
                    release_buffers(cache, (struct buffer_bytes){.cached = bytes});
                }
                return RD_ABORT;
            }
            if (!chunk)
                break;
            if (entry->last)
                entry->last->next = chunk;
            else
                entry->first = chunk;
            entry->last = chunk;
            entry->cached_capacity += chunk->capacity;
            entry->cached_blocks++;
            space = chunk->capacity;
        }
        size_t bytes_copied = space < remaining_length ? space : remaining_length;
        memcpy(chunk->data + chunk->length, data, bytes_copied);
        chunk->length += bytes_copied;
        entry->bytes_written += bytes_copied;
        data += bytes_copied;
        remaining_length -= bytes_copied;
    }
    if (!remaining_length) {
        notify_readers(entry);
        pthread_mutex_unlock(&entry->mutex);
        return 0;
    }
    struct buffer_bytes freed = {0};
    if (entry->mode == MODE_CACHE) {
        entry->mode = MODE_STREAM;
        entry->cached_data_end = entry->bytes_written;
        entry->cancel = !entry->reader_count;
        freed = reclaim_stream_locked(entry);
        notify_readers(entry);
    }
    pthread_mutex_unlock(&entry->mutex);
    release_buffers(cache, freed);
    return write_stream(cache, entry, data, remaining_length);
}

void entry_complete(struct cache *cache, struct entry *entry) {
    pthread_mutex_lock(&cache->mutex);
    pthread_mutex_lock(&entry->mutex);
    entry->state = E_READY;
    if (entry->mode == MODE_CACHE) {
        entry->expires = now_ms() + cache->ttl_ms;
        lru_push_front(cache, entry);
    } else {
        unmap_locked(cache, entry);
    }
    if (entry->mode == MODE_CACHE && cache->used > cache->capacity - cache->capacity / 10) {
        cache->need_gc = true;
        pthread_cond_signal(&cache->cleanup_requested);
    }
    pthread_mutex_unlock(&cache->mutex);
    notify_readers(entry);
    pthread_mutex_unlock(&entry->mutex);
}

void entry_fail(struct cache *cache, struct entry *entry, int status, const char *message) {
    pthread_mutex_lock(&cache->mutex);
    pthread_mutex_lock(&entry->mutex);
    entry->state = E_FAILED;
    entry->error_status = status;
    entry->error_message = message;
    unmap_locked(cache, entry);
    pthread_mutex_unlock(&cache->mutex);
    notify_readers(entry);
    pthread_mutex_unlock(&entry->mutex);
}
