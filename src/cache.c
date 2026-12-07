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
    size_t len, cap;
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
    struct entry *hnext, *lru_prev, *lru_next, *all_prev, *all_next, *gc_next;
    bool in_map, in_lru;
    int refs;
    int64_t expires;
    pthread_mutex_t mtx;
    pthread_cond_t space_cv;
    enum estate state;
    enum entry_mode mode;
    bool cancel;
    char *head;
    size_t head_len;
    int err_status;
    const char *err_msg;
    struct chunk *first, *last;
    size_t accounted, cached_blocks, stream_bytes, limit;
    uint64_t base, cached_end, total;
    struct reader *readers;
    size_t nreaders;
};

struct retired_entries {
    struct entry *head;
    struct buffer_bytes bytes;
};

struct cache {
    pthread_mutex_t mtx;
    pthread_cond_t gc_cv, done_cv, stream_cv;
    struct entry **buckets;
    struct entry *lru_head, *lru_tail, *all;
    struct retired_entries retired;
    size_t used, capacity, stream_used;
    bool need_gc;
    size_t gc_request;
    uint64_t gc_started, gc_done;
    atomic_bool closing;
    size_t max;
    int64_t ttl_ms;
    pthread_t mgr;
    bool mgr_started;
};

static int64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t) ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static size_t hash_key(const char *s) {
    size_t h = 1469598103934665603ULL;
    for (; *s; s++)
        h = (h ^ (unsigned char) *s) * 1099511628211ULL;
    return h;
}

static void lru_push_front(struct cache *c, struct entry *e) {
    e->lru_prev = NULL;
    e->lru_next = c->lru_head;
    if (c->lru_head)
        c->lru_head->lru_prev = e;
    c->lru_head = e;
    if (!c->lru_tail)
        c->lru_tail = e;
    e->in_lru = true;
}

static void lru_unlink(struct cache *c, struct entry *e) {
    if (!e->in_lru)
        return;
    if (e->lru_prev)
        e->lru_prev->lru_next = e->lru_next;
    else
        c->lru_head = e->lru_next;
    if (e->lru_next)
        e->lru_next->lru_prev = e->lru_prev;
    else
        c->lru_tail = e->lru_prev;
    e->lru_prev = e->lru_next = NULL;
    e->in_lru = false;
}

static struct entry *find_locked(struct cache *c, const char *key) {
    struct entry *e = c->buckets[hash_key(key) % NBUCKETS];
    while (e && strcmp(e->key, key) != 0)
        e = e->hnext;
    return e;
}

static void unmap_locked(struct cache *c, struct entry *e) {
    struct entry **pp;
    if (!e->in_map)
        return;
    pp = &c->buckets[e->hash % NBUCKETS];
    while (*pp && *pp != e)
        pp = &(*pp)->hnext;
    if (*pp)
        *pp = e->hnext;
    e->hnext = NULL;
    e->in_map = false;
    lru_unlink(c, e);
}

static void free_chunks(struct chunk *ch) {
    while (ch) {
        struct chunk *n = ch->next;
        free(ch);
        ch = n;
    }
}

static void retire_locked(struct cache *c, struct entry *e) {
    if (e->all_prev)
        e->all_prev->all_next = e->all_next;
    else
        c->all = e->all_next;
    if (e->all_next)
        e->all_next->all_prev = e->all_prev;
    e->gc_next = c->retired.head;
    c->retired.head = e;
    c->retired.bytes.cached += e->accounted;
    c->retired.bytes.stream += e->stream_bytes;
    pthread_cond_signal(&c->gc_cv);
}

static void destroy_entry(struct entry *e) {
    free_chunks(e->first);
    free(e->head);
    free(e->key);
    pthread_cond_destroy(&e->space_cv);
    pthread_mutex_destroy(&e->mtx);
    free(e);
}

static void destroy_retired(struct entry *e) {
    while (e) {
        struct entry *next = e->gc_next;
        destroy_entry(e);
        e = next;
    }
}

static void unref_locked(struct cache *c, struct entry *e) {
    if (--e->refs == 0 && !e->in_map)
        retire_locked(c, e);
}

static struct entry *entry_new(const char *key, bool shared, int *sync_error) {
    struct entry *e = calloc(1, sizeof *e);
    if (!e)
        return NULL;
    e->key = strdup(key);
    if (!e->key) {
        free(e);
        return NULL;
    }
    *sync_error = pthread_mutex_init(&e->mtx, NULL);
    if (!*sync_error) {
        *sync_error = pthread_cond_init(&e->space_cv, NULL);
        if (!*sync_error) {
            e->hash = hash_key(key);
            e->shared = shared;
            return e;
        }
        pthread_mutex_destroy(&e->mtx);
    }
    free(e->key);
    free(e);
    return NULL;
}

static size_t gc_pass_locked(struct cache *c) {
    int64_t now = now_ms();
    size_t evicted = 0;

    for (struct entry *e = c->lru_tail; e;) {
        struct entry *prev = e->lru_prev;
        if (e->expires <= now) {
            unmap_locked(c, e);
            if (e->refs == 0)
                retire_locked(c, e);
        }
        e = prev;
    }
    size_t remaining = c->used - c->retired.bytes.cached;
    while (c->capacity < c->max && c->gc_request > c->capacity - remaining)
        c->capacity = c->capacity > c->max / 2 ? c->max : c->capacity * 2;
    for (struct entry *e = c->lru_tail;
         e && (c->gc_request > c->capacity - remaining ||
               remaining > c->capacity - c->capacity / 4);) {
        struct entry *prev = e->lru_prev;
        if (e->refs == 0) {
            unmap_locked(c, e);
            remaining -= e->accounted;
            retire_locked(c, e);
            evicted++;
        }
        e = prev;
    }
    c->gc_request = 0;
    return evicted;
}

static void release_buffers_locked(struct cache *c, struct buffer_bytes bytes) {
    c->used -= bytes.cached;
    c->stream_used -= bytes.stream;
    if (bytes.stream)
        pthread_cond_broadcast(&c->stream_cv);
}

static void *mgr_main(void *arg) {
    struct cache *c = arg;

    pthread_mutex_lock(&c->mtx);
    for (;;) {
        while (!c->need_gc && !c->retired.head && !atomic_load(&c->closing))
            pthread_cond_wait(&c->gc_cv, &c->mtx);
        if (atomic_load(&c->closing))
            break;
        size_t evicted = c->need_gc ? gc_pass_locked(c) : 0;
        c->need_gc = false;
        uint64_t gen = ++c->gc_started;
        struct retired_entries batch = c->retired;
        c->retired = (struct retired_entries){0};
        pthread_mutex_unlock(&c->mtx);

        destroy_retired(batch.head);

        pthread_mutex_lock(&c->mtx);
        release_buffers_locked(c, batch.bytes);
        c->gc_done = gen;
        size_t used = c->used, capacity = c->capacity;
        pthread_cond_broadcast(&c->done_cv);
        pthread_mutex_unlock(&c->mtx);
        if (evicted)
            log_msg(LL_NOTICE, "cache: evicted %zu LRU entries, used %zu of %zu", evicted, used, capacity);
        pthread_mutex_lock(&c->mtx);
    }
    pthread_mutex_unlock(&c->mtx);
    return NULL;
}

static bool reserve_locked(struct cache *c, size_t n) {
    if (atomic_load(&c->closing))
        return false;
    if (n <= c->capacity - c->used) {
        c->used += n;
        return true;
    }
    c->need_gc = true;
    if (n > c->gc_request)
        c->gc_request = n;
    pthread_cond_signal(&c->gc_cv);
    uint64_t gen = c->gc_started + 1;
    while (c->gc_done < gen && !atomic_load(&c->closing))
        pthread_cond_wait(&c->done_cv, &c->mtx);
    if (!atomic_load(&c->closing) && n <= c->capacity - c->used) {
        c->used += n;
        return true;
    }
    return false;
}

struct cache *cache_create(size_t init, size_t max, int ttl_sec) {
    struct cache *c = calloc(1, sizeof *c);
    int err;

    if (!c)
        return NULL;
    atomic_init(&c->closing, false);
    c->buckets = calloc(NBUCKETS, sizeof *c->buckets);
    if (!c->buckets || pthread_mutex_init(&c->mtx, NULL) != 0) {
        free(c->buckets);
        free(c);
        return NULL;
    }
    if (pthread_cond_init(&c->gc_cv, NULL) != 0)
        goto mutex_only;
    if (pthread_cond_init(&c->done_cv, NULL) != 0) {
        pthread_cond_destroy(&c->gc_cv);
        goto mutex_only;
    }
    if (pthread_cond_init(&c->stream_cv, NULL) != 0) {
        pthread_cond_destroy(&c->done_cv);
        pthread_cond_destroy(&c->gc_cv);
        goto mutex_only;
    }
    c->max = max;
    c->capacity = init > max ? max : init;
    c->ttl_ms = (int64_t) ttl_sec * 1000;
    err = pthread_create(&c->mgr, NULL, mgr_main, c);
    if (err) {
        char eb[64];
        log_msg(LL_ERROR, "cache manager: pthread_create failed: %s", log_errstr(err, eb, sizeof eb));
        cache_destroy(c);
        return NULL;
    }
    c->mgr_started = true;
    return c;

mutex_only:
    pthread_mutex_destroy(&c->mtx);
    free(c->buckets);
    free(c);
    return NULL;
}

void cache_shutdown(struct cache *c) {
    pthread_mutex_lock(&c->mtx);
    atomic_store(&c->closing, true);
    pthread_cond_broadcast(&c->gc_cv);
    pthread_cond_broadcast(&c->done_cv);
    pthread_cond_broadcast(&c->stream_cv);
    for (struct entry *e = c->all; e; e = e->all_next) {
        pthread_mutex_lock(&e->mtx);
        e->cancel = true;
        pthread_cond_broadcast(&e->space_cv);
        pthread_mutex_unlock(&e->mtx);
    }
    pthread_mutex_unlock(&c->mtx);
}

void cache_destroy(struct cache *c) {
    if (c->mgr_started) {
        cache_shutdown(c);
        pthread_join(c->mgr, NULL);
    }
    destroy_retired(c->retired.head);
    while (c->all) {
        struct entry *e = c->all;
        c->all = e->all_next;
        unmap_locked(c, e);
        destroy_entry(e);
    }
    pthread_cond_destroy(&c->gc_cv);
    pthread_cond_destroy(&c->done_cv);
    pthread_cond_destroy(&c->stream_cv);
    pthread_mutex_destroy(&c->mtx);
    free(c->buckets);
    free(c);
}

const char *entry_key(const struct entry *e) { return e->key; }

static void notify_readers(struct entry *e) {
    for (struct reader *r = e->readers; r; r = r->next)
        net_notify(r->wake_fd);
}

static struct buffer_bytes reclaim_stream_locked(struct entry *e) {
    struct buffer_bytes freed = {0};
    uint64_t consumed = e->total;

    for (struct reader *r = e->readers; r; r = r->next)
        if (r->pos < consumed)
            consumed = r->pos;

    uint64_t previous_base = e->base;
    while (e->first && e->first->len <= consumed - e->base) {
        struct chunk *ch = e->first;
        if (e->base < e->cached_end) {
            freed.cached += ch->cap;
            e->cached_blocks--;
        } else {
            freed.stream += sizeof *ch + ch->cap;
        }
        e->base += ch->len;
        e->first = ch->next;
        free(ch);
    }
    if (e->base != previous_base) {
        for (struct reader *r = e->readers; r; r = r->next) {
            if (r->pos == e->base) {
                r->cur = NULL;
                r->off = 0;
            }
        }
        if (!e->first)
            e->last = NULL;
        e->accounted -= freed.cached;
        e->stream_bytes -= freed.stream;
        pthread_cond_signal(&e->space_cv);
    }
    return freed;
}

static void release_buffers(struct cache *c, struct buffer_bytes bytes) {
    if (bytes.cached || bytes.stream) {
        pthread_mutex_lock(&c->mtx);
        release_buffers_locked(c, bytes);
        pthread_mutex_unlock(&c->mtx);
    }
}

struct entry *cache_acquire(struct cache *c, const char *key, bool shared, int wake_fd,
                            struct reader *rd, bool *created) {
    struct entry *e;
    int sync_error = 0;

    *created = false;
    pthread_mutex_lock(&c->mtx);
    e = shared ? find_locked(c, key) : NULL;
    if (e && e->in_lru && now_ms() >= e->expires) {
        unmap_locked(c, e);
        if (e->refs == 0)
            retire_locked(c, e);
        e = NULL;
    }
    if (e) {
        pthread_mutex_lock(&e->mtx);
        if (e->mode == MODE_STREAM && (e->base || e->cancel)) {
            unmap_locked(c, e);
            pthread_mutex_unlock(&e->mtx);
            if (e->refs == 0)
                retire_locked(c, e);
            e = NULL;
        }
    }
    if (!e) {
        e = entry_new(key, shared, &sync_error);
        if (!e) {
            pthread_mutex_unlock(&c->mtx);
            if (sync_error) {
                char eb[64];
                log_msg(LL_ERROR, "cache entry: synchronization initialization failed: %s",
                        log_errstr(sync_error, eb, sizeof eb));
            }
            return NULL;
        }
        e->all_next = c->all;
        if (c->all)
            c->all->all_prev = e;
        c->all = e;
        e->refs = 1;
        e->in_map = shared;
        if (shared) {
            e->hnext = c->buckets[e->hash % NBUCKETS];
            c->buckets[e->hash % NBUCKETS] = e;
        }
        *created = true;
        pthread_mutex_lock(&e->mtx);
    }
    e->refs++;
    if (e->in_lru) {
        lru_unlink(c, e);
        lru_push_front(c, e);
    }
    memset(rd, 0, sizeof *rd);
    rd->wake_fd = wake_fd;
    rd->next = e->readers;
    if (e->readers)
        e->readers->prev = rd;
    e->readers = rd;
    e->nreaders++;
    pthread_mutex_unlock(&e->mtx);
    pthread_mutex_unlock(&c->mtx);
    return e;
}

void cache_release(struct cache *c, struct entry *e, struct reader *rd) {
    struct buffer_bytes freed = {0};
    bool cancelled = false;

    pthread_mutex_lock(&e->mtx);
    if (rd->prev)
        rd->prev->next = rd->next;
    else
        e->readers = rd->next;
    if (rd->next)
        rd->next->prev = rd->prev;
    e->nreaders--;
    if (!e->nreaders && e->state == E_LOADING && (!e->shared || e->mode == MODE_STREAM)) {
        e->cancel = true;
        cancelled = true;
        pthread_cond_signal(&e->space_cv);
    }
    if (e->mode == MODE_STREAM)
        freed = reclaim_stream_locked(e);
    pthread_mutex_unlock(&e->mtx);

    pthread_mutex_lock(&c->mtx);
    release_buffers_locked(c, freed);
    if (cancelled && !freed.stream)
        pthread_cond_broadcast(&c->stream_cv);
    unref_locked(c, e);
    pthread_mutex_unlock(&c->mtx);
}

void entry_unref(struct cache *c, struct entry *e) {
    pthread_mutex_lock(&c->mtx);
    unref_locked(c, e);
    pthread_mutex_unlock(&c->mtx);
}

int entry_head(struct cache *c, struct entry *e, const char **head, size_t *len,
               int *err_status, const char **err_msg) {
    int rc = RD_WAIT;

    pthread_mutex_lock(&e->mtx);
    if (atomic_load(&c->closing)) {
        rc = RD_ABORT;
    } else if (e->state == E_FAILED) {
        *err_status = e->err_status;
        *err_msg = e->err_msg;
        rc = RD_FAILED;
    } else if (e->head) {
        *head = e->head;
        *len = e->head_len;
        rc = RD_DATA;
    }
    pthread_mutex_unlock(&e->mtx);
    return rc;
}

int entry_read(struct cache *c, struct entry *e, struct reader *rd, void *buf, size_t cap, size_t *n) {
    int rc = RD_WAIT;
    struct buffer_bytes freed = {0};

    pthread_mutex_lock(&e->mtx);
    if (atomic_load(&c->closing)) {
        rc = RD_ABORT;
    } else if (e->state == E_FAILED) {
        rc = RD_FAILED;
    } else if (rd->pos < e->total) {
        struct chunk *ch = rd->cur ? rd->cur : e->first;

        if (rd->off == ch->len) {
            ch = ch->next;
            rd->off = 0;
        }
        rd->cur = ch;
        *n = ch->len - rd->off;
        if (*n > cap)
            *n = cap;
        memcpy(buf, ch->data + rd->off, *n);
        rd->off += *n;
        rd->pos += *n;
        if (e->mode == MODE_STREAM)
            freed = reclaim_stream_locked(e);
        rc = RD_DATA;
    } else if (e->state == E_READY) {
        rc = RD_EOF;
    }
    pthread_mutex_unlock(&e->mtx);
    release_buffers(c, freed);
    return rc;
}

bool entry_cancelled(struct cache *c, struct entry *e) {
    pthread_mutex_lock(&e->mtx);
    bool cancelled = e->cancel || atomic_load(&c->closing);
    pthread_mutex_unlock(&e->mtx);
    return cancelled;
}

void entry_set_head(struct cache *c, struct entry *e, int status, char *head, size_t len,
                    bool has_cl, uint64_t cl) {
    pthread_mutex_lock(&e->mtx);
    if (!e->shared || status != 200 || (has_cl && cl > c->max)) {
        e->mode = MODE_STREAM;
        e->cancel = !e->nreaders || e->cancel;
    }
    e->limit = has_cl && cl < c->max ? (size_t) cl : c->max;
    e->head = head;
    e->head_len = len;
    notify_readers(e);
    pthread_mutex_unlock(&e->mtx);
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

static size_t stream_room_locked(const struct entry *e) {
    if (e->accounted >= STREAM_ENTRY_LIMIT)
        return 0;
    size_t occupied = e->accounted + e->cached_blocks * sizeof(struct chunk) + e->stream_bytes;
    size_t overhead = sizeof(struct chunk);
    return occupied < STREAM_ENTRY_LIMIT - overhead ? STREAM_ENTRY_LIMIT - occupied - overhead : 0;
}

static int reserve_stream(struct cache *c, struct entry *e, size_t *want,
                          const struct timespec *deadline) {
    int error = 0;

    pthread_mutex_lock(&c->mtx);
    for (;;) {
        if (entry_cancelled(c, e)) {
            pthread_mutex_unlock(&c->mtx);
            return RD_ABORT;
        }
        size_t available = STREAM_GLOBAL_LIMIT - c->stream_used;
        if (available > sizeof(struct chunk)) {
            size_t room = available - sizeof(struct chunk);
            if (*want > room)
                *want = room;
            c->stream_used += sizeof(struct chunk) + *want;
            pthread_mutex_unlock(&c->mtx);
            return 0;
        }
        if (error) {
            pthread_mutex_unlock(&c->mtx);
            return error == ETIMEDOUT ? RD_TIMEOUT : RD_FAILED;
        }
        error = pthread_cond_timedwait(&c->stream_cv, &c->mtx, deadline);
    }
}

static int write_stream(struct cache *c, struct entry *e, const unsigned char *data, size_t len) {
    while (len) {
        struct timespec deadline = stream_deadline();
        int error = 0;

        pthread_mutex_lock(&e->mtx);
        size_t want = stream_room_locked(e);
        while (!want && !e->cancel && !atomic_load(&c->closing) && !error) {
            error = pthread_cond_timedwait(&e->space_cv, &e->mtx, &deadline);
            want = stream_room_locked(e);
        }
        bool cancelled = e->cancel || atomic_load(&c->closing);
        pthread_mutex_unlock(&e->mtx);
        if (cancelled)
            return RD_ABORT;
        if (!want)
            return error == ETIMEDOUT ? RD_TIMEOUT : RD_FAILED;
        if (want > STREAM_CHUNK_MAX)
            want = STREAM_CHUNK_MAX;
        if (want > len)
            want = len;
        int rc = reserve_stream(c, e, &want, &deadline);
        if (rc != 0)
            return rc;

        size_t bytes = sizeof(struct chunk) + want;
        struct chunk *ch = malloc(bytes);
        if (!ch) {
            release_buffers(c, (struct buffer_bytes){.stream = bytes});
            return RD_FAILED;
        }
        ch->next = NULL;
        ch->len = ch->cap = want;
        memcpy(ch->data, data, want);

        pthread_mutex_lock(&e->mtx);
        cancelled = e->cancel || atomic_load(&c->closing);
        if (cancelled || want > UINT64_MAX - e->total) {
            pthread_mutex_unlock(&e->mtx);
            free(ch);
            release_buffers(c, (struct buffer_bytes){.stream = bytes});
            return cancelled ? RD_ABORT : RD_FAILED;
        }
        if (e->last)
            e->last->next = ch;
        else
            e->first = ch;
        e->last = ch;
        e->stream_bytes += bytes;
        e->total += want;
        notify_readers(e);
        pthread_mutex_unlock(&e->mtx);
        data += want;
        len -= want;
    }
    return 0;
}

static int alloc_chunk(struct cache *c, size_t want, size_t len, struct chunk **out) {
    pthread_mutex_lock(&c->mtx);
    if (want > len && want > c->capacity - c->used)
        want = len;
    bool reserved = reserve_locked(c, want);
    pthread_mutex_unlock(&c->mtx);

    *out = NULL;
    if (!reserved)
        return 0;
    struct chunk *ch = malloc(sizeof *ch + want);
    if (!ch) {
        release_buffers(c, (struct buffer_bytes){.cached = want});
        return RD_FAILED;
    }
    ch->next = NULL;
    ch->len = 0;
    ch->cap = want;
    *out = ch;
    return 0;
}

int entry_write(struct cache *c, struct entry *e, const unsigned char *data, size_t len) {
    pthread_mutex_lock(&e->mtx);
    if (atomic_load(&c->closing) || e->cancel) {
        pthread_mutex_unlock(&e->mtx);
        return RD_ABORT;
    }
    uint64_t initial_total = e->total;
    while (len && e->mode == MODE_CACHE) {
        struct chunk *ch = e->last;
        size_t space = ch ? ch->cap - ch->len : 0;
        if (!space) {
            size_t want = e->limit - e->accounted;
            if (!want)
                break;
            if (want > CHUNK_MAX)
                want = CHUNK_MAX;

            if (e->total > initial_total)
                notify_readers(e);
            pthread_mutex_unlock(&e->mtx);
            int rc = alloc_chunk(c, want, len, &ch);
            if (rc != 0)
                return rc;
            pthread_mutex_lock(&e->mtx);
            if (atomic_load(&c->closing) || e->cancel) {
                pthread_mutex_unlock(&e->mtx);
                if (ch) {
                    size_t bytes = ch->cap;
                    free(ch);
                    release_buffers(c, (struct buffer_bytes){.cached = bytes});
                }
                return RD_ABORT;
            }
            if (!ch)
                break;
            if (e->last)
                e->last->next = ch;
            else
                e->first = ch;
            e->last = ch;
            e->accounted += ch->cap;
            e->cached_blocks++;
            space = ch->cap;
        }
        size_t n = space < len ? space : len;
        memcpy(ch->data + ch->len, data, n);
        ch->len += n;
        e->total += n;
        data += n;
        len -= n;
    }
    if (!len) {
        notify_readers(e);
        pthread_mutex_unlock(&e->mtx);
        return 0;
    }
    struct buffer_bytes freed = {0};
    if (e->mode == MODE_CACHE) {
        e->mode = MODE_STREAM;
        e->cached_end = e->total;
        e->cancel = !e->nreaders;
        freed = reclaim_stream_locked(e);
        notify_readers(e);
    }
    pthread_mutex_unlock(&e->mtx);
    release_buffers(c, freed);
    return write_stream(c, e, data, len);
}

void entry_complete(struct cache *c, struct entry *e) {
    pthread_mutex_lock(&c->mtx);
    pthread_mutex_lock(&e->mtx);
    e->state = E_READY;
    if (e->mode == MODE_CACHE) {
        e->expires = now_ms() + c->ttl_ms;
        lru_push_front(c, e);
    } else {
        unmap_locked(c, e);
    }
    if (e->mode == MODE_CACHE && c->used > c->capacity - c->capacity / 10) {
        c->need_gc = true;
        pthread_cond_signal(&c->gc_cv);
    }
    pthread_mutex_unlock(&c->mtx);
    notify_readers(e);
    pthread_mutex_unlock(&e->mtx);
}

void entry_fail(struct cache *c, struct entry *e, int status, const char *msg) {
    pthread_mutex_lock(&c->mtx);
    pthread_mutex_lock(&e->mtx);
    e->state = E_FAILED;
    e->err_status = status;
    e->err_msg = msg;
    unmap_locked(c, e);
    pthread_mutex_unlock(&c->mtx);
    notify_readers(e);
    pthread_mutex_unlock(&e->mtx);
}
