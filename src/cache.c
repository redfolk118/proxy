#define _GNU_SOURCE
#include "cache.h"

#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "log.h"
#include "net.h"

#define NBUCKETS 4096
#define CHUNK_MAX 16384

struct chunk {
    struct chunk *next;
    size_t len, cap;
    unsigned char data[];
};

enum estate { E_LOADING, E_READY, E_FAILED };

struct entry {
    char *key;
    size_t hash;
    bool shared;
    struct entry *hnext, *lru_prev, *lru_next, *all_prev, *all_next, *gc_next;
    bool in_map, in_lru;
    int refs;
    int64_t expires;
    pthread_mutex_t mtx;
    enum estate state;
    bool keep, cancel;
    FILE *spool;
    char *head;
    size_t head_len;
    int err_status;
    const char *err_msg;
    struct chunk *first, *last;
    size_t accounted, limit;
    uint64_t total;
    struct reader *readers;
    size_t nreaders;
};

struct retired_entries {
    struct entry *head;
    size_t bytes;
};

struct cache {
    pthread_mutex_t mtx;
    pthread_cond_t gc_cv, done_cv;
    struct entry **buckets;
    struct entry *lru_head, *lru_tail, *all;
    struct retired_entries retired;
    size_t used, capacity;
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
    c->retired.bytes += e->accounted;
    pthread_cond_signal(&c->gc_cv);
}

static void destroy_entry(struct entry *e) {
    free_chunks(e->first);
    if (e->spool)
        fclose(e->spool);
    free(e->head);
    free(e->key);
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

static struct entry *entry_new(const char *key, bool shared, int *mutex_error) {
    struct entry *e = calloc(1, sizeof *e);
    if (!e)
        return NULL;
    e->key = strdup(key);
    if (!e->key) {
        free(e);
        return NULL;
    }
    *mutex_error = pthread_mutex_init(&e->mtx, NULL);
    if (*mutex_error) {
        free(e->key);
        free(e);
        return NULL;
    }
    e->hash = hash_key(key);
    e->shared = shared;
    return e;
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
    size_t remaining = c->used - c->retired.bytes;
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
        c->retired = (struct retired_entries) {0};
        pthread_mutex_unlock(&c->mtx);

        destroy_retired(batch.head);

        pthread_mutex_lock(&c->mtx);
        c->used -= batch.bytes;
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
    pthread_mutex_destroy(&c->mtx);
    free(c->buckets);
    free(c);
}

const char *entry_key(const struct entry *e) { return e->key; }

static void notify_readers(struct entry *e) {
    for (struct reader *r = e->readers; r; r = r->next)
        net_notify(r->wake_fd);
}

struct entry *cache_acquire(struct cache *c, const char *key, bool shared, int wake_fd,
                            struct reader *rd, bool *created) {
    struct entry *e;
    int mutex_error = 0;

    *created = false;
    pthread_mutex_lock(&c->mtx);
    e = shared ? find_locked(c, key) : NULL;
    if (e && e->in_lru && now_ms() >= e->expires) {
        unmap_locked(c, e);
        if (e->refs == 0)
            retire_locked(c, e);
        e = NULL;
    }
    if (!e) {
        e = entry_new(key, shared, &mutex_error);
        if (!e) {
            pthread_mutex_unlock(&c->mtx);
            if (mutex_error) {
                char eb[64];
                log_msg(LL_ERROR, "cache entry: pthread_mutex_init failed: %s",
                        log_errstr(mutex_error, eb, sizeof eb));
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
    }
    e->refs++;
    if (e->in_lru) {
        lru_unlink(c, e);
        lru_push_front(c, e);
    }
    pthread_mutex_unlock(&c->mtx);

    pthread_mutex_lock(&e->mtx);
    memset(rd, 0, sizeof *rd);
    rd->wake_fd = wake_fd;
    rd->next = e->readers;
    if (e->readers)
        e->readers->prev = rd;
    e->readers = rd;
    e->nreaders++;
    pthread_mutex_unlock(&e->mtx);
    return e;
}

void cache_release(struct cache *c, struct entry *e, struct reader *rd) {
    pthread_mutex_lock(&e->mtx);
    if (rd->prev)
        rd->prev->next = rd->next;
    else
        e->readers = rd->next;
    if (rd->next)
        rd->next->prev = rd->prev;
    e->nreaders--;
    if (!e->nreaders && e->state == E_LOADING && !e->shared)
        e->cancel = true;
    pthread_mutex_unlock(&e->mtx);
    entry_unref(c, e);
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
    int fd = -1;
    size_t want = 0;

    pthread_mutex_lock(&e->mtx);
    if (atomic_load(&c->closing)) {
        rc = RD_ABORT;
    } else if (e->state == E_FAILED) {
        rc = RD_FAILED;
    } else if (rd->pos < e->total && e->spool) {
        uint64_t remaining = e->total - rd->pos;
        want = remaining < cap ? (size_t) remaining : cap;
        fd = fileno(e->spool);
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
        rc = RD_DATA;
    } else if (e->state == E_READY) {
        rc = RD_EOF;
    }
    pthread_mutex_unlock(&e->mtx);

    if (fd >= 0) {
        ssize_t got;
        do {
            got = pread(fd, buf, want, (off_t) rd->pos);
        } while (got < 0 && errno == EINTR);
        if (got <= 0)
            return RD_FAILED;
        rd->pos += (size_t) got;
        *n = (size_t) got;
        rc = RD_DATA;
    }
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
    e->keep = e->shared && status == 200 && (!has_cl || cl <= c->max);
    e->limit = has_cl && cl < c->max ? (size_t) cl : c->max;
    e->head = head;
    e->head_len = len;
    notify_readers(e);
    pthread_mutex_unlock(&e->mtx);
}

static int spool_write(int fd, const unsigned char *data, size_t len, uint64_t off) {
    while (len) {
        ssize_t n = pwrite(fd, data, len, (off_t) off);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            return -1;
        data += n;
        len -= (size_t) n;
        off += (size_t) n;
    }
    return 0;
}

static FILE *make_spool(const struct chunk *first) {
    FILE *file = tmpfile();
    uint64_t off = 0;

    if (!file)
        return NULL;
    for (const struct chunk *ch = first; ch; ch = ch->next) {
        if (spool_write(fileno(file), ch->data, ch->len, off) < 0) {
            fclose(file);
            return NULL;
        }
        off += ch->len;
    }
    return file;
}

static void release_memory(struct cache *c, size_t bytes) {
    pthread_mutex_lock(&c->mtx);
    c->used -= bytes;
    pthread_mutex_unlock(&c->mtx);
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
        release_memory(c, want);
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
    while (len && e->keep) {
        struct chunk *ch = e->last;
        size_t space = ch ? ch->cap - ch->len : 0;
        if (!space) {
            size_t want = e->limit - e->accounted;
            if (!want) {
                e->keep = false;
                break;
            }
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
                    release_memory(c, bytes);
                }
                return RD_ABORT;
            }
            if (!ch) {
                e->keep = false;
                break;
            }
            if (e->last)
                e->last->next = ch;
            else
                e->first = ch;
            e->last = ch;
            e->accounted += ch->cap;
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
    FILE *file = e->spool;
    uint64_t off = e->total;
    bool new_file = !file;
    struct chunk *chunks = new_file ? e->first : NULL;
    if (new_file && off)
        notify_readers(e);
    pthread_mutex_unlock(&e->mtx);
    if (off > INT64_MAX || len > (uint64_t) INT64_MAX - off)
        return RD_FAILED;
    if (new_file)
        file = make_spool(chunks);
    if (!file || spool_write(fileno(file), data, len, off) < 0) {
        if (file && new_file)
            fclose(file);
        return RD_FAILED;
    }

    size_t bytes = 0;
    pthread_mutex_lock(&e->mtx);
    if (new_file) {
        e->spool = file;
        for (struct reader *r = e->readers; r; r = r->next)
            r->cur = NULL;
        e->first = e->last = NULL;
        bytes = e->accounted;
        e->accounted = 0;
    }
    e->total += len;
    notify_readers(e);
    pthread_mutex_unlock(&e->mtx);
    if (chunks) {
        free_chunks(chunks);
        release_memory(c, bytes);
    }
    return 0;
}

void entry_complete(struct cache *c, struct entry *e) {
    pthread_mutex_lock(&c->mtx);
    pthread_mutex_lock(&e->mtx);
    e->state = E_READY;
    if (e->keep) {
        e->expires = now_ms() + c->ttl_ms;
        lru_push_front(c, e);
    } else {
        unmap_locked(c, e);
    }
    if (e->keep && c->used > c->capacity - c->capacity / 10) {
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
