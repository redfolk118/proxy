#define _GNU_SOURCE
#include "tpool.h"

#include <pthread.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>

#include "log.h"

struct tpool {
    pthread_mutex_t mtx;
    pthread_cond_t cv;
    pthread_t *threads;
    int started;
    void **q;
    size_t cap, head, count;
    bool stop;
    task_fn run, drop;
};

static void *worker(void *a) {
    struct tpool *p = a;

    for (;;) {
        void *t;
        pthread_mutex_lock(&p->mtx);
        while (!p->stop && p->count == 0)
            pthread_cond_wait(&p->cv, &p->mtx);
        if (p->stop) {
            pthread_mutex_unlock(&p->mtx);
            return NULL;
        }
        t = p->q[p->head];
        p->head = (p->head + 1) % p->cap;
        p->count--;
        pthread_mutex_unlock(&p->mtx);
        p->run(t);
    }
}

struct tpool *tpool_create(const char *name, int n, size_t cap, task_fn run, task_fn drop) {
    struct tpool *p = calloc(1, sizeof *p);
    int err;

    if (!p)
        return NULL;
    p->q = calloc(cap, sizeof *p->q);
    p->threads = calloc((size_t) n, sizeof *p->threads);
    p->cap = cap;
    p->run = run;
    p->drop = drop;
    if (!p->q || !p->threads || pthread_mutex_init(&p->mtx, NULL) != 0) {
        free(p->q);
        free(p->threads);
        free(p);
        return NULL;
    }
    if (pthread_cond_init(&p->cv, NULL) != 0) {
        pthread_mutex_destroy(&p->mtx);
        free(p->q);
        free(p->threads);
        free(p);
        return NULL;
    }
    for (int i = 0; i < n; i++) {
        err = pthread_create(&p->threads[i], NULL, worker, p);
        if (err) {
            char eb[64];
            log_msg(LL_ERROR, "pool %s: pthread_create failed: %s", name, log_errstr(err, eb, sizeof eb));
            tpool_shutdown(p);
            tpool_destroy(p);
            return NULL;
        }
        p->started++;
    }
    return p;
}

int tpool_submit(struct tpool *p, void *arg) {
    int rc = 0;

    pthread_mutex_lock(&p->mtx);
    if (p->stop) {
        rc = -2;
    } else if (p->count == p->cap) {
        rc = -1;
    } else {
        p->q[(p->head + p->count) % p->cap] = arg;
        p->count++;
        pthread_cond_signal(&p->cv);
    }
    pthread_mutex_unlock(&p->mtx);
    return rc;
}

void tpool_shutdown(struct tpool *p) {
    pthread_mutex_lock(&p->mtx);
    p->stop = true;
    pthread_cond_broadcast(&p->cv);
    while (p->count > 0) {
        void *t = p->q[p->head];
        p->head = (p->head + 1) % p->cap;
        p->count--;
        pthread_mutex_unlock(&p->mtx);
        p->drop(t);
        pthread_mutex_lock(&p->mtx);
    }
    pthread_mutex_unlock(&p->mtx);
}

void tpool_destroy(struct tpool *p) {
    for (int i = 0; i < p->started; i++)
        pthread_join(p->threads[i], NULL);
    pthread_cond_destroy(&p->cv);
    pthread_mutex_destroy(&p->mtx);
    free(p->threads);
    free(p->q);
    free(p);
}
