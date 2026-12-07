#define _GNU_SOURCE
#include "tpool.h"

#include <pthread.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>

#include "log.h"

struct tpool {
    pthread_mutex_t mutex;
    pthread_cond_t task_available;
    pthread_t *threads;
    int started_threads;
    void **queue;
    size_t queue_capacity, head, count;
    bool stop;
    task_fn run, drop;
};

static void *worker(void *argument) {
    struct tpool *pool = argument;

    for (;;) {
        void *task;
        pthread_mutex_lock(&pool->mutex);
        while (!pool->stop && pool->count == 0)
            pthread_cond_wait(&pool->task_available, &pool->mutex);
        if (pool->stop) {
            pthread_mutex_unlock(&pool->mutex);
            return NULL;
        }
        task = pool->queue[pool->head];
        pool->head = (pool->head + 1) % pool->queue_capacity;
        pool->count--;
        pthread_mutex_unlock(&pool->mutex);
        pool->run(task);
    }
}

struct tpool *tpool_create(const char *name, int thread_count, size_t queue_capacity, task_fn run, task_fn drop) {
    struct tpool *pool = calloc(1, sizeof *pool);
    int thread_error;

    if (!pool)
        return NULL;
    pool->queue = calloc(queue_capacity, sizeof *pool->queue);
    pool->threads = calloc((size_t) thread_count, sizeof *pool->threads);
    pool->queue_capacity = queue_capacity;
    pool->run = run;
    pool->drop = drop;
    if (!pool->queue || !pool->threads || pthread_mutex_init(&pool->mutex, NULL) != 0) {
        free(pool->queue);
        free(pool->threads);
        free(pool);
        return NULL;
    }
    if (pthread_cond_init(&pool->task_available, NULL) != 0) {
        pthread_mutex_destroy(&pool->mutex);
        free(pool->queue);
        free(pool->threads);
        free(pool);
        return NULL;
    }
    for (int i = 0; i < thread_count; i++) {
        thread_error = pthread_create(&pool->threads[i], NULL, worker, pool);
        if (thread_error) {
            char error_buffer[64];
            log_msg(LL_ERROR, "pool %s: pthread_create failed: %s", name,
                    log_errstr(thread_error, error_buffer, sizeof error_buffer));
            tpool_shutdown(pool);
            tpool_destroy(pool);
            return NULL;
        }
        pool->started_threads++;
    }
    return pool;
}

int tpool_submit(struct tpool *pool, void *task) {
    int result = 0;

    pthread_mutex_lock(&pool->mutex);
    if (pool->stop) {
        result = -2;
    } else if (pool->count == pool->queue_capacity) {
        result = -1;
    } else {
        pool->queue[(pool->head + pool->count) % pool->queue_capacity] = task;
        pool->count++;
        pthread_cond_signal(&pool->task_available);
    }
    pthread_mutex_unlock(&pool->mutex);
    return result;
}

void tpool_shutdown(struct tpool *pool) {
    pthread_mutex_lock(&pool->mutex);
    pool->stop = true;
    pthread_cond_broadcast(&pool->task_available);
    while (pool->count > 0) {
        void *task = pool->queue[pool->head];
        pool->head = (pool->head + 1) % pool->queue_capacity;
        pool->count--;
        pthread_mutex_unlock(&pool->mutex);
        pool->drop(task);
        pthread_mutex_lock(&pool->mutex);
    }
    pthread_mutex_unlock(&pool->mutex);
}

void tpool_destroy(struct tpool *pool) {
    for (int i = 0; i < pool->started_threads; i++)
        pthread_join(pool->threads[i], NULL);
    pthread_cond_destroy(&pool->task_available);
    pthread_mutex_destroy(&pool->mutex);
    free(pool->threads);
    free(pool->queue);
    free(pool);
}
