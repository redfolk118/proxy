#ifndef TPOOL_H
#define TPOOL_H
#include <stddef.h>

struct tpool;

typedef void (*task_fn)(void *task);

struct tpool *tpool_create(const char *name, int thread_count, size_t queue_capacity, task_fn run, task_fn drop);

int tpool_submit(struct tpool *pool, void *task);

void tpool_shutdown(struct tpool *pool);

void tpool_destroy(struct tpool *pool);

#endif
