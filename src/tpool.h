#ifndef TPOOL_H
#define TPOOL_H
#include <stddef.h>

struct tpool;

typedef void (*task_fn)(void *arg);

struct tpool *tpool_create(const char *name, int nthreads, size_t queue_cap, task_fn run, task_fn drop);

int tpool_submit(struct tpool *p, void *arg);

void tpool_shutdown(struct tpool *p);

void tpool_destroy(struct tpool *p);

#endif
