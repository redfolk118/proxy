#ifndef FETCH_H
#define FETCH_H
#include <stdio.h>
#include "cache.h"

struct fetch_task {
    struct cache *cache;
    struct entry *e;
    char *host, *port, *req;
    size_t req_len;
    FILE *body;
    bool head_only;
};

void fetch_task_free(struct fetch_task *t);

void fetch_run(void *arg);

void fetch_drop(void *arg);

#endif
