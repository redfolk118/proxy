#ifndef FETCH_H
#define FETCH_H
#include <stdio.h>
#include "cache.h"

struct fetch_task {
    struct cache *cache;
    struct entry *entry;
    char *host, *port, *request;
    size_t request_length;
    FILE *body;
    bool head_only;
};

void fetch_task_free(struct fetch_task *task);

void fetch_run(void *argument);

void fetch_drop(void *argument);

#endif
