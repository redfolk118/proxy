#ifndef SESSION_H
#define SESSION_H
#include "cache.h"
#include "tpool.h"

struct session_pool;

struct session_pool *session_pool_create(int threads, size_t backlog, struct cache *cache,
                                         struct tpool *fetch_pool);

int session_pool_submit(struct session_pool *pool, int client_fd);

void session_pool_destroy(struct session_pool *pool);

#endif
