#ifndef CONFIG_H
#define CONFIG_H
#include <stddef.h>
#include "log.h"

struct config {
    int port;
    int client_threads;
    int server_threads;
    int backlog;
    size_t cache_init;
    size_t cache_max;
    int cache_ttl;
    log_level_t level;
};

int config_parse(int argc, char **argv, struct config *settings);

#endif
