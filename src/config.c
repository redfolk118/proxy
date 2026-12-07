#define _GNU_SOURCE
#include "config.h"

#include <errno.h>
#include <getopt.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

enum { OPT_CINIT = 256, OPT_CMAX, OPT_CTTL };

static const struct option options[] = {
    {"port", required_argument, 0, 'p'},
    {"max-client-threads", required_argument, 0, 't'},
    {"max-server-threads", required_argument, 0, 's'},
    {"backlog", required_argument, 0, 'b'},
    {"log-level", required_argument, 0, 'l'},
    {"cache-initial-size", required_argument, 0, OPT_CINIT},
    {"cache-max-size", required_argument, 0, OPT_CMAX},
    {"cache-ttl", required_argument, 0, OPT_CTTL},
    {"help", no_argument, 0, 'h'},
    {0, 0, 0, 0}
};

static void usage(FILE *output, const char *program_name) {
    fprintf(output,
            "Usage: %s [options]\n\n"
            "  -p, --port N               listening port (default 8080)\n"
            "  -t, --max-client-threads N client thread pool size (default 4)\n"
            "  -s, --max-server-threads N threads loading data from servers\n"
            "                             (default: same as client threads)\n"
            "  -b, --backlog N            bounded queue of waiting sessions; on overflow\n"
            "                             the client gets 503 (default 128)\n"
            "  -l, --log-level L          ERROR|WARN|NOTICE|LOG|DEBUG (default LOG)\n"
            "      --cache-initial-size S initial cache size, suffixes K/M/G (default 1M)\n"
            "      --cache-max-size S     maximum cache size (default 10M)\n"
            "      --cache-ttl SEC        cache entry lifetime in seconds (default 5)\n"
            "  -h, --help                 this message\n",
            program_name);
}

static int parse_size(const char *text, size_t *out) {
    char *end;
    unsigned long long value, multiplier = 1;

    if (!*text || *text == '-')
        return -1;
    errno = 0;
    value = strtoull(text, &end, 10);
    if (errno || end == text)
        return -1;
    if (*end) {
        switch (*end) {
            case 'k':
            case 'K': multiplier = 1ULL << 10;
                break;
            case 'm':
            case 'M': multiplier = 1ULL << 20;
                break;
            case 'g':
            case 'G': multiplier = 1ULL << 30;
                break;
            default: return -1;
        }
        if (end[1])
            return -1;
    }
    if (value > SIZE_MAX / multiplier)
        return -1;
    *out = (size_t) (value * multiplier);
    return 0;
}

static int parse_int(const char *text, long min, long max, int *out) {
    char *end;
    long value;

    errno = 0;
    value = strtol(text, &end, 10);
    if (errno || end == text || *end || value < min || value > max)
        return -1;
    *out = (int) value;
    return 0;
}

int config_parse(int argc, char **argv, struct config *settings) {
    int option, server_threads_set = 0;

    settings->port = 8080;
    settings->client_threads = 4;
    settings->server_threads = 0;
    settings->backlog = 128;
    settings->cache_init = 1UL << 20;
    settings->cache_max = 10UL << 20;
    settings->cache_ttl = 5;
    settings->level = LL_LOG;

    while ((option = getopt_long(argc, argv, "p:t:s:b:l:h", options, NULL)) != -1) {
        int parse_result = 0;
        switch (option) {
            case 'p': parse_result = parse_int(optarg, 1, 65535, &settings->port);
                break;
            case 't': parse_result = parse_int(optarg, 1, 4096, &settings->client_threads);
                break;
            case 's': parse_result = parse_int(optarg, 1, 4096, &settings->server_threads);
                server_threads_set = 1;
                break;
            case 'b': parse_result = parse_int(optarg, 1, 1000000, &settings->backlog);
                break;
            case 'l': parse_result = log_parse_level(optarg, &settings->level);
                break;
            case OPT_CINIT: parse_result = parse_size(optarg, &settings->cache_init);
                break;
            case OPT_CMAX: parse_result = parse_size(optarg, &settings->cache_max);
                break;
            case OPT_CTTL: parse_result = parse_int(optarg, 0, INT_MAX / 1000, &settings->cache_ttl);
                break;
            case 'h': usage(stdout, argv[0]);
                return 1;
            default: usage(stderr, argv[0]);
                return -1;
        }
        if (parse_result) {
            fprintf(stderr, "invalid value for option: %s\n", optarg);
            return -1;
        }
    }
    if (optind < argc) {
        fprintf(stderr, "unexpected argument: %s\n", argv[optind]);
        usage(stderr, argv[0]);
        return -1;
    }
    if (!server_threads_set)
        settings->server_threads = settings->client_threads;
    if (settings->cache_max == 0) {
        fprintf(stderr, "cache-max-size must be > 0\n");
        return -1;
    }
    if (settings->cache_init == 0 || settings->cache_init > settings->cache_max)
        settings->cache_init = settings->cache_max < (1UL << 20) ? settings->cache_max : (settings->cache_init ? settings->cache_max : 1UL << 20);
    return 0;
}
