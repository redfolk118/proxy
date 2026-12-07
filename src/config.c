#define _GNU_SOURCE
#include "config.h"

#include <errno.h>
#include <getopt.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

enum { OPT_CINIT = 256, OPT_CMAX, OPT_CTTL };

static const struct option g_opts[] = {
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

static void usage(FILE *f, const char *prog) {
    fprintf(f,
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
            prog);
}

static int parse_size(const char *s, size_t *out) {
    char *end;
    unsigned long long v, mul = 1;

    if (!*s || *s == '-')
        return -1;
    errno = 0;
    v = strtoull(s, &end, 10);
    if (errno || end == s)
        return -1;
    if (*end) {
        switch (*end) {
            case 'k':
            case 'K': mul = 1ULL << 10;
                break;
            case 'm':
            case 'M': mul = 1ULL << 20;
                break;
            case 'g':
            case 'G': mul = 1ULL << 30;
                break;
            default: return -1;
        }
        if (end[1])
            return -1;
    }
    if (v > SIZE_MAX / mul)
        return -1;
    *out = (size_t) (v * mul);
    return 0;
}

static int parse_int(const char *s, long min, long max, int *out) {
    char *end;
    long v;

    errno = 0;
    v = strtol(s, &end, 10);
    if (errno || end == s || *end || v < min || v > max)
        return -1;
    *out = (int) v;
    return 0;
}

int config_parse(int argc, char **argv, struct config *c) {
    int opt, server_set = 0;

    c->port = 8080;
    c->client_threads = 4;
    c->server_threads = 0;
    c->backlog = 128;
    c->cache_init = 1UL << 20;
    c->cache_max = 10UL << 20;
    c->cache_ttl = 5;
    c->level = LL_LOG;

    while ((opt = getopt_long(argc, argv, "p:t:s:b:l:h", g_opts, NULL)) != -1) {
        int bad = 0;
        switch (opt) {
            case 'p': bad = parse_int(optarg, 1, 65535, &c->port);
                break;
            case 't': bad = parse_int(optarg, 1, 4096, &c->client_threads);
                break;
            case 's': bad = parse_int(optarg, 1, 4096, &c->server_threads);
                server_set = 1;
                break;
            case 'b': bad = parse_int(optarg, 1, 1000000, &c->backlog);
                break;
            case 'l': bad = log_parse_level(optarg, &c->level);
                break;
            case OPT_CINIT: bad = parse_size(optarg, &c->cache_init);
                break;
            case OPT_CMAX: bad = parse_size(optarg, &c->cache_max);
                break;
            case OPT_CTTL: bad = parse_int(optarg, 0, INT_MAX / 1000, &c->cache_ttl);
                break;
            case 'h': usage(stdout, argv[0]);
                return 1;
            default: usage(stderr, argv[0]);
                return -1;
        }
        if (bad) {
            fprintf(stderr, "invalid value for option: %s\n", optarg);
            return -1;
        }
    }
    if (optind < argc) {
        fprintf(stderr, "unexpected argument: %s\n", argv[optind]);
        usage(stderr, argv[0]);
        return -1;
    }
    if (!server_set)
        c->server_threads = c->client_threads;
    if (c->cache_max == 0) {
        fprintf(stderr, "cache-max-size must be > 0\n");
        return -1;
    }
    if (c->cache_init == 0 || c->cache_init > c->cache_max)
        c->cache_init = c->cache_max < (1UL << 20) ? c->cache_max : (c->cache_init ? c->cache_max : 1UL << 20);
    return 0;
}
