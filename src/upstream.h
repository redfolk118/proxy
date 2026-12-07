#ifndef UPSTREAM_H
#define UPSTREAM_H
#include "http.h"

#define UP_TIMEOUT_MS 10000
#define UP_HEAD_MAX 65536

struct up_head {
    char *buf;
    size_t len;
    size_t head_len;
    struct http_msg msg;
    bool has_cl;
    uint64_t cl;
    bool no_body;
};

int up_connect(const char *host, const char *port, int *fd, const char **errmsg);

int up_send(int fd, const void *buf, size_t n, const char **errmsg);

int up_read_head(int fd, struct up_head *h, const char **errmsg);

void up_head_free(struct up_head *h);

int up_map_net(int rc, const char **errmsg);

#endif
