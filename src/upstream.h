#ifndef UPSTREAM_H
#define UPSTREAM_H
#include "http.h"

#define UP_TIMEOUT_MS 10000
#define UP_HEAD_MAX 65536

struct up_head {
    char *buffer;
    size_t buffer_length;
    size_t header_length;
    struct http_msg message;
    bool has_content_length;
    uint64_t content_length;
    bool no_body;
};

int up_connect(const char *host, const char *port, int *fd, const char **error_message);

int up_send(int fd, const void *buffer, size_t length, const char **error_message);

int up_read_head(int fd, struct up_head *response, const char **error_message);

void up_head_free(struct up_head *response);

int up_map_net(int network_result, const char **error_message);

#endif
