#define _GNU_SOURCE
#include "upstream.h"

#include <stdlib.h>
#include <string.h>

#include "net.h"

int up_map_net(int rc, const char **msg) {
    switch (rc) {
        case NET_TIMEOUT:
            *msg = "Timeout while communicating with the target server";
            return 504;
        case NET_SHUTDOWN:
            *msg = "Proxy is shutting down";
            return 503;
        default:
            *msg = "I/O error while communicating with the target server";
            return 502;
    }
}

int up_connect(const char *host, const char *port, int *fd, const char **msg) {
    switch (net_connect(host, port, UP_TIMEOUT_MS, fd)) {
        case NET_OK: return 0;
        case NET_DNS: *msg = "Cannot resolve the target host name";
            return 502;
        case NET_CONNFAIL: *msg = "Connection to the target server was refused or failed";
            return 502;
        case NET_TIMEOUT: *msg = "Timeout while connecting to the target server";
            return 504;
        case NET_SHUTDOWN: *msg = "Proxy is shutting down";
            return 503;
        default: *msg = "Internal error while creating a socket";
            return 500;
    }
}

int up_send(int fd, const void *buf, size_t n, const char **msg) {
    int rc = net_send_all(fd, buf, n, UP_TIMEOUT_MS);
    return rc == NET_OK ? 0 : up_map_net(rc, msg);
}

void up_head_free(struct up_head *h) {
    free(h->buf);
    h->buf = NULL;
}

int up_read_head(int fd, struct up_head *h, const char **msg) {
    size_t old = 0;
    ssize_t end;
    bool present;
    int64_t deadline = net_now_ms() + UP_TIMEOUT_MS;

    memset(h, 0, sizeof *h);
    h->buf = malloc(UP_HEAD_MAX);
    if (!h->buf) {
        *msg = "Out of memory";
        return 500;
    }
    for (;;) {
        size_t got;
        int rc;
        end = http_find_head_end(h->buf, h->len, old);
        if (end >= 0)
            break;
        if (h->len == UP_HEAD_MAX) {
            *msg = "Target server response headers are too large";
            return 502;
        }
        int64_t left = deadline - net_now_ms();
        rc = left > 0 ? net_recv(fd, h->buf + h->len, UP_HEAD_MAX - h->len, (int) left, &got) : NET_TIMEOUT;
        if (rc != NET_OK)
            return up_map_net(rc, msg);
        if (got == 0) {
            *msg = "Target server closed the connection before sending a full response";
            return 502;
        }
        old = h->len;
        h->len += got;
    }
    h->head_len = (size_t) end;
    if (http_parse_response(h->buf, h->head_len, &h->msg) != 0) {
        *msg = "Target server returned an invalid HTTP response";
        return 502;
    }
    if (http_find(&h->msg, "transfer-encoding")) {
        *msg = "Target server used an unsupported Transfer-Encoding";
        return 502;
    }
    if (http_parse_cl(&h->msg, &present, &h->cl) != 0) {
        *msg = "Target server returned an invalid Content-Length";
        return 502;
    }
    h->has_cl = present;
    h->no_body = h->msg.status == 204 || h->msg.status == 304;
    return 0;
}
