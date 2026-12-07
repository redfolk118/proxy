#define _GNU_SOURCE
#include "fetch.h"

#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "http.h"
#include "log.h"
#include "net.h"
#include "upstream.h"

void fetch_task_free(struct fetch_task *t) {
    if (!t)
        return;
    if (t->body)
        fclose(t->body);
    free(t->host);
    free(t->port);
    free(t->req);
    free(t);
}

void fetch_drop(void *arg) {
    struct fetch_task *t = arg;
    entry_fail(t->cache, t->e, 503, "Proxy is shutting down");
    entry_unref(t->cache, t->e);
    fetch_task_free(t);
}

static int send_request(struct fetch_task *t, int fd, const char **msg) {
    char buf[16384];
    int status = up_send(fd, t->req, t->req_len, msg);

    if (status || !t->body)
        return status;
    for (;;) {
        size_t n = fread(buf, 1, sizeof buf, t->body);
        if (n && (status = up_send(fd, buf, n, msg)) != 0)
            return status;
        if (n < sizeof buf) {
            if (ferror(t->body)) {
                *msg = "Cannot read the buffered request body";
                return 500;
            }
            return 0;
        }
    }
}

static int write_body(struct fetch_task *t, const unsigned char *buf, size_t n, const char **msg) {
    int rc = entry_write(t->cache, t->e, buf, n);
    if (rc == RD_ABORT) {
        *msg = "Request cancelled";
        return 503;
    }
    if (rc == RD_TIMEOUT) {
        *msg = "Timed out waiting for space in the response buffer";
        return 504;
    }
    if (rc != 0) {
        *msg = "Cannot buffer the upstream response";
        return 500;
    }
    return 0;
}

static int relay_body(struct fetch_task *t, int fd, const struct up_head *h, const char **msg) {
    unsigned char buf[16384];
    size_t first = h->len - h->head_len;
    uint64_t got;
    int status;

    if (t->head_only || h->no_body)
        return 0;
    if (h->has_cl && first > h->cl)
        first = (size_t) h->cl;
    if (first && (status = write_body(t, (unsigned char *) h->buf + h->head_len, first, msg)) != 0)
        return status;
    for (got = first; !h->has_cl || got < h->cl;) {
        size_t n, want = sizeof buf;
        if (entry_cancelled(t->cache, t->e)) {
            *msg = "Request cancelled";
            return 503;
        }
        if (h->has_cl && h->cl - got < want)
            want = (size_t) (h->cl - got);
        int rc = net_recv(fd, buf, want, UP_TIMEOUT_MS, &n);
        if (rc != NET_OK)
            return up_map_net(rc, msg);
        if (!n) {
            if (h->has_cl) {
                *msg = "Target server closed the connection before the full response was received";
                return 502;
            }
            break;
        }
        status = write_body(t, buf, n, msg);
        if (status)
            return status;
        got += n;
    }
    return 0;
}

void fetch_run(void *arg) {
    struct fetch_task *t = arg;
    struct up_head h = {0};
    struct sbuf head;
    const char *msg = "Request cancelled";
    int fd = -1, status = 503;

    sbuf_init(&head);
    if (entry_cancelled(t->cache, t->e))
        goto out;
    status = up_connect(t->host, t->port, &fd, &msg);
    if (!status)
        status = send_request(t, fd, &msg);
    if (!status)
        status = up_read_head(fd, &h, &msg);
    if (status)
        goto out;
    if (http_build_resp_head(&head, &h.msg) < 0) {
        status = 500;
        msg = "Out of memory";
        goto out;
    }
    entry_set_head(t->cache, t->e, h.msg.status, head.data, head.len, h.has_cl, h.cl);
    head.data = NULL;
    log_ctx(LL_LOG, fd, entry_key(t->e), "server answered %d", h.msg.status);
    status = relay_body(t, fd, &h, &msg);
out:
    if (fd >= 0)
        close(fd);
    if (status) {
        log_ctx(status == 503 ? LL_WARN : LL_ERROR, fd, entry_key(t->e), "%d %s", status, msg);
        entry_fail(t->cache, t->e, status, msg);
    } else {
        entry_complete(t->cache, t->e);
    }
    up_head_free(&h);
    sbuf_free(&head);
    entry_unref(t->cache, t->e);
    fetch_task_free(t);
}
