#define _GNU_SOURCE
#include "session.h"

#include <errno.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include "fetch.h"
#include "http.h"
#include "log.h"
#include "net.h"

#define CLIENT_TMO_MS 30000

enum state { READ_HEADERS, READ_BODY, WAIT_HEADERS, SEND_HEADERS, SEND_BODY, SEND_CONTINUE, SEND_ERROR };

enum step { DONE, WAIT, PROGRESS };

struct session {
    struct session *next;
    int fd;
    enum state state;
    int64_t deadline;
    char *buf, *key;
    size_t input_len;
    uint64_t body_left;
    struct fetch_task *task;
    struct entry *entry;
    struct reader reader;
    const char *out;
    size_t out_len;
    bool headers_started;
};

struct worker {
    pthread_t thread;
    int wake_fd;
    struct session_pool *pool;
    struct session *pending, *pending_tail;
    size_t pending_count;
};

struct session_pool {
    pthread_mutex_t lock;
    struct worker *workers;
    int started, next_worker;
    size_t backlog, pending_count;
    bool stopping;
    struct cache *cache;
    struct tpool *fetch_pool;
};

static void session_free(struct session_pool *pool, struct session *s) {
    close(s->fd);
    if (s->entry)
        cache_release(pool->cache, s->entry, &s->reader);
    fetch_task_free(s->task);
    free(s->key);
    free(s->buf);
    free(s);
}

static enum step error_reply(struct session *s, int code, const char *msg) {
    log_ctx(code >= 500 ? LL_ERROR : LL_WARN, s->fd, s->key, "%d %s", code, msg);
    if (!s->buf)
        s->buf = malloc(HTTP_MAX_HEAD);
    if (!s->buf) {
        http_send_error(s->fd, code, msg, 0);
        return DONE;
    }
    s->out_len = http_format_error(s->buf, HTTP_MAX_HEAD, code, msg);
    s->out = s->buf;
    s->state = SEND_ERROR;
    s->deadline = net_now_ms() + CLIENT_TMO_MS;
    return s->out_len ? PROGRESS : DONE;
}

static bool needs_bypass(const struct http_msg *m) {
    static const char *const names[] = {
        "range", "if-range", "if-match", "if-none-match", "if-modified-since",
        "if-unmodified-since", "authorization", "cookie"
    };
    for (size_t i = 0; i < sizeof names / sizeof *names; i++)
        if (http_find(m, names[i]))
            return true;
    return false;
}

static enum step submit_fetch(struct worker *worker, struct session *s, bool shared) {
    struct session_pool *pool = worker->pool;
    struct fetch_task *t = s->task;
    bool created;

    if (t->body && fseek(t->body, 0, SEEK_SET) != 0)
        return error_reply(s, 500, "Cannot rewind the buffered request body");
    s->entry = cache_acquire(pool->cache, s->key, shared, worker->wake_fd, &s->reader, &created);
    if (!s->entry)
        return error_reply(s, 500, "Out of memory");
    s->task = NULL;
    if (created) {
        t->e = s->entry;
        if (tpool_submit(pool->fetch_pool, t) != 0) {
            entry_fail(pool->cache, t->e, 503, "Server task queue is full or shutting down");
            entry_unref(pool->cache, t->e);
            fetch_task_free(t);
        }
    } else {
        fetch_task_free(t);
    }
    log_ctx(LL_LOG, s->fd, s->key, "%s", shared
                                             ? (created ? "GET cache=MISS" : "GET cache=HIT/JOIN")
                                             : "Forwarding request without caching");
    s->state = WAIT_HEADERS;
    s->deadline = -1;
    return PROGRESS;
}

static enum step parse_headers(struct worker *worker, struct session *s, size_t end) {
    struct http_msg m;
    struct http_url url;
    struct sbuf req;
    struct fetch_task *t;
    const struct http_header *expect;
    bool has_cl, get, upload, shared;
    uint64_t cl;
    int status;

    if (http_parse_request(s->buf, end, &m) != 0)
        return error_reply(s, 400, "Malformed HTTP request");
    get = http_method_is(&m, "GET");
    upload = http_method_is(&m, "POST") || http_method_is(&m, "PUT");
    if (!get && !upload && !http_method_is(&m, "HEAD") && !http_method_is(&m, "DELETE"))
        return error_reply(s, 501, "Method is not supported");
    status = http_parse_target(&m, &url);
    if (status)
        return error_reply(s, status, status == 501
                                          ? "Only plain http:// URLs are supported"
                                          : "Malformed request target or Host header");
    if (asprintf(&s->key, "http://%s%s", url.hosthdr, url.path) < 0) {
        s->key = NULL;
        return error_reply(s, 500, "Out of memory");
    }
    if (http_parse_cl(&m, &has_cl, &cl) != 0 || (has_cl && http_find(&m, "transfer-encoding")))
        return error_reply(s, 400, "Invalid request body framing");
    if (http_find(&m, "transfer-encoding"))
        return error_reply(s, 501, "Chunked request bodies are not supported");
    if (!has_cl && upload)
        return error_reply(s, 411, "Content-Length is required");
    expect = http_find(&m, "expect");
    if (expect && (m.minor == 0 || expect->vlen != 12 || strncasecmp(expect->value, "100-continue", 12) != 0))
        return error_reply(s, 417, "Unsupported expectation");

    shared = get && !cl && !needs_bypass(&m);
    t = calloc(1, sizeof *t);
    if (!t)
        return error_reply(s, 500, "Out of memory");
    s->task = t;
    t->cache = worker->pool->cache;
    t->head_only = http_method_is(&m, "HEAD");
    t->host = strdup(url.host);
    t->port = strdup(url.port);
    sbuf_init(&req);
    status = shared ? http_build_get_req(&req, &m, &url) : http_build_fwd_req(&req, &m, &url);
    t->req = req.data;
    t->req_len = req.len;
    if (status < 0 || !t->host || !t->port)
        return error_reply(s, 500, "Cannot build the upstream request");
    if (!cl)
        return submit_fetch(worker, s, shared);

    t->body = tmpfile();
    if (!t->body)
        return error_reply(s, 500, "Cannot buffer the request body");
    size_t received = s->input_len - end;
    if (received > cl)
        received = (size_t) cl;
    if (fwrite(s->buf + end, 1, received, t->body) != received)
        return error_reply(s, 500, "Cannot buffer the request body");
    s->body_left = cl - received;
    if (!s->body_left)
        return submit_fetch(worker, s, false);
    if (expect) {
        static const char reply[] = "HTTP/1.1 100 Continue\r\n\r\n";
        s->out = reply;
        s->out_len = sizeof reply - 1;
        s->state = SEND_CONTINUE;
    } else {
        s->state = READ_BODY;
    }
    return PROGRESS;
}

static enum step read_request(struct worker *worker, struct session *s) {
    bool headers = s->state == READ_HEADERS;
    size_t want = headers ? HTTP_MAX_HEAD - s->input_len : HTTP_MAX_HEAD;
    if (!headers && s->body_left < want)
        want = (size_t) s->body_left;
    if (!s->buf) {
        s->buf = malloc(HTTP_MAX_HEAD);
        if (!s->buf)
            return error_reply(s, 500, "Out of memory");
    }
    ssize_t n = recv(s->fd, s->buf + (headers ? s->input_len : 0), want, 0);
    if (n < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
            return WAIT;
        log_ctx(LL_WARN, s->fd, s->key, "Client socket read failed");
        return DONE;
    }
    if (n == 0) {
        if (headers && !s->input_len)
            return DONE;
        return error_reply(s, 400, "Connection closed in the middle of a request");
    }
    s->deadline = net_now_ms() + CLIENT_TMO_MS;
    if (!headers) {
        if (fwrite(s->buf, 1, (size_t) n, s->task->body) != (size_t) n)
            return error_reply(s, 500, "Cannot buffer the request body");
        s->body_left -= (size_t) n;
        return s->body_left ? PROGRESS : submit_fetch(worker, s, false);
    }

    size_t old = s->input_len;
    s->input_len += (size_t) n;
    ssize_t end = http_find_head_end(s->buf, s->input_len, old);
    if (end >= 0)
        return parse_headers(worker, s, (size_t) end);
    if (s->input_len == HTTP_MAX_HEAD)
        return error_reply(s, 400, "Request headers are too large (limit is 16 KB)");
    return PROGRESS;
}

static enum step write_response(struct session *s) {
    ssize_t n = send(s->fd, s->out, s->out_len, MSG_NOSIGNAL);
    if (n < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
            return WAIT;
        log_ctx(LL_WARN, s->fd, s->key, "Client disconnected while sending the response");
        return DONE;
    }
    if (!n)
        return WAIT;
    if (s->state == SEND_HEADERS)
        s->headers_started = true;
    s->out += n;
    s->out_len -= (size_t) n;
    s->deadline = net_now_ms() + CLIENT_TMO_MS;
    if (s->out_len)
        return PROGRESS;
    if (s->state == SEND_ERROR)
        return DONE;
    if (s->state == SEND_CONTINUE) {
        s->state = READ_BODY;
    } else {
        s->state = SEND_BODY;
        s->deadline = -1;
    }
    return PROGRESS;
}

static enum step session_step(struct worker *worker, struct session *s, short revents, int64_t now) {
    struct cache *cache = worker->pool->cache;
    if (revents & (POLLERR | POLLHUP | POLLNVAL)) {
        log_ctx(LL_WARN, s->fd, s->key, "Client socket disconnected");
        return DONE;
    }
    if (s->deadline >= 0 && now >= s->deadline) {
        if (s->state == READ_BODY || (s->state == READ_HEADERS && s->input_len))
            return error_reply(s, 408, "Request timeout");
        if (s->out_len)
            log_ctx(LL_WARN, s->fd, s->key, "Timed out sending the response");
        return DONE;
    }
    if (s->state == READ_HEADERS || s->state == READ_BODY)
        return (revents & POLLIN) ? read_request(worker, s) : WAIT;
    if (s->out_len && !(revents & POLLOUT))
        return WAIT;
    if (s->out_len && (s->state != SEND_HEADERS || s->headers_started))
        return write_response(s);
    if (s->state == WAIT_HEADERS || s->state == SEND_HEADERS) {
        int status = 500;
        const char *msg = "Cannot read the upstream response";
        int rc = entry_head(cache, s->entry, &s->out, &s->out_len, &status, &msg);
        if (rc == RD_WAIT)
            return WAIT;
        if (rc == RD_FAILED)
            return error_reply(s, status, msg);
        if (rc == RD_ABORT)
            return DONE;
        s->state = SEND_HEADERS;
        if (revents & POLLOUT)
            return write_response(s);
    } else {
        int rc = entry_read(cache, s->entry, &s->reader, s->buf, HTTP_MAX_HEAD, &s->out_len);
        if (rc == RD_WAIT)
            return WAIT;
        if (rc == RD_FAILED)
            log_ctx(LL_ERROR, s->fd, s->key, "Response interrupted after sending headers");
        if (rc != RD_DATA)
            return DONE;
        s->out = s->buf;
    }
    s->deadline = now + CLIENT_TMO_MS;
    return PROGRESS;
}

static bool take_pending(struct worker *worker, struct session **active, size_t *count) {
    struct session_pool *pool = worker->pool;
    pthread_mutex_lock(&pool->lock);
    if (worker->pending) {
        worker->pending_tail->next = *active;
        *active = worker->pending;
        *count += worker->pending_count;
        pool->pending_count -= worker->pending_count;
        worker->pending = worker->pending_tail = NULL;
        worker->pending_count = 0;
    }
    bool stopping = pool->stopping;
    pthread_mutex_unlock(&pool->lock);
    return stopping;
}

static int poll_timeout(int64_t deadline, int64_t now) {
    if (deadline < 0)
        return -1;
    if (deadline <= now)
        return 0;
    return deadline - now > INT_MAX ? INT_MAX : (int) (deadline - now);
}

static void *worker_main(void *arg) {
    struct worker *worker = arg;
    struct session *active = NULL;
    struct pollfd *fds = NULL;
    size_t count = 0, cap = 0;

    while (!take_pending(worker, &active, &count)) {
        if (count + 2 > cap) {
            size_t new_cap = (count + 2) * 2;
            struct pollfd *new_fds = realloc(fds, new_cap * sizeof *fds);
            if (!new_fds) {
                log_msg(LL_ERROR, "Cannot allocate the client poll array");
                while (active) {
                    struct session *s = active;
                    active = s->next;
                    http_send_error(s->fd, 500, "Out of memory", 0);
                    session_free(worker->pool, s);
                }
                count = 0;
                if (!cap) {
                    net_wake_all();
                    break;
                }
            } else {
                fds = new_fds;
                cap = new_cap;
            }
        }

        fds[0] = (struct pollfd){net_shutdown_fd(), POLLIN, 0};
        fds[1] = (struct pollfd){worker->wake_fd, POLLIN, 0};
        size_t i = 2;
        int64_t deadline = -1;
        for (struct session *s = active; s; s = s->next) {
            short events = s->out_len ? POLLOUT : 0;
            if (s->state == READ_HEADERS || s->state == READ_BODY)
                events = POLLIN;
            fds[i++] = (struct pollfd){s->fd, events, 0};
            if (s->deadline >= 0 && (deadline < 0 || s->deadline < deadline))
                deadline = s->deadline;
        }

        int r = poll(fds, i, poll_timeout(deadline, net_now_ms()));
        if (r < 0) {
            if (errno == EINTR)
                continue;
            log_msg(LL_ERROR, "Client poll failed");
            net_wake_all();
            break;
        }
        if (fds[0].revents)
            break;
        if (fds[1].revents) {
            uint64_t pending;
            ssize_t n = read(worker->wake_fd, &pending, sizeof pending);
            if (n < 0 && errno != EINTR && errno != EAGAIN) {
                log_msg(LL_ERROR, "Cannot read client eventfd");
                net_wake_all();
                break;
            }
        }

        i = 2;
        bool progress = false;
        int64_t now = net_now_ms();
        for (struct session **p = &active; *p;) {
            struct session *s = *p;
            enum step result = session_step(worker, s, fds[i++].revents, now);
            if (result == DONE) {
                *p = s->next;
                session_free(worker->pool, s);
                count--;
            } else {
                progress |= result == PROGRESS;
                p = &s->next;
            }
        }
        if (progress)
            net_notify(worker->wake_fd);
    }

    while (active) {
        struct session *s = active;
        active = s->next;
        session_free(worker->pool, s);
    }
    free(fds);
    return NULL;
}

struct session_pool *session_pool_create(int threads, size_t backlog, struct cache *cache,
                                         struct tpool *fetch_pool) {
    struct session_pool *pool = calloc(1, sizeof *pool);
    if (!pool)
        return NULL;
    pool->workers = calloc((size_t) threads, sizeof *pool->workers);
    if (!pool->workers || pthread_mutex_init(&pool->lock, NULL) != 0) {
        free(pool->workers);
        free(pool);
        return NULL;
    }
    pool->cache = cache;
    pool->fetch_pool = fetch_pool;
    pool->backlog = backlog;
    for (int i = 0; i < threads; i++) {
        struct worker *worker = &pool->workers[i];
        worker->pool = pool;
        worker->wake_fd = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        if (worker->wake_fd < 0) {
            char errbuf[64];
            log_msg(LL_ERROR, "Client eventfd: %s", log_errstr(errno, errbuf, sizeof errbuf));
            goto fail;
        }
        int err = pthread_create(&worker->thread, NULL, worker_main, worker);
        if (err) {
            char errbuf[64];
            log_msg(LL_ERROR, "Client pthread_create: %s", log_errstr(err, errbuf, sizeof errbuf));
            close(worker->wake_fd);
            goto fail;
        }
        pool->started++;
    }
    return pool;

fail:
    session_pool_destroy(pool);
    return NULL;
}

int session_pool_submit(struct session_pool *pool, int fd) {
    pthread_mutex_lock(&pool->lock);
    if (pool->pending_count == pool->backlog) {
        pthread_mutex_unlock(&pool->lock);
        return 503;
    }
    struct session *s = calloc(1, sizeof *s);
    if (!s) {
        pthread_mutex_unlock(&pool->lock);
        return 500;
    }
    struct worker *worker = &pool->workers[pool->next_worker];
    pool->next_worker = (pool->next_worker + 1) % pool->started;
    s->fd = fd;
    s->deadline = net_now_ms() + CLIENT_TMO_MS;
    if (worker->pending_tail)
        worker->pending_tail->next = s;
    else
        worker->pending = s;
    worker->pending_tail = s;
    worker->pending_count++;
    pool->pending_count++;
    net_notify(worker->wake_fd);
    pthread_mutex_unlock(&pool->lock);
    return 0;
}

void session_pool_destroy(struct session_pool *pool) {
    pthread_mutex_lock(&pool->lock);
    pool->stopping = true;
    pthread_mutex_unlock(&pool->lock);
    for (int i = 0; i < pool->started; i++)
        net_notify(pool->workers[i].wake_fd);
    for (int i = 0; i < pool->started; i++) {
        struct worker *worker = &pool->workers[i];
        pthread_join(worker->thread, NULL);
        close(worker->wake_fd);
        while (worker->pending) {
            struct session *s = worker->pending;
            worker->pending = s->next;
            session_free(pool, s);
        }
    }
    pthread_mutex_destroy(&pool->lock);
    free(pool->workers);
    free(pool);
}
