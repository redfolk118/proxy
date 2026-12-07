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
    int client_fd;
    enum state state;
    int64_t deadline;
    char *buffer, *key;
    size_t input_length;
    uint64_t body_remaining;
    struct fetch_task *task;
    struct entry *entry;
    struct reader reader;
    const char *output;
    size_t output_length;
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

static void session_free(struct session_pool *pool, struct session *session) {
    close(session->client_fd);
    if (session->entry)
        cache_release(pool->cache, session->entry, &session->reader);
    fetch_task_free(session->task);
    free(session->key);
    free(session->buffer);
    free(session);
}

static enum step error_reply(struct session *session, int code, const char *message) {
    log_ctx(code >= 500 ? LL_ERROR : LL_WARN, session->client_fd, session->key, "%d %s", code, message);
    if (!session->buffer)
        session->buffer = malloc(HTTP_MAX_HEAD);
    if (!session->buffer) {
        http_send_error(session->client_fd, code, message, 0);
        return DONE;
    }
    session->output_length = http_format_error(session->buffer, HTTP_MAX_HEAD, code, message);
    session->output = session->buffer;
    session->state = SEND_ERROR;
    session->deadline = net_now_ms() + CLIENT_TMO_MS;
    return session->output_length ? PROGRESS : DONE;
}

static bool needs_bypass(const struct http_msg *request) {
    static const char *const names[] = {
        "range", "if-range", "if-match", "if-none-match", "if-modified-since",
        "if-unmodified-since", "authorization", "cookie"
    };
    for (size_t i = 0; i < sizeof names / sizeof *names; i++)
        if (http_find(request, names[i]))
            return true;
    return false;
}

static enum step submit_fetch(struct worker *worker, struct session *session, bool shared) {
    struct session_pool *pool = worker->pool;
    struct fetch_task *task = session->task;
    bool created;

    if (task->body && fseek(task->body, 0, SEEK_SET) != 0)
        return error_reply(session, 500, "Cannot rewind the buffered request body");
    session->entry = cache_acquire(pool->cache, session->key, shared, worker->wake_fd, &session->reader, &created);
    if (!session->entry)
        return error_reply(session, 500, "Out of memory");
    session->task = NULL;
    if (created) {
        task->entry = session->entry;
        if (tpool_submit(pool->fetch_pool, task) != 0) {
            entry_fail(pool->cache, task->entry, 503, "Server task queue is full or shutting down");
            entry_unref(pool->cache, task->entry);
            fetch_task_free(task);
        }
    } else {
        fetch_task_free(task);
    }
    log_ctx(LL_LOG, session->client_fd, session->key, "%s", shared
                                             ? (created ? "GET cache=MISS" : "GET cache=HIT/JOIN")
                                             : "Forwarding request without caching");
    session->state = WAIT_HEADERS;
    session->deadline = -1;
    return PROGRESS;
}

static enum step parse_headers(struct worker *worker, struct session *session, size_t header_end) {
    struct http_msg request;
    struct http_url url;
    struct sbuf upstream_request;
    struct fetch_task *task;
    const struct http_header *expect_header;
    bool has_content_length, is_get, is_upload, shared;
    uint64_t content_length;
    int status;

    if (http_parse_request(session->buffer, header_end, &request) != 0)
        return error_reply(session, 400, "Malformed HTTP request");
    is_get = http_method_is(&request, "GET");
    is_upload = http_method_is(&request, "POST") || http_method_is(&request, "PUT");
    if (!is_get && !is_upload && !http_method_is(&request, "HEAD") && !http_method_is(&request, "DELETE"))
        return error_reply(session, 501, "Method is not supported");
    status = http_parse_target(&request, &url);
    if (status)
        return error_reply(session, status, status == 501
                                          ? "Only plain http:// URLs are supported"
                                          : "Malformed request target or Host header");
    if (asprintf(&session->key, "http://%s%s", url.host_header, url.path) < 0) {
        session->key = NULL;
        return error_reply(session, 500, "Out of memory");
    }
    if (http_parse_cl(&request, &has_content_length, &content_length) != 0 ||
        (has_content_length && http_find(&request, "transfer-encoding")))
        return error_reply(session, 400, "Invalid request body framing");
    if (http_find(&request, "transfer-encoding"))
        return error_reply(session, 501, "Chunked request bodies are not supported");
    if (!has_content_length && is_upload)
        return error_reply(session, 411, "Content-Length is required");
    expect_header = http_find(&request, "expect");
    if (expect_header && (request.minor == 0 || expect_header->value_length != 12 ||
                          strncasecmp(expect_header->value, "100-continue", 12) != 0))
        return error_reply(session, 417, "Unsupported expectation");

    shared = is_get && !content_length && !needs_bypass(&request);
    task = calloc(1, sizeof *task);
    if (!task)
        return error_reply(session, 500, "Out of memory");
    session->task = task;
    task->cache = worker->pool->cache;
    task->head_only = http_method_is(&request, "HEAD");
    task->host = strdup(url.host);
    task->port = strdup(url.port);
    sbuf_init(&upstream_request);
    status = shared ? http_build_get_req(&upstream_request, &request, &url)
                    : http_build_fwd_req(&upstream_request, &request, &url);
    task->request = upstream_request.data;
    task->request_length = upstream_request.length;
    if (status < 0 || !task->host || !task->port)
        return error_reply(session, 500, "Cannot build the upstream request");
    if (!content_length)
        return submit_fetch(worker, session, shared);

    task->body = tmpfile();
    if (!task->body)
        return error_reply(session, 500, "Cannot buffer the request body");
    size_t buffered_body_length = session->input_length - header_end;
    if (buffered_body_length > content_length)
        buffered_body_length = (size_t) content_length;
    if (fwrite(session->buffer + header_end, 1, buffered_body_length, task->body) != buffered_body_length)
        return error_reply(session, 500, "Cannot buffer the request body");
    session->body_remaining = content_length - buffered_body_length;
    if (!session->body_remaining)
        return submit_fetch(worker, session, false);
    if (expect_header) {
        static const char reply[] = "HTTP/1.1 100 Continue\r\n\r\n";
        session->output = reply;
        session->output_length = sizeof reply - 1;
        session->state = SEND_CONTINUE;
    } else {
        session->state = READ_BODY;
    }
    return PROGRESS;
}

static enum step read_request(struct worker *worker, struct session *session) {
    bool reading_headers = session->state == READ_HEADERS;
    size_t read_limit = reading_headers ? HTTP_MAX_HEAD - session->input_length : HTTP_MAX_HEAD;
    if (!reading_headers && session->body_remaining < read_limit)
        read_limit = (size_t) session->body_remaining;
    if (!session->buffer) {
        session->buffer = malloc(HTTP_MAX_HEAD);
        if (!session->buffer)
            return error_reply(session, 500, "Out of memory");
    }
    ssize_t bytes_received = recv(session->client_fd, session->buffer + (reading_headers ? session->input_length : 0),
                                  read_limit, 0);
    if (bytes_received < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
            return WAIT;
        log_ctx(LL_WARN, session->client_fd, session->key, "Client socket read failed");
        return DONE;
    }
    if (bytes_received == 0) {
        if (reading_headers && !session->input_length)
            return DONE;
        return error_reply(session, 400, "Connection closed in the middle of a request");
    }
    session->deadline = net_now_ms() + CLIENT_TMO_MS;
    if (!reading_headers) {
        if (fwrite(session->buffer, 1, (size_t) bytes_received, session->task->body) != (size_t) bytes_received)
            return error_reply(session, 500, "Cannot buffer the request body");
        session->body_remaining -= (size_t) bytes_received;
        return session->body_remaining ? PROGRESS : submit_fetch(worker, session, false);
    }

    size_t previous_length = session->input_length;
    session->input_length += (size_t) bytes_received;
    ssize_t header_end = http_find_head_end(session->buffer, session->input_length, previous_length);
    if (header_end >= 0)
        return parse_headers(worker, session, (size_t) header_end);
    if (session->input_length == HTTP_MAX_HEAD)
        return error_reply(session, 400, "Request headers are too large (limit is 16 KB)");
    return PROGRESS;
}

static enum step write_response(struct session *session) {
    ssize_t bytes_sent = send(session->client_fd, session->output, session->output_length, MSG_NOSIGNAL);
    if (bytes_sent < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
            return WAIT;
        log_ctx(LL_WARN, session->client_fd, session->key, "Client disconnected while sending the response");
        return DONE;
    }
    if (!bytes_sent)
        return WAIT;
    if (session->state == SEND_HEADERS)
        session->headers_started = true;
    session->output += bytes_sent;
    session->output_length -= (size_t) bytes_sent;
    session->deadline = net_now_ms() + CLIENT_TMO_MS;
    if (session->output_length)
        return PROGRESS;
    if (session->state == SEND_ERROR)
        return DONE;
    if (session->state == SEND_CONTINUE) {
        session->state = READ_BODY;
    } else {
        session->state = SEND_BODY;
        session->deadline = -1;
    }
    return PROGRESS;
}

static enum step session_step(struct worker *worker, struct session *session, short socket_events, int64_t now) {
    struct cache *cache = worker->pool->cache;
    if (socket_events & (POLLERR | POLLHUP | POLLNVAL)) {
        log_ctx(LL_WARN, session->client_fd, session->key, "Client socket disconnected");
        return DONE;
    }
    if (session->deadline >= 0 && now >= session->deadline) {
        if (session->state == READ_BODY || (session->state == READ_HEADERS && session->input_length))
            return error_reply(session, 408, "Request timeout");
        if (session->output_length)
            log_ctx(LL_WARN, session->client_fd, session->key, "Timed out sending the response");
        return DONE;
    }
    if (session->state == READ_HEADERS || session->state == READ_BODY)
        return (socket_events & POLLIN) ? read_request(worker, session) : WAIT;
    if (session->output_length && !(socket_events & POLLOUT))
        return WAIT;
    if (session->output_length && (session->state != SEND_HEADERS || session->headers_started))
        return write_response(session);
    if (session->state == WAIT_HEADERS || session->state == SEND_HEADERS) {
        int status = 500;
        const char *message = "Cannot read the upstream response";
        int read_result = entry_head(cache, session->entry, &session->output, &session->output_length, &status, &message);
        if (read_result == RD_WAIT)
            return WAIT;
        if (read_result == RD_FAILED)
            return error_reply(session, status, message);
        if (read_result == RD_ABORT)
            return DONE;
        session->state = SEND_HEADERS;
        if (socket_events & POLLOUT)
            return write_response(session);
    } else {
        int read_result = entry_read(cache, session->entry, &session->reader, session->buffer,
                                     HTTP_MAX_HEAD, &session->output_length);
        if (read_result == RD_WAIT)
            return WAIT;
        if (read_result == RD_FAILED)
            log_ctx(LL_ERROR, session->client_fd, session->key, "Response interrupted after sending headers");
        if (read_result != RD_DATA)
            return DONE;
        session->output = session->buffer;
    }
    session->deadline = now + CLIENT_TMO_MS;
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

static void *worker_main(void *argument) {
    struct worker *worker = argument;
    struct session *active = NULL;
    struct pollfd *poll_descriptors = NULL;
    size_t active_count = 0, poll_capacity = 0;

    while (!take_pending(worker, &active, &active_count)) {
        if (active_count + 2 > poll_capacity) {
            size_t new_poll_capacity = (active_count + 2) * 2;
            struct pollfd *new_poll_descriptors = realloc(poll_descriptors, new_poll_capacity * sizeof *poll_descriptors);
            if (!new_poll_descriptors) {
                log_msg(LL_ERROR, "Cannot allocate the client poll array");
                while (active) {
                    struct session *session = active;
                    active = session->next;
                    http_send_error(session->client_fd, 500, "Out of memory", 0);
                    session_free(worker->pool, session);
                }
                active_count = 0;
                if (!poll_capacity) {
                    net_wake_all();
                    break;
                }
            } else {
                poll_descriptors = new_poll_descriptors;
                poll_capacity = new_poll_capacity;
            }
        }

        poll_descriptors[0] = (struct pollfd){net_shutdown_fd(), POLLIN, 0};
        poll_descriptors[1] = (struct pollfd){worker->wake_fd, POLLIN, 0};
        size_t poll_index = 2;
        int64_t deadline = -1;
        for (struct session *session = active; session; session = session->next) {
            short events = session->output_length ? POLLOUT : 0;
            if (session->state == READ_HEADERS || session->state == READ_BODY)
                events = POLLIN;
            poll_descriptors[poll_index++] = (struct pollfd){session->client_fd, events, 0};
            if (session->deadline >= 0 && (deadline < 0 || session->deadline < deadline))
                deadline = session->deadline;
        }

        int ready_count = poll(poll_descriptors, poll_index, poll_timeout(deadline, net_now_ms()));
        if (ready_count < 0) {
            if (errno == EINTR)
                continue;
            log_msg(LL_ERROR, "Client poll failed");
            net_wake_all();
            break;
        }
        if (poll_descriptors[0].revents)
            break;
        if (poll_descriptors[1].revents) {
            uint64_t notifications;
            ssize_t notification_bytes = read(worker->wake_fd, &notifications, sizeof notifications);
            if (notification_bytes < 0 && errno != EINTR && errno != EAGAIN) {
                log_msg(LL_ERROR, "Cannot read client eventfd");
                net_wake_all();
                break;
            }
        }

        poll_index = 2;
        bool progress = false;
        int64_t now = net_now_ms();
        for (struct session **session_link = &active; *session_link;) {
            struct session *session = *session_link;
            enum step result = session_step(worker, session, poll_descriptors[poll_index++].revents, now);
            if (result == DONE) {
                *session_link = session->next;
                session_free(worker->pool, session);
                active_count--;
            } else {
                progress |= result == PROGRESS;
                session_link = &session->next;
            }
        }
        if (progress)
            net_notify(worker->wake_fd);
    }

    while (active) {
        struct session *session = active;
        active = session->next;
        session_free(worker->pool, session);
    }
    free(poll_descriptors);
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
            char error_buffer[64];
            log_msg(LL_ERROR, "Client eventfd: %s", log_errstr(errno, error_buffer, sizeof error_buffer));
            goto fail;
        }
        int thread_error = pthread_create(&worker->thread, NULL, worker_main, worker);
        if (thread_error) {
            char error_buffer[64];
            log_msg(LL_ERROR, "Client pthread_create: %s", log_errstr(thread_error, error_buffer, sizeof error_buffer));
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

int session_pool_submit(struct session_pool *pool, int client_fd) {
    pthread_mutex_lock(&pool->lock);
    if (pool->pending_count == pool->backlog) {
        pthread_mutex_unlock(&pool->lock);
        return 503;
    }
    struct session *session = calloc(1, sizeof *session);
    if (!session) {
        pthread_mutex_unlock(&pool->lock);
        return 500;
    }
    struct worker *worker = &pool->workers[pool->next_worker];
    pool->next_worker = (pool->next_worker + 1) % pool->started;
    session->client_fd = client_fd;
    session->deadline = net_now_ms() + CLIENT_TMO_MS;
    if (worker->pending_tail)
        worker->pending_tail->next = session;
    else
        worker->pending = session;
    worker->pending_tail = session;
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
            struct session *session = worker->pending;
            worker->pending = session->next;
            session_free(pool, session);
        }
    }
    pthread_mutex_destroy(&pool->lock);
    free(pool->workers);
    free(pool);
}
