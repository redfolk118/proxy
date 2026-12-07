#define _GNU_SOURCE
#include "fetch.h"

#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "http.h"
#include "log.h"
#include "net.h"
#include "upstream.h"

void fetch_task_free(struct fetch_task *task) {
    if (!task)
        return;
    if (task->body)
        fclose(task->body);
    free(task->host);
    free(task->port);
    free(task->request);
    free(task);
}

void fetch_drop(void *argument) {
    struct fetch_task *task = argument;
    entry_fail(task->cache, task->entry, 503, "Proxy is shutting down");
    entry_unref(task->cache, task->entry);
    fetch_task_free(task);
}

static int send_request(struct fetch_task *task, int server_fd, const char **error_message) {
    char buffer[16384];
    int status = up_send(server_fd, task->request, task->request_length, error_message);

    if (status || !task->body)
        return status;
    for (;;) {
        size_t bytes_read = fread(buffer, 1, sizeof buffer, task->body);
        if (bytes_read && (status = up_send(server_fd, buffer, bytes_read, error_message)) != 0)
            return status;
        if (bytes_read < sizeof buffer) {
            if (ferror(task->body)) {
                *error_message = "Cannot read the buffered request body";
                return 500;
            }
            return 0;
        }
    }
}

static int write_body(struct fetch_task *task, const unsigned char *buffer, size_t length, const char **error_message) {
    int write_result = entry_write(task->cache, task->entry, buffer, length);
    if (write_result == RD_ABORT) {
        *error_message = "Request cancelled";
        return 503;
    }
    if (write_result == RD_TIMEOUT) {
        *error_message = "Timed out waiting for space in the response buffer";
        return 504;
    }
    if (write_result != 0) {
        *error_message = "Cannot buffer the upstream response";
        return 500;
    }
    return 0;
}

static int relay_body(struct fetch_task *task, int server_fd, const struct up_head *response, const char **error_message) {
    unsigned char buffer[16384];
    size_t buffered_body_length = response->buffer_length - response->header_length;
    uint64_t total_received;
    int status;

    if (task->head_only || response->no_body)
        return 0;
    if (response->has_content_length && buffered_body_length > response->content_length)
        buffered_body_length = (size_t) response->content_length;
    if (buffered_body_length &&
        (status = write_body(task, (unsigned char *) response->buffer + response->header_length,
                             buffered_body_length, error_message)) != 0)
        return status;
    for (total_received = buffered_body_length;
         !response->has_content_length || total_received < response->content_length;) {
        size_t bytes_received, read_limit = sizeof buffer;
        if (entry_cancelled(task->cache, task->entry)) {
            *error_message = "Request cancelled";
            return 503;
        }
        if (response->has_content_length && response->content_length - total_received < read_limit)
            read_limit = (size_t) (response->content_length - total_received);
        int network_result = net_recv(server_fd, buffer, read_limit, UP_TIMEOUT_MS, &bytes_received);
        if (network_result != NET_OK)
            return up_map_net(network_result, error_message);
        if (!bytes_received) {
            if (response->has_content_length) {
                *error_message = "Target server closed the connection before the full response was received";
                return 502;
            }
            break;
        }
        status = write_body(task, buffer, bytes_received, error_message);
        if (status)
            return status;
        total_received += bytes_received;
    }
    return 0;
}

void fetch_run(void *argument) {
    struct fetch_task *task = argument;
    struct up_head response = {0};
    struct sbuf response_headers;
    const char *error_message = "Request cancelled";
    int server_fd = -1, status = 503;

    sbuf_init(&response_headers);
    if (entry_cancelled(task->cache, task->entry))
        goto out;
    status = up_connect(task->host, task->port, &server_fd, &error_message);
    if (!status)
        status = send_request(task, server_fd, &error_message);
    if (!status)
        status = up_read_head(server_fd, &response, &error_message);
    if (status)
        goto out;
    if (http_build_resp_head(&response_headers, &response.message) < 0) {
        status = 500;
        error_message = "Out of memory";
        goto out;
    }
    entry_set_head(task->cache, task->entry, response.message.status, response_headers.data,
                   response_headers.length, response.has_content_length, response.content_length);
    response_headers.data = NULL;
    log_ctx(LL_LOG, server_fd, entry_key(task->entry), "server answered %d", response.message.status);
    status = relay_body(task, server_fd, &response, &error_message);
out:
    if (server_fd >= 0)
        close(server_fd);
    if (status) {
        log_ctx(status == 503 ? LL_WARN : LL_ERROR, server_fd, entry_key(task->entry), "%d %s", status, error_message);
        entry_fail(task->cache, task->entry, status, error_message);
    } else {
        entry_complete(task->cache, task->entry);
    }
    up_head_free(&response);
    sbuf_free(&response_headers);
    entry_unref(task->cache, task->entry);
    fetch_task_free(task);
}
