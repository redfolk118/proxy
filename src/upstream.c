#define _GNU_SOURCE
#include "upstream.h"

#include <stdlib.h>
#include <string.h>

#include "net.h"

int up_map_net(int network_result, const char **error_message) {
    switch (network_result) {
        case NET_TIMEOUT:
            *error_message = "Timeout while communicating with the target server";
            return 504;
        case NET_SHUTDOWN:
            *error_message = "Proxy is shutting down";
            return 503;
        default:
            *error_message = "I/O error while communicating with the target server";
            return 502;
    }
}

int up_connect(const char *host, const char *port, int *fd, const char **error_message) {
    switch (net_connect(host, port, UP_TIMEOUT_MS, fd)) {
        case NET_OK: return 0;
        case NET_DNS: *error_message = "Cannot resolve the target host name";
            return 502;
        case NET_CONNFAIL: *error_message = "Connection to the target server was refused or failed";
            return 502;
        case NET_TIMEOUT: *error_message = "Timeout while connecting to the target server";
            return 504;
        case NET_SHUTDOWN: *error_message = "Proxy is shutting down";
            return 503;
        default: *error_message = "Internal error while creating a socket";
            return 500;
    }
}

int up_send(int fd, const void *buffer, size_t length, const char **error_message) {
    int network_result = net_send_all(fd, buffer, length, UP_TIMEOUT_MS);
    return network_result == NET_OK ? 0 : up_map_net(network_result, error_message);
}

void up_head_free(struct up_head *response) {
    free(response->buffer);
    response->buffer = NULL;
}

int up_read_head(int fd, struct up_head *response, const char **error_message) {
    size_t previous_length = 0;
    ssize_t header_end;
    bool present;
    int64_t deadline = net_now_ms() + UP_TIMEOUT_MS;

    memset(response, 0, sizeof *response);
    response->buffer = malloc(UP_HEAD_MAX);
    if (!response->buffer) {
        *error_message = "Out of memory";
        return 500;
    }
    for (;;) {
        size_t bytes_received;
        int network_result;
        header_end = http_find_head_end(response->buffer, response->buffer_length, previous_length);
        if (header_end >= 0)
            break;
        if (response->buffer_length == UP_HEAD_MAX) {
            *error_message = "Target server response headers are too large";
            return 502;
        }
        int64_t remaining_ms = deadline - net_now_ms();
        network_result = remaining_ms > 0
                             ? net_recv(fd, response->buffer + response->buffer_length,
                                        UP_HEAD_MAX - response->buffer_length, (int) remaining_ms, &bytes_received)
                             : NET_TIMEOUT;
        if (network_result != NET_OK)
            return up_map_net(network_result, error_message);
        if (bytes_received == 0) {
            *error_message = "Target server closed the connection before sending a full response";
            return 502;
        }
        previous_length = response->buffer_length;
        response->buffer_length += bytes_received;
    }
    response->header_length = (size_t) header_end;
    if (http_parse_response(response->buffer, response->header_length, &response->message) != 0) {
        *error_message = "Target server returned an invalid HTTP response";
        return 502;
    }
    if (http_find(&response->message, "transfer-encoding")) {
        *error_message = "Target server used an unsupported Transfer-Encoding";
        return 502;
    }
    if (http_parse_cl(&response->message, &present, &response->content_length) != 0) {
        *error_message = "Target server returned an invalid Content-Length";
        return 502;
    }
    response->has_content_length = present;
    response->no_body = response->message.status == 204 || response->message.status == 304;
    return 0;
}
