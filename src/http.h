#ifndef HTTP_H
#define HTTP_H
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#define HTTP_MAX_HEAD 16384
#define HTTP_MAX_HEADERS 64

struct http_header {
    const char *name;
    size_t name_length;
    const char *value;
    size_t value_length;
};

struct http_msg {
    const char *method;
    size_t method_length;
    const char *target;
    size_t target_length;
    int minor;
    int status;
    const char *reason;
    size_t reason_length;
    struct http_header headers[HTTP_MAX_HEADERS];
    size_t header_count;
};

struct http_url {
    char host[256];
    char port[8];
    char host_header[272];
    char path[HTTP_MAX_HEAD];
};

struct sbuf {
    char *data;
    size_t length, capacity;
};

void sbuf_init(struct sbuf *buffer);

void sbuf_free(struct sbuf *buffer);

int sbuf_add(struct sbuf *buffer, const char *text, size_t length);

int sbuf_addf(struct sbuf *buffer, const char *format, ...) __attribute__((format(printf, 2, 3)));

ssize_t http_find_head_end(const char *buffer, size_t length, size_t from);

int http_parse_request(const char *buffer, size_t length, struct http_msg *request);

int http_parse_response(const char *buffer, size_t length, struct http_msg *response);

const struct http_header *http_find(const struct http_msg *message, const char *name);

bool http_method_is(const struct http_msg *request, const char *name);

int http_parse_cl(const struct http_msg *message, bool *present, uint64_t *content_length);

int http_parse_target(const struct http_msg *request, struct http_url *url);

const char *http_reason(int code);

size_t http_format_error(char *response, size_t capacity, int code, const char *text);

int http_send_error(int fd, int code, const char *text, int timeout_ms);

int http_build_get_req(struct sbuf *buffer, const struct http_msg *request, const struct http_url *url);

int http_build_fwd_req(struct sbuf *buffer, const struct http_msg *request, const struct http_url *url);

int http_build_resp_head(struct sbuf *buffer, const struct http_msg *response);

#endif
