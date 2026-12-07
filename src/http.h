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
    size_t nlen;
    const char *value;
    size_t vlen;
};

struct http_msg {
    const char *method;
    size_t method_len;
    const char *target;
    size_t target_len;
    int minor;
    int status;
    const char *reason;
    size_t reason_len;
    struct http_header h[HTTP_MAX_HEADERS];
    size_t nh;
};

struct http_url {
    char host[256];
    char port[8];
    char hosthdr[272];
    char path[HTTP_MAX_HEAD];
};

struct sbuf {
    char *data;
    size_t len, cap;
};

void sbuf_init(struct sbuf *b);

void sbuf_free(struct sbuf *b);

int sbuf_add(struct sbuf *b, const char *s, size_t n);

int sbuf_addf(struct sbuf *b, const char *fmt, ...) __attribute__((format(printf, 2, 3)));

ssize_t http_find_head_end(const char *buf, size_t len, size_t from);

int http_parse_request(const char *buf, size_t len, struct http_msg *m);

int http_parse_response(const char *buf, size_t len, struct http_msg *m);

const struct http_header *http_find(const struct http_msg *m, const char *name);

bool http_method_is(const struct http_msg *m, const char *name);

int http_parse_cl(const struct http_msg *m, bool *present, uint64_t *v);

int http_parse_target(const struct http_msg *req, struct http_url *u);

const char *http_reason(int code);

size_t http_format_error(char *out, size_t cap, int code, const char *text);

int http_send_error(int fd, int code, const char *text, int timeout_ms);

int http_build_get_req(struct sbuf *sb, const struct http_msg *req, const struct http_url *u);

int http_build_fwd_req(struct sbuf *sb, const struct http_msg *req, const struct http_url *u);

int http_build_resp_head(struct sbuf *sb, const struct http_msg *resp);

#endif
