#ifndef LOG_H
#define LOG_H
#include <stddef.h>

typedef enum { LL_ERROR = 0, LL_WARN, LL_NOTICE, LL_LOG, LL_DEBUG } log_level_t;

void log_set_level(log_level_t l);

int log_parse_level(const char *s, log_level_t *out);

void log_msg(log_level_t lvl, const char *fmt, ...) __attribute__((format(printf, 2, 3)));

void log_ctx(log_level_t lvl, int fd, const char *url, const char *fmt, ...)
__attribute__((format(printf, 4, 5)));

const char *log_errstr(int err, char *buf, size_t n);

#endif
