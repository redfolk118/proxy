#ifndef LOG_H
#define LOG_H
#include <stddef.h>

typedef enum { LL_ERROR = 0, LL_WARN, LL_NOTICE, LL_LOG, LL_DEBUG } log_level_t;

void log_set_level(log_level_t level);

int log_parse_level(const char *text, log_level_t *level_out);

void log_msg(log_level_t level, const char *format, ...) __attribute__((format(printf, 2, 3)));

void log_ctx(log_level_t level, int fd, const char *url, const char *format, ...)
__attribute__((format(printf, 4, 5)));

const char *log_errstr(int error_number, char *buffer, size_t capacity);

#endif
