#define _GNU_SOURCE
#include "log.h"

#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <time.h>

static pthread_mutex_t log_mutex = PTHREAD_MUTEX_INITIALIZER;
static atomic_int minimum_level = LL_LOG;
static const char *const level_names[] = {"ERROR", "WARN", "NOTICE", "LOG", "DEBUG"};

void log_set_level(log_level_t level) { atomic_store(&minimum_level, (int)level); }

int log_parse_level(const char *text, log_level_t *level_out) {
    for (int i = 0; i < 5; i++) {
        if (strcasecmp(text, level_names[i]) == 0) {
            *level_out = (log_level_t) i;
            return 0;
        }
    }
    return -1;
}

const char *log_errstr(int error_number, char *buffer, size_t capacity) {
    return strerror_r(error_number, buffer, capacity);
}

static void emit(log_level_t level, const char *message) {
    struct timespec timestamp;
    struct tm local_time;
    char time_text[16];

    clock_gettime(CLOCK_REALTIME, &timestamp);
    localtime_r(&timestamp.tv_sec, &local_time);
    strftime(time_text, sizeof time_text, "%H:%M:%S", &local_time);
    pthread_mutex_lock(&log_mutex);
    fprintf(stdout, "%s.%03ld [%-6s] [%04lx] %s\n", time_text, timestamp.tv_nsec / 1000000, level_names[level],
            (unsigned long) pthread_self() & 0xffffUL, message);
    fflush(stdout);
    pthread_mutex_unlock(&log_mutex);
}

void log_msg(log_level_t level, const char *format, ...) {
    char message[1024];
    va_list arguments;

    if ((int) level > atomic_load(&minimum_level))
        return;
    va_start(arguments, format);
    vsnprintf(message, sizeof message, format, arguments);
    va_end(arguments);
    emit(level, message);
}

void log_ctx(log_level_t level, int fd, const char *url, const char *format, ...) {
    char body[900], message[1024];
    va_list arguments;

    if ((int) level > atomic_load(&minimum_level))
        return;
    va_start(arguments, format);
    vsnprintf(body, sizeof body, format, arguments);
    va_end(arguments);
    snprintf(message, sizeof message, "fd=%d url=%.100s: %s", fd, url ? url : "-", body);
    emit(level, message);
}
