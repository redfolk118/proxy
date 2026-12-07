#define _GNU_SOURCE
#include "log.h"

#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <time.h>

static pthread_mutex_t g_mtx = PTHREAD_MUTEX_INITIALIZER;
static atomic_int g_level = LL_LOG;
static const char *const g_names[] = {"ERROR", "WARN", "NOTICE", "LOG", "DEBUG"};

void log_set_level(log_level_t l) { atomic_store(&g_level, (int)l); }

int log_parse_level(const char *s, log_level_t *out) {
    for (int i = 0; i < 5; i++) {
        if (strcasecmp(s, g_names[i]) == 0) {
            *out = (log_level_t) i;
            return 0;
        }
    }
    return -1;
}

const char *log_errstr(int err, char *buf, size_t n) { return strerror_r(err, buf, n); }

static void emit(log_level_t lvl, const char *msg) {
    struct timespec ts;
    struct tm tm;
    char tb[16];

    clock_gettime(CLOCK_REALTIME, &ts);
    localtime_r(&ts.tv_sec, &tm);
    strftime(tb, sizeof tb, "%H:%M:%S", &tm);
    pthread_mutex_lock(&g_mtx);
    fprintf(stdout, "%s.%03ld [%-6s] [%04lx] %s\n", tb, ts.tv_nsec / 1000000, g_names[lvl],
            (unsigned long) pthread_self() & 0xffffUL, msg);
    fflush(stdout);
    pthread_mutex_unlock(&g_mtx);
}

void log_msg(log_level_t lvl, const char *fmt, ...) {
    char msg[1024];
    va_list ap;

    if ((int) lvl > atomic_load(&g_level))
        return;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);
    emit(lvl, msg);
}

void log_ctx(log_level_t lvl, int fd, const char *url, const char *fmt, ...) {
    char body[900], msg[1024];
    va_list ap;

    if ((int) lvl > atomic_load(&g_level))
        return;
    va_start(ap, fmt);
    vsnprintf(body, sizeof body, fmt, ap);
    va_end(ap);
    snprintf(msg, sizeof msg, "fd=%d url=%.100s: %s", fd, url ? url : "-", body);
    emit(lvl, msg);
}
