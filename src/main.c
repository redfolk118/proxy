#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#include <poll.h>

#include "cache.h"
#include "config.h"
#include "fetch.h"
#include "http.h"
#include "log.h"
#include "net.h"
#include "session.h"
#include "tpool.h"

static atomic_int g_sig;
_Static_assert(ATOMIC_INT_LOCK_FREE == 2, "signal notification requires lock-free atomics");

static void on_signal(int sig) {
    atomic_store_explicit(&g_sig, sig, memory_order_relaxed);
    net_wake_all();
}

static int open_spare(void) { return open("/dev/null", O_RDONLY | O_CLOEXEC); }

static void accept_loop(int lfd, struct session_pool *clients) {
    int spare = open_spare();

    for (;;) {
        int cfd, w = net_wait(lfd, POLLIN, -1);

        if (w == NET_SHUTDOWN)
            break;
        if (w != NET_OK) {
            log_msg(LL_ERROR, "poll on listening socket failed");
            break;
        }
        cfd = accept4(lfd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (cfd < 0) {
            char eb[64];
            if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR || errno == ECONNABORTED)
                continue;
            if ((errno == EMFILE || errno == ENFILE) && spare >= 0) {
                int tmp;
                log_msg(LL_ERROR, "accept: out of file descriptors, rejecting client");
                close(spare);
                tmp = accept4(lfd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
                if (tmp >= 0) {
                    http_send_error(tmp, 503, "Too many open connections", 0);
                    close(tmp);
                }
                spare = open_spare();
                continue;
            }
            log_msg(LL_ERROR, "accept: %s", log_errstr(errno, eb, sizeof eb));
            break;
        }
        int status = session_pool_submit(clients, cfd);
        if (!status) {
            log_ctx(LL_DEBUG, cfd, NULL, "accepted");
        } else {
            const char *msg = status == 503 ? "Proxy is overloaded, try again later" : "Out of memory";
            log_ctx(status == 503 ? LL_WARN : LL_ERROR, cfd, NULL, "%d %s", status, msg);
            http_send_error(cfd, status, msg, 0);
            close(cfd);
        }
    }
    if (spare >= 0)
        close(spare);
}

int main(int argc, char **argv) {
    struct config cfg;
    struct sigaction sa;
    struct cache *cache = NULL;
    struct tpool *servers = NULL;
    struct session_pool *clients = NULL;
    int lfd = -1, rc;

    rc = config_parse(argc, argv, &cfg);
    if (rc != 0)
        return rc > 0 ? 0 : 2;
    log_set_level(cfg.level);

    if (net_init() < 0) {
        log_msg(LL_ERROR, "cannot create wake-up eventfd");
        return 1;
    }
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    cache = cache_create(cfg.cache_init, cfg.cache_max, cfg.cache_ttl);
    if (!cache) {
        log_msg(LL_ERROR, "cannot create cache");
        goto fail;
    }
    servers = tpool_create("server", cfg.server_threads, (size_t) cfg.backlog, fetch_run, fetch_drop);
    clients = servers
                  ? session_pool_create(cfg.client_threads, (size_t) cfg.backlog, cache, servers)
                  : NULL;
    if (!servers || !clients) {
        log_msg(LL_ERROR, "cannot create thread pools");
        goto fail;
    }
    if (net_listen(cfg.port, &lfd) < 0) {
        char eb[64];
        log_msg(LL_ERROR, "cannot listen on port %d: %s", cfg.port, log_errstr(errno, eb, sizeof eb));
        goto fail;
    }
    log_msg(LL_NOTICE,
            "Proxy listening on port %d (client threads %d, server threads %d, queue %d, cache %zu..%zu bytes, ttl %ds)",
            cfg.port, cfg.client_threads, cfg.server_threads, cfg.backlog, cfg.cache_init, cfg.cache_max,
            cfg.cache_ttl);

    accept_loop(lfd, clients);

    int stop_signal = atomic_load_explicit(&g_sig, memory_order_relaxed);
    if (stop_signal)
        log_msg(LL_NOTICE, "Received shutdown signal (%d)", stop_signal);
    close(lfd);
    lfd = -1;
    log_msg(LL_NOTICE, "Stopped accepting new connections");
    net_wake_all();
    cache_shutdown(cache);
    tpool_shutdown(servers);
    session_pool_destroy(clients);
    tpool_destroy(servers);
    log_msg(LL_NOTICE, "All connections closed");
    cache_destroy(cache);
    log_msg(LL_NOTICE, "All threads have finished");
    net_close();
    log_msg(LL_NOTICE, "Proxy finished");
    return stop_signal ? 0 : 1;

fail:
    net_wake_all();
    if (cache)
        cache_shutdown(cache);
    if (clients)
        session_pool_destroy(clients);
    if (servers) {
        tpool_shutdown(servers);
        tpool_destroy(servers);
    }
    if (cache)
        cache_destroy(cache);
    if (lfd >= 0)
        close(lfd);
    net_close();
    return 1;
}
