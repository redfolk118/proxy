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

static atomic_int shutdown_signal;
_Static_assert(ATOMIC_INT_LOCK_FREE == 2, "signal notification requires lock-free atomics");

static void on_signal(int signal_number) {
    atomic_store_explicit(&shutdown_signal, signal_number, memory_order_relaxed);
    net_wake_all();
}

static int open_spare(void) { return open("/dev/null", O_RDONLY | O_CLOEXEC); }

static void accept_loop(int listen_fd, struct session_pool *clients) {
    int spare_fd = open_spare();

    for (;;) {
        int client_fd, wait_result = net_wait(listen_fd, POLLIN, -1);

        if (wait_result == NET_SHUTDOWN)
            break;
        if (wait_result != NET_OK) {
            log_msg(LL_ERROR, "poll on listening socket failed");
            break;
        }
        client_fd = accept4(listen_fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (client_fd < 0) {
            char error_buffer[64];
            if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR || errno == ECONNABORTED)
                continue;
            if ((errno == EMFILE || errno == ENFILE) && spare_fd >= 0) {
                int rejected_client_fd;
                log_msg(LL_ERROR, "accept: out of file descriptors, rejecting client");
                close(spare_fd);
                rejected_client_fd = accept4(listen_fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
                if (rejected_client_fd >= 0) {
                    http_send_error(rejected_client_fd, 503, "Too many open connections", 0);
                    close(rejected_client_fd);
                }
                spare_fd = open_spare();
                continue;
            }
            log_msg(LL_ERROR, "accept: %s", log_errstr(errno, error_buffer, sizeof error_buffer));
            break;
        }
        int status = session_pool_submit(clients, client_fd);
        if (!status) {
            log_ctx(LL_DEBUG, client_fd, NULL, "accepted");
        } else {
            const char *message = status == 503 ? "Proxy is overloaded, try again later" : "Out of memory";
            log_ctx(status == 503 ? LL_WARN : LL_ERROR, client_fd, NULL, "%d %s", status, message);
            http_send_error(client_fd, status, message, 0);
            close(client_fd);
        }
    }
    if (spare_fd >= 0)
        close(spare_fd);
}

int main(int argc, char **argv) {
    struct config settings;
    struct sigaction signal_action;
    struct cache *cache = NULL;
    struct tpool *servers = NULL;
    struct session_pool *clients = NULL;
    int listen_fd = -1, parse_result;

    parse_result = config_parse(argc, argv, &settings);
    if (parse_result != 0)
        return parse_result > 0 ? 0 : 2;
    log_set_level(settings.level);

    if (net_init() < 0) {
        log_msg(LL_ERROR, "cannot create wake-up eventfd");
        return 1;
    }
    memset(&signal_action, 0, sizeof signal_action);
    signal_action.sa_handler = on_signal;
    sigemptyset(&signal_action.sa_mask);
    sigaction(SIGINT, &signal_action, NULL);
    sigaction(SIGTERM, &signal_action, NULL);
    signal(SIGPIPE, SIG_IGN);

    cache = cache_create(settings.cache_init, settings.cache_max, settings.cache_ttl);
    if (!cache) {
        log_msg(LL_ERROR, "cannot create cache");
        goto fail;
    }
    servers = tpool_create("server", settings.server_threads, (size_t) settings.backlog, fetch_run, fetch_drop);
    clients = servers
                  ? session_pool_create(settings.client_threads, (size_t) settings.backlog, cache, servers)
                  : NULL;
    if (!servers || !clients) {
        log_msg(LL_ERROR, "cannot create thread pools");
        goto fail;
    }
    if (net_listen(settings.port, &listen_fd) < 0) {
        char error_buffer[64];
        log_msg(LL_ERROR, "cannot listen on port %d: %s", settings.port,
                log_errstr(errno, error_buffer, sizeof error_buffer));
        goto fail;
    }
    log_msg(LL_NOTICE,
            "Proxy listening on port %d (client threads %d, server threads %d, queue %d, cache %zu..%zu bytes, ttl %ds)",
            settings.port, settings.client_threads, settings.server_threads, settings.backlog,
            settings.cache_init, settings.cache_max, settings.cache_ttl);

    accept_loop(listen_fd, clients);

    int stop_signal = atomic_load_explicit(&shutdown_signal, memory_order_relaxed);
    if (stop_signal)
        log_msg(LL_NOTICE, "Received shutdown signal (%d)", stop_signal);
    close(listen_fd);
    listen_fd = -1;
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
    if (listen_fd >= 0)
        close(listen_fd);
    net_close();
    return 1;
}
