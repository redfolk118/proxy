#define _GNU_SOURCE
#include "net.h"

#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdbool.h>
#include <stdatomic.h>
#include <stdint.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "log.h"

static atomic_int g_wake = -1;
_Static_assert(ATOMIC_INT_LOCK_FREE == 2, "signal notification requires lock-free atomics");

int net_init(void) {
    int fd = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (fd < 0)
        return -1;
    atomic_store_explicit(&g_wake, fd, memory_order_relaxed);
    return 0;
}

void net_close(void) {
    int fd = atomic_exchange_explicit(&g_wake, -1, memory_order_relaxed);
    if (fd >= 0)
        close(fd);
}

int net_shutdown_fd(void) { return atomic_load_explicit(&g_wake, memory_order_relaxed); }

void net_notify(int fd) {
    uint64_t one = 1;
    int saved = errno;
    ssize_t r;

    do {
        r = write(fd, &one, sizeof one);
    } while (r < 0 && errno == EINTR);
    errno = saved;
}

void net_wake_all(void) {
    int fd = net_shutdown_fd();
    if (fd >= 0)
        net_notify(fd);
}

static int remaining_ms(int64_t deadline) {
    if (deadline < 0)
        return -1;
    int64_t left = deadline - net_now_ms();
    return left > 0 ? (int) left : 0;
}

int net_wait(int fd, short events, int timeout_ms) {
    struct pollfd p[2] = {{fd, events, 0}, {net_shutdown_fd(), POLLIN, 0}};
    int64_t deadline = timeout_ms < 0 ? -1 : net_now_ms() + timeout_ms;

    for (;;) {
        int r = poll(p, 2, remaining_ms(deadline));
        if (r < 0) {
            if (errno == EINTR)
                continue;
            return NET_ERR;
        }
        if (r == 0)
            return NET_TIMEOUT;
        if (p[1].revents & POLLIN)
            return NET_SHUTDOWN;
        if (p[0].revents & POLLNVAL) {
            errno = EBADF;
            return NET_ERR;
        }
        return NET_OK;
    }
}

int net_recv(int fd, void *buf, size_t n, int timeout_ms, size_t *got) {
    int64_t deadline = timeout_ms < 0 ? -1 : net_now_ms() + timeout_ms;
    for (;;) {
        ssize_t r = recv(fd, buf, n, 0);
        if (r >= 0) {
            *got = (size_t) r;
            return NET_OK;
        }
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
            int left = remaining_ms(deadline);
            int w = left ? net_wait(fd, POLLIN, left) : NET_TIMEOUT;
            if (w != NET_OK)
                return w;
            continue;
        }
        return NET_ERR;
    }
}

int net_send_all(int fd, const void *buf, size_t n, int timeout_ms) {
    const char *p = buf;
    int64_t deadline = timeout_ms < 0 ? -1 : net_now_ms() + timeout_ms;

    while (n > 0) {
        ssize_t r = send(fd, p, n, MSG_NOSIGNAL);
        if (r > 0) {
            p += r;
            n -= (size_t) r;
            if (n && !remaining_ms(deadline))
                return NET_TIMEOUT;
            continue;
        }
        if (r == 0 || errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
            int left = remaining_ms(deadline);
            int w = left ? net_wait(fd, POLLOUT, left) : NET_TIMEOUT;
            if (w != NET_OK)
                return w;
            continue;
        }
        return NET_ERR;
    }
    return NET_OK;
}

int64_t net_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t) ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

int net_connect(const char *host, const char *port, int timeout_ms, int *fd_out) {
    struct addrinfo hints, *res = NULL, *ai;
    int rc = NET_CONNFAIL, gai;
    bool timed_out = false;
    int64_t deadline;

    memset(&hints, 0, sizeof hints);
    hints.ai_socktype = SOCK_STREAM;
    gai = getaddrinfo(host, port, &hints, &res);
    if (gai != 0) {
        log_msg(LL_WARN, "getaddrinfo(%s): %s", host, gai_strerror(gai));
        return NET_DNS;
    }
    deadline = net_now_ms() + timeout_ms;
    for (ai = res; ai; ai = ai->ai_next) {
        if (!remaining_ms(deadline)) {
            rc = NET_TIMEOUT;
            break;
        }
        int fd = socket(ai->ai_family, ai->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC, ai->ai_protocol);
        if (fd < 0) {
            rc = NET_ERR;
            if (errno == EAFNOSUPPORT)
                continue;
            break;
        }
        if (connect(fd, ai->ai_addr, ai->ai_addrlen) == 0) {
            *fd_out = fd;
            rc = NET_OK;
            break;
        }
        if (errno == EINPROGRESS) {
            int64_t left = deadline - net_now_ms();
            int w = left > 0 ? net_wait(fd, POLLOUT, (int) left) : NET_TIMEOUT;
            if (w == NET_OK) {
                int e = 0;
                socklen_t l = sizeof e;
                if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &e, &l) == 0 && e == 0) {
                    *fd_out = fd;
                    rc = NET_OK;
                    break;
                }
                rc = NET_CONNFAIL;
            } else if (w == NET_TIMEOUT) {
                timed_out = true;
            } else {
                close(fd);
                rc = w;
                goto out;
            }
        } else {
            rc = NET_CONNFAIL;
        }
        close(fd);
    }
    if (rc != NET_OK && rc == NET_CONNFAIL && timed_out)
        rc = NET_TIMEOUT;
out:
    freeaddrinfo(res);
    return rc;
}

static int try_listen(int family, int port, int *fd_out) {
    int fd = socket(family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    int one = 1, zero = 0, rc;

    if (fd < 0)
        return -1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    if (family == AF_INET6) {
        struct sockaddr_in6 a;
        memset(&a, 0, sizeof a);
        a.sin6_family = AF_INET6;
        a.sin6_addr = in6addr_any;
        a.sin6_port = htons((uint16_t)port);
        setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &zero, sizeof zero);
        rc = bind(fd, (struct sockaddr *) &a, sizeof a);
    } else {
        struct sockaddr_in a;
        memset(&a, 0, sizeof a);
        a.sin_family = AF_INET;
        a.sin_addr.s_addr = htonl(INADDR_ANY);
        a.sin_port = htons((uint16_t)port);
        rc = bind(fd, (struct sockaddr *) &a, sizeof a);
    }
    if (rc < 0 || listen(fd, SOMAXCONN) < 0) {
        int e = errno;
        close(fd);
        errno = e;
        return -1;
    }
    *fd_out = fd;
    return 0;
}

int net_listen(int port, int *fd_out) {
    if (try_listen(AF_INET6, port, fd_out) == 0)
        return 0;
    return try_listen(AF_INET, port, fd_out);
}
