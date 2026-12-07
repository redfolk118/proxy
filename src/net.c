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

static atomic_int shutdown_fd = -1;
_Static_assert(ATOMIC_INT_LOCK_FREE == 2, "signal notification requires lock-free atomics");

int net_init(void) {
    int fd = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (fd < 0)
        return -1;
    atomic_store_explicit(&shutdown_fd, fd, memory_order_relaxed);
    return 0;
}

void net_close(void) {
    int fd = atomic_exchange_explicit(&shutdown_fd, -1, memory_order_relaxed);
    if (fd >= 0)
        close(fd);
}

int net_shutdown_fd(void) { return atomic_load_explicit(&shutdown_fd, memory_order_relaxed); }

void net_notify(int fd) {
    uint64_t one = 1;
    int saved_errno = errno;
    ssize_t bytes_written;

    do {
        bytes_written = write(fd, &one, sizeof one);
    } while (bytes_written < 0 && errno == EINTR);
    errno = saved_errno;
}

void net_wake_all(void) {
    int fd = net_shutdown_fd();
    if (fd >= 0)
        net_notify(fd);
}

static int remaining_ms(int64_t deadline) {
    if (deadline < 0)
        return -1;
    int64_t remaining = deadline - net_now_ms();
    return remaining > 0 ? (int) remaining : 0;
}

int net_wait(int fd, short events, int timeout_ms) {
    struct pollfd descriptors[2] = {{fd, events, 0}, {net_shutdown_fd(), POLLIN, 0}};
    int64_t deadline = timeout_ms < 0 ? -1 : net_now_ms() + timeout_ms;

    for (;;) {
        int ready_count = poll(descriptors, 2, remaining_ms(deadline));
        if (ready_count < 0) {
            if (errno == EINTR)
                continue;
            return NET_ERR;
        }
        if (ready_count == 0)
            return NET_TIMEOUT;
        if (descriptors[1].revents & POLLIN)
            return NET_SHUTDOWN;
        if (descriptors[0].revents & POLLNVAL) {
            errno = EBADF;
            return NET_ERR;
        }
        return NET_OK;
    }
}

int net_recv(int fd, void *buffer, size_t capacity, int timeout_ms, size_t *bytes_received) {
    int64_t deadline = timeout_ms < 0 ? -1 : net_now_ms() + timeout_ms;
    for (;;) {
        ssize_t received = recv(fd, buffer, capacity, 0);
        if (received >= 0) {
            *bytes_received = (size_t) received;
            return NET_OK;
        }
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
            int remaining = remaining_ms(deadline);
            int wait_result = remaining ? net_wait(fd, POLLIN, remaining) : NET_TIMEOUT;
            if (wait_result != NET_OK)
                return wait_result;
            continue;
        }
        return NET_ERR;
    }
}

int net_send_all(int fd, const void *buffer, size_t remaining_length, int timeout_ms) {
    const char *cursor = buffer;
    int64_t deadline = timeout_ms < 0 ? -1 : net_now_ms() + timeout_ms;

    while (remaining_length > 0) {
        ssize_t bytes_sent = send(fd, cursor, remaining_length, MSG_NOSIGNAL);
        if (bytes_sent > 0) {
            cursor += bytes_sent;
            remaining_length -= (size_t) bytes_sent;
            if (remaining_length && !remaining_ms(deadline))
                return NET_TIMEOUT;
            continue;
        }
        if (bytes_sent == 0 || errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
            int remaining = remaining_ms(deadline);
            int wait_result = remaining ? net_wait(fd, POLLOUT, remaining) : NET_TIMEOUT;
            if (wait_result != NET_OK)
                return wait_result;
            continue;
        }
        return NET_ERR;
    }
    return NET_OK;
}

int64_t net_now_ms(void) {
    struct timespec timestamp;
    clock_gettime(CLOCK_MONOTONIC, &timestamp);
    return (int64_t) timestamp.tv_sec * 1000 + timestamp.tv_nsec / 1000000;
}

int net_connect(const char *host, const char *port, int timeout_ms, int *socket_out) {
    struct addrinfo hints, *addresses = NULL, *address;
    int result = NET_CONNFAIL, lookup_result;
    bool timed_out = false;
    int64_t deadline;

    memset(&hints, 0, sizeof hints);
    hints.ai_socktype = SOCK_STREAM;
    lookup_result = getaddrinfo(host, port, &hints, &addresses);
    if (lookup_result != 0) {
        log_msg(LL_WARN, "getaddrinfo(%s): %s", host, gai_strerror(lookup_result));
        return NET_DNS;
    }
    deadline = net_now_ms() + timeout_ms;
    for (address = addresses; address; address = address->ai_next) {
        if (!remaining_ms(deadline)) {
            result = NET_TIMEOUT;
            break;
        }
        int fd = socket(address->ai_family, address->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC, address->ai_protocol);
        if (fd < 0) {
            result = NET_ERR;
            if (errno == EAFNOSUPPORT)
                continue;
            break;
        }
        if (connect(fd, address->ai_addr, address->ai_addrlen) == 0) {
            *socket_out = fd;
            result = NET_OK;
            break;
        }
        if (errno == EINPROGRESS) {
            int64_t remaining = deadline - net_now_ms();
            int wait_result = remaining > 0 ? net_wait(fd, POLLOUT, (int) remaining) : NET_TIMEOUT;
            if (wait_result == NET_OK) {
                int socket_error = 0;
                socklen_t error_length = sizeof socket_error;
                if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &socket_error, &error_length) == 0 && socket_error == 0) {
                    *socket_out = fd;
                    result = NET_OK;
                    break;
                }
                result = NET_CONNFAIL;
            } else if (wait_result == NET_TIMEOUT) {
                timed_out = true;
            } else {
                close(fd);
                result = wait_result;
                goto out;
            }
        } else {
            result = NET_CONNFAIL;
        }
        close(fd);
    }
    if (result != NET_OK && result == NET_CONNFAIL && timed_out)
        result = NET_TIMEOUT;
out:
    freeaddrinfo(addresses);
    return result;
}

static int try_listen(int family, int port, int *socket_out) {
    int fd = socket(family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    int one = 1, zero = 0, bind_result;

    if (fd < 0)
        return -1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    if (family == AF_INET6) {
        struct sockaddr_in6 address;
        memset(&address, 0, sizeof address);
        address.sin6_family = AF_INET6;
        address.sin6_addr = in6addr_any;
        address.sin6_port = htons((uint16_t)port);
        setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &zero, sizeof zero);
        bind_result = bind(fd, (struct sockaddr *) &address, sizeof address);
    } else {
        struct sockaddr_in address;
        memset(&address, 0, sizeof address);
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_ANY);
        address.sin_port = htons((uint16_t)port);
        bind_result = bind(fd, (struct sockaddr *) &address, sizeof address);
    }
    if (bind_result < 0 || listen(fd, SOMAXCONN) < 0) {
        int saved_errno = errno;
        close(fd);
        errno = saved_errno;
        return -1;
    }
    *socket_out = fd;
    return 0;
}

int net_listen(int port, int *socket_out) {
    if (try_listen(AF_INET6, port, socket_out) == 0)
        return 0;
    return try_listen(AF_INET, port, socket_out);
}
