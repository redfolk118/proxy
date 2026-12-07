#ifndef NET_H
#define NET_H
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

enum { NET_OK = 0, NET_TIMEOUT = -1, NET_SHUTDOWN = -2, NET_ERR = -3, NET_DNS = -5, NET_CONNFAIL = -6 };

int net_init(void);

void net_close(void);

void net_wake_all(void);

int net_shutdown_fd(void);

void net_notify(int fd);

int64_t net_now_ms(void);

int net_wait(int fd, short events, int timeout_ms);

int net_recv(int fd, void *buffer, size_t capacity, int timeout_ms, size_t *bytes_received);

int net_send_all(int fd, const void *buffer, size_t remaining_length, int timeout_ms);

int net_connect(const char *host, const char *port, int timeout_ms, int *socket_out);

int net_listen(int port, int *socket_out);

#endif
