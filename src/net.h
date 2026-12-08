#ifndef NET_H
#define NET_H

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

static inline int set_cloexec(int fd) {
    int flags = fcntl(fd, F_GETFD);
    if (flags == -1) return -1;
    return fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
}

static inline int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL);
    if (flags == -1) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

/* Server side: create listening TCP socket on all interfaces. Returns fd or -1. */
static inline int server_listen(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd == -1) {
        perror("socket");
        return -1;
    }

    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    set_cloexec(fd);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port        = htons((uint16_t)port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) == -1) {
        perror("bind");
        close(fd);
        return -1;
    }
    if (listen(fd, 64) == -1) {
        perror("listen");
        close(fd);
        return -1;
    }
    return fd;
}

/* Server side: accept one connection. Returns fd, or -1 on EINTR/EAGAIN/error. */
static inline int server_accept(int listen_fd) {
    int fd = accept(listen_fd, NULL, NULL);
    if (fd == -1) {
        return -1;
    }
    set_cloexec(fd);
    return fd;
}

/* Client/Worker side: connect to host:port. Returns fd on success, -1 on failure. */
static inline int client_connect(const char *host, int port) {
    char portstr[16];
    snprintf(portstr, sizeof(portstr), "%d", port);

    struct addrinfo hints, *res = NULL, *rp;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family   = AF_INET;
    hints.ai_socktype = SOCK_STREAM;

    if (getaddrinfo(host, portstr, &hints, &res) != 0) {
        return -1;
    }

    int fd = -1;
    for (rp = res; rp != NULL; rp = rp->ai_next) {
        fd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd == -1) continue;
        if (connect(fd, rp->ai_addr, rp->ai_addrlen) == 0) {
            break;
        }
        close(fd);
        fd = -1;
    }

    freeaddrinfo(res);
    if (fd != -1) {
        set_cloexec(fd);
    }
    return fd;
}

/* Write all bytes reliably on a blocking fd. Returns 0 on success, -1 on error. */
static inline int write_all(int fd, const void *buf, size_t len) {
    const char *p = (const char *)buf;
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = write(fd, p + sent, len - sent);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) return -1;
        sent += (size_t)n;
    }
    return 0;
}

/* Read one '\n'-terminated line into buf (strips '\n' and trailing '\r').
   Returns >0 if a line was read, 0 on clean EOF, -1 on error. */
static inline int read_line(int fd, char *buf, size_t size) {
    size_t n = 0;
    char ch;
    while (n < size - 1) {
        ssize_t r = read(fd, &ch, 1);
        if (r < 0) {
            if (errno == EINTR) continue;
            buf[n] = '\0';
            return -1;
        }
        if (r == 0) {
            buf[n] = '\0';
            return (n > 0) ? (int)n : 0;
        }
        if (ch == '\n') {
            if (n > 0 && buf[n - 1] == '\r') n--;
            buf[n] = '\0';
            return (n == 0) ? 1 : (int)n;
        }
        buf[n++] = ch;
    }
    buf[n] = '\0';
    return (int)n;
}

/* Read exact number of bytes on a blocking fd. Returns 0 on success, -1 on EOF/error. */
static inline int read_exact(int fd, void *buf, size_t len) {
    char *p = (char *)buf;
    size_t got = 0;
    while (got < len) {
        ssize_t r = read(fd, p + got, len - got);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) return -1;
        got += (size_t)r;
    }
    return 0;
}

#endif /* NET_H */
