
#define _POSIX_C_SOURCE 200809L

#include "protocol.h"

#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <sys/socket.h>
#include <netdb.h>


// Connect to the server using TCP
int connect_to_server(const char *host, const char *port) {
    struct addrinfo hints;
    struct addrinfo *result;
    struct addrinfo *p;

    int fd = -1;

    memset(&hints, 0, sizeof(hints));

    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    if (getaddrinfo(host, port, &hints, &result) != 0) {
        return -1;
    }

    for (p = result; p != NULL; p = p->ai_next) {
        fd = socket(p->ai_family,
                    p->ai_socktype,
                    p->ai_protocol);

        if (fd == -1) {
            continue;
        }

        if (connect(fd, p->ai_addr, p->ai_addrlen) == 0) {
            break;
        }

        close(fd);
        fd = -1;
    }

    freeaddrinfo(result);

    return fd;
}


// Send exactly length bytes
int send_all(int fd, const void *buffer, size_t length) {
    const char *data = buffer;
    size_t total = 0;

    while (total < length) {
        ssize_t sent = send(fd,
                            data + total,
                            length - total,
                            MSG_NOSIGNAL);

        if (sent < 0) {
            if (errno == EINTR) {
                continue;
            }

            return -1;
        }

        if (sent == 0) {
            return -1;
        }

        total += (size_t) sent;
    }

    return 0;
}


// Receive exactly length bytes
int recv_all(int fd, void *buffer, size_t length) {
    char *data = buffer;
    size_t total = 0;

    while (total < length) {
        ssize_t received = recv(fd,
                                data + total,
                                length - total,
                                0);

        if (received < 0) {
            if (errno == EINTR) {
                continue;
            }

            return -1;
        }

        if (received == 0) {
            return -1;
        }

        total += (size_t) received;
    }

    return 0;
}


// Send a newline-terminated message
int send_line(int fd, const char *line) {
    if (strchr(line, '\n') != NULL) {
        return -1;
    }

    if (send_all(fd, line, strlen(line)) == -1) {
        return -1;
    }

    return send_all(fd, "\n", 1);
}


// Receive one complete newline-terminated message
ssize_t recv_line(int fd, char *buffer, size_t capacity) {
    size_t total = 0;
    char ch;

    if (capacity == 0) {
        return -1;
    }

    buffer[0] = '\0';

    while (1) {
        ssize_t received = recv(fd, &ch, 1, 0);

        if (received < 0) {
            if (errno == EINTR) {
                continue;
            }

            return -1;
        }

        if (received == 0) {
            return -1;
        }

        if (ch == '\n') {
            buffer[total] = '\0';
            return (ssize_t) total;
        }

        if (ch == '\0') {
            return -1;
        }

        if (total >= capacity - 1) {
            return -1;
        }

        buffer[total++] = ch;
    }
}
