
#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <stddef.h>
#include <sys/types.h>

#define MAX_COMMAND_SIZE 2048
#define MAX_OUTPUT_SIZE 65536
#define MAX_LINE_SIZE 4096

/* Returns a connected descriptor, or -1. Caller closes the descriptor. */
int connect_to_server(const char *host, const char *port);

/* Exact byte transfer: 0 on success, -1 on error or premature EOF.
 * Concurrent writers must hold the same mutex for the entire message,
 * including any header and binary payload. */
int send_all(int fd, const void *buffer, size_t length);

int recv_all(int fd, void *buffer, size_t length);

/* 0 on success, -1 on error or if line contains a newline. */
int send_line(int fd, const char *line);

/* Returns length excluding newline, or -1 on EOF, error, NUL or overflow.
 * On failure discard the connection; partial data is not a valid string. */
ssize_t recv_line(int fd, char *buffer, size_t capacity);

#endif
