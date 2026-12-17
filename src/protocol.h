
#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <stddef.h>
#include <sys/types.h>

#define MAX_COMMAND_SIZE 2048
#define MAX_OUTPUT_SIZE 65536
#define MAX_LINE_SIZE 4096

int connect_to_server(const char *host, const char *port);

int send_all(int fd, const void *buffer, size_t length);

int recv_all(int fd, void *buffer, size_t length);

int send_line(int fd, const char *line);

ssize_t recv_line(int fd, char *buffer, size_t capacity);

#endif
