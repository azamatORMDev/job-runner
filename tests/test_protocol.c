#define _POSIX_C_SOURCE 200809L
#include "../src/protocol.h"
#include <assert.h>
#include <dirent.h>
#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

/* Linker wrapping forces partial syscalls and EINTR without timing races. */
static int send_interrupt, recv_interrupt, send_calls;
ssize_t __real_send(int, const void *, size_t, int);
ssize_t __real_recv(int, void *, size_t, int);
ssize_t __wrap_send(int fd, const void *buf, size_t n, int flags)
{
    send_calls++;
    if (send_interrupt) { send_interrupt = 0; errno = EINTR; return -1; }
    if (n > 2) n = 2;
    return __real_send(fd, buf, n, flags);
}
ssize_t __wrap_recv(int fd, void *buf, size_t n, int flags)
{
    if (recv_interrupt) { recv_interrupt = 0; errno = EINTR; return -1; }
    if (n > 2) n = 2;
    return __real_recv(fd, buf, n, flags);
}
static int fd_count(void)
{
    DIR *d = opendir("/proc/self/fd");
    struct dirent *entry;
    int count = 0;
    assert(d);
    while ((entry = readdir(d))) if (entry->d_name[0] != '.') count++;
    closedir(d);
    return count;
}
int main(void)
{
    int s[2], before = fd_count();
    char line[16], bytes[8];
    const char binary[] = {'\0', (char)0xff, 'x'};
    signal(SIGPIPE, SIG_DFL);
    assert(socketpair(AF_UNIX, SOCK_STREAM, 0, s) == 0);
    send_interrupt = 1;
    assert(send_all(s[0], "abcdef", 6) == 0 && send_calls >= 4);
    recv_interrupt = 1;
    assert(recv_all(s[1], bytes, 6) == 0 && !memcmp(bytes, "abcdef", 6));
    assert(send_all(s[0], "first\nsecond\nOUTPUT 3\n", 22) == 0);
    assert(send_all(s[0], binary, sizeof binary) == 0);
    recv_interrupt = 1;
    assert(recv_line(s[1], line, sizeof line) == 5 && !strcmp(line, "first"));
    assert(recv_line(s[1], line, sizeof line) == 6 && !strcmp(line, "second"));
    assert(recv_line(s[1], line, sizeof line) == 8 && !strcmp(line, "OUTPUT 3"));
    assert(recv_all(s[1], bytes, 3) == 0 && !memcmp(bytes, binary, 3));
    assert(recv_all(s[1], bytes, 0) == 0 && send_all(s[0], bytes, 0) == 0);
    assert(send_line(s[0], "bad\nline") == -1);
    assert(send_all(s[0], "a\0b\n", 4) == 0);
    assert(recv_line(s[1], line, sizeof line) == -1);
    close(s[0]); close(s[1]);
    assert(socketpair(AF_UNIX, SOCK_STREAM, 0, s) == 0);
    assert(send_all(s[0], "123456789\n", 10) == 0);
    assert(recv_line(s[1], line, 5) == -1);
    close(s[0]); close(s[1]);
    assert(socketpair(AF_UNIX, SOCK_STREAM, 0, s) == 0);
    assert(send_all(s[0], "abc", 3) == 0);
    close(s[0]);
    assert(recv_line(s[1], line, sizeof line) == -1);
    assert(recv_all(s[1], bytes, 1) == -1);
    close(s[1]);
    assert(socketpair(AF_UNIX, SOCK_STREAM, 0, s) == 0);
    close(s[1]);
    assert(send_all(s[0], "x", 1) == -1);
    close(s[0]);
    assert(fd_count() == before);
    puts("protocol tests: PASS");
    return 0;
}
