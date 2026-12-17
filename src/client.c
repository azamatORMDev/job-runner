#include "protocol.h"
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static int number(const char *s, long min, long max, long *out)
{
    char *end;
    const unsigned char *p = (const unsigned char *)s;
    if (!*p) return 0;
    for (; *p; p++) if (!isdigit(*p)) return 0;
    errno = 0;
    *out = strtol(s, &end, 10);
    return errno == 0 && *end == '\0' && *out >= min && *out <= max;
}

static int job_id(const char *s)
{
    const unsigned char *p = (const unsigned char *)s;
    int nonzero = 0;
    if (strncmp(s, "T5-", 3) != 0) return 0;
    p += 3;
    if (!isdigit(*p)) return 0;
    while (isdigit(*p)) {
        if (*p != '0') nonzero = 1;
        p++;
    }
    return *p == '\0' && nonzero;
}

static int status_text(const char *s)
{
    long n;
    return !strcmp(s, "QUEUED") || !strcmp(s, "RUNNING") ||
           !strcmp(s, "CANCELLED") || !strcmp(s, "KILLED TIMEOUT") ||
           (!strncmp(s, "DONE ", 5) && number(s + 5, 0, 255, &n)) ||
           (!strncmp(s, "KILLED SIGNAL ", 14) && number(s + 14, 1, INT_MAX, &n));
}

int main(int argc, char **argv)
{
    char request[MAX_LINE_SIZE], response[MAX_LINE_SIZE];
    char *verb, *id = NULL, *state;
    long timeout, priority = 0, length;
    int fd, rc = 1, n;
    unsigned char output[MAX_OUTPUT_SIZE];

    if (argc < 5) return 1;
    verb = argv[3];
    if (!strcmp(verb, "submit")) {
        if ((argc != 6 && argc != 7) || !argv[4][0] ||
            strlen(argv[4]) > MAX_COMMAND_SIZE || strchr(argv[4], '\n') ||
            !number(argv[5], 1, INT_MAX, &timeout) ||
            (argc == 7 && !number(argv[6], 0, 9, &priority))) return 1;
        n = snprintf(request, sizeof request, "SUBMIT %ld %ld %s", timeout, priority, argv[4]);
    } else {
        if (argc != 5 || !job_id(argv[4])) return 1;
        id = argv[4];
        if (!strcmp(verb, "status")) n = snprintf(request, sizeof request, "STATUS %s", id);
        else if (!strcmp(verb, "cancel")) n = snprintf(request, sizeof request, "CANCEL %s", id);
        else if (!strcmp(verb, "fetch")) n = snprintf(request, sizeof request, "FETCH %s", id);
        else return 1;
    }
    if (n < 0 || (size_t)n >= sizeof request) return 1;
    fd = connect_to_server(argv[1], argv[2]);
    if (fd < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }
    if (send_line(fd, request) < 0 || recv_line(fd, response, sizeof response) < 0) goto done;
    if (!strcmp(response, "ERROR INVALID_REQUEST") || !strcmp(response, "ERROR INTERNAL_ERROR")) {
        fprintf(stderr, "%s\n", response);
        goto done;
    }
    if (!id) {
        if (job_id(response)) {
            printf("%s\n", response);
            rc = 0;
        }
        goto done;
    }
    if (!strcmp(verb, "fetch") && !strncmp(response, "OUTPUT ", 7)) {
        if (!number(response + 7, 0, MAX_OUTPUT_SIZE, &length) ||
            recv_all(fd, output, (size_t)length) < 0) goto done;
        if (fwrite(output, 1, (size_t)length, stdout) != (size_t)length || fflush(stdout) == EOF) goto done;
        rc = 0;
        goto done;
    }
    n = (int)strlen(id);
    if (strncmp(response, id, (size_t)n) || response[n] != ' ') goto done;
    state = response + n + 1;
    if (!strcmp(state, "UNKNOWN")) { puts(response); rc = 2; }
    else if (!strcmp(verb, "fetch") && !strcmp(state, "NOT FINISHED")) fprintf(stderr, "%s\n", response);
    else if (!strcmp(verb, "cancel") && !strcmp(state, "ALREADY FINISHED")) puts(response);
    else if (!strcmp(verb, "cancel") && !strcmp(state, "CANCELLED")) { puts(response); rc = 0; }
    else if (!strcmp(verb, "status") && status_text(state)) { puts(response); rc = 0; }
done:
    close(fd);
    return rc;
}
