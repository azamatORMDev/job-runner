#define _POSIX_C_SOURCE 200809L

#include "protocol.h"

#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

enum stop_reason {
    STOP_NONE,
    STOP_CANCEL,
    STOP_TIMEOUT,
    STOP_SHUTDOWN
};

struct job {
    char id[64];
    char command[MAX_COMMAND_SIZE + 1];
    long timeout;
    pid_t pid;
    enum stop_reason reason;
    struct job *next;
};

static int server_fd = -1;
static int signal_pipe[2] = {-1, -1};
static long capacity = 1;
static long active_jobs;
static int stopping;
static int socket_failed;
static pthread_mutex_t jobs_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t write_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t jobs_done = PTHREAD_COND_INITIALIZER;
static struct job *jobs;

static int set_close_on_exec(int fd)
{
    int flags = fcntl(fd, F_GETFD, 0);

    return flags == -1 ? -1 : fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
}

static int parse_number(const char *text, long minimum, long maximum, long *value)
{
    const unsigned char *p = (const unsigned char *)text;
    char *end;

    if (*p == '\0') return 0;
    while (*p != '\0') {
        if (!isdigit(*p)) return 0;
        p++;
    }
    errno = 0;
    *value = strtol(text, &end, 10);
    return errno == 0 && *end == '\0' &&
           *value >= minimum && *value <= maximum;
}

static int valid_job_id(const char *text)
{
    const unsigned char *p = (const unsigned char *)text;
    int nonzero = 0;

    if (strncmp(text, "T5-", 3) != 0) return 0;
    p += 3;
    if (!isdigit(*p)) return 0;
    while (isdigit(*p)) {
        if (*p != '0') nonzero = 1;
        p++;
    }
    return *p == '\0' && nonzero;
}

static double monotonic_seconds(void)
{
    struct timespec now;

    if (clock_gettime(CLOCK_MONOTONIC, &now) == -1) return 0.0;
    return (double)now.tv_sec + (double)now.tv_nsec / 1000000000.0;
}

static void signal_handler(int signo)
{
    unsigned char byte = (unsigned char)signo;

    if (signal_pipe[1] >= 0) {
        ssize_t unused = write(signal_pipe[1], &byte, 1);
        (void)unused;
    }
}

static int install_signal_handlers(void)
{
    struct sigaction action;
    int flags;

    if (pipe(signal_pipe) == -1 ||
        set_close_on_exec(signal_pipe[0]) == -1 ||
        set_close_on_exec(signal_pipe[1]) == -1) return -1;
    flags = fcntl(signal_pipe[0], F_GETFL, 0);
    if (flags == -1 || fcntl(signal_pipe[0], F_SETFL, flags | O_NONBLOCK) == -1)
        return -1;
    flags = fcntl(signal_pipe[1], F_GETFL, 0);
    if (flags == -1 || fcntl(signal_pipe[1], F_SETFL, flags | O_NONBLOCK) == -1)
        return -1;

    memset(&action, 0, sizeof action);
    action.sa_handler = signal_handler;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGTERM, &action, NULL) == -1 ||
        sigaction(SIGINT, &action, NULL) == -1) return -1;

    memset(&action, 0, sizeof action);
    action.sa_handler = SIG_IGN;
    sigemptyset(&action.sa_mask);
    return sigaction(SIGPIPE, &action, NULL);
}

static void kill_job_locked(struct job *job, enum stop_reason reason)
{
    if (job->reason == STOP_NONE) job->reason = reason;
    if (job->pid > 0) kill(-job->pid, SIGKILL);
}

static void stop_all_jobs(enum stop_reason reason, int failed)
{
    struct job *job;

    pthread_mutex_lock(&jobs_mutex);
    stopping = 1;
    if (failed) socket_failed = 1;
    for (job = jobs; job != NULL; job = job->next)
        kill_job_locked(job, reason);
    pthread_mutex_unlock(&jobs_mutex);
    if (failed && server_fd >= 0) shutdown(server_fd, SHUT_RDWR);
}

static void wake_main(void)
{
    unsigned char byte = 0;
    ssize_t unused;

    if (signal_pipe[1] < 0) return;
    unused = write(signal_pipe[1], &byte, 1);
    (void)unused;
}

static void fail_connection(void)
{
    stop_all_jobs(STOP_SHUTDOWN, 1);
    wake_main();
}

static void remove_job(struct job *target)
{
    struct job **link;

    pthread_mutex_lock(&jobs_mutex);
    for (link = &jobs; *link != NULL; link = &(*link)->next) {
        if (*link == target) {
            *link = target->next;
            active_jobs--;
            break;
        }
    }
    if (active_jobs == 0) pthread_cond_broadcast(&jobs_done);
    pthread_mutex_unlock(&jobs_mutex);
    free(target);
}

static void append_output(unsigned char *output, size_t *stored,
                          const unsigned char *data, size_t length)
{
    size_t available = MAX_OUTPUT_SIZE - *stored;
    size_t copy = length < available ? length : available;

    if (copy > 0) {
        memcpy(output + *stored, data, copy);
        *stored += copy;
    }
}

static int drain_pipe(int fd, unsigned char *output, size_t *stored, int *eof)
{
    unsigned char buffer[4096];

    for (;;) {
        ssize_t count = read(fd, buffer, sizeof buffer);
        if (count > 0) {
            append_output(output, stored, buffer, (size_t)count);
            continue;
        }
        if (count == 0) {
            *eof = 1;
            return 0;
        }
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) return 0;
        return -1;
    }
}

static int send_result(const struct job *job, enum stop_reason reason,
                       int wait_status, const unsigned char *output,
                       size_t output_length)
{
    char header[MAX_LINE_SIZE];
    int length;

    if (reason == STOP_CANCEL) {
        length = snprintf(header, sizeof header, "RESULT %s CANCELLED %zu",
                          job->id, output_length);
    } else if (reason == STOP_TIMEOUT) {
        length = snprintf(header, sizeof header, "RESULT %s KILLED TIMEOUT %zu",
                          job->id, output_length);
    } else if (reason == STOP_SHUTDOWN) {
        length = snprintf(header, sizeof header, "RESULT %s KILLED SIGNAL 9 %zu",
                          job->id, output_length);
    } else if (WIFEXITED(wait_status)) {
        length = snprintf(header, sizeof header, "RESULT %s DONE %d %zu",
                          job->id, WEXITSTATUS(wait_status), output_length);
    } else if (WIFSIGNALED(wait_status)) {
        length = snprintf(header, sizeof header, "RESULT %s KILLED SIGNAL %d %zu",
                          job->id, WTERMSIG(wait_status), output_length);
    } else {
        return -1;
    }
    if (length < 0 || (size_t)length >= sizeof header) return -1;

    pthread_mutex_lock(&write_mutex);
    pthread_mutex_lock(&jobs_mutex);
    if (socket_failed) {
        pthread_mutex_unlock(&jobs_mutex);
        pthread_mutex_unlock(&write_mutex);
        return -1;
    }
    pthread_mutex_unlock(&jobs_mutex);
    if (send_line(server_fd, header) == -1 ||
        send_all(server_fd, output, output_length) == -1) {
        pthread_mutex_unlock(&write_mutex);
        fail_connection();
        return -1;
    }
    pthread_mutex_unlock(&write_mutex);
    return 0;
}

static void *run_job(void *argument)
{
    struct job *job = argument;
    unsigned char *output = NULL;
    size_t output_length = 0;
    int pipe_fd[2] = {-1, -1};
    int flags;
    int wait_status = 0;
    int reaped = 0;
    int eof = 0;
    int internal_error = 0;
    double deadline;
    double reaped_at = 0.0;
    enum stop_reason reason;
    pid_t pid;

    output = malloc(MAX_OUTPUT_SIZE);
    if (output == NULL || pipe(pipe_fd) == -1 ||
        set_close_on_exec(pipe_fd[0]) == -1 ||
        set_close_on_exec(pipe_fd[1]) == -1) {
        internal_error = 1;
        goto finish;
    }

    pthread_mutex_lock(&jobs_mutex);
    reason = job->reason;
    pthread_mutex_unlock(&jobs_mutex);
    if (reason != STOP_NONE) goto no_child;

    pid = fork();
    if (pid == -1) {
        internal_error = 1;
        goto finish;
    }
    if (pid == 0) {
        struct sigaction default_action;

        setpgid(0, 0);
        close(pipe_fd[0]);
        if (dup2(pipe_fd[1], STDOUT_FILENO) == -1 ||
            dup2(pipe_fd[1], STDERR_FILENO) == -1) _exit(127);
        close(pipe_fd[1]);
        memset(&default_action, 0, sizeof default_action);
        default_action.sa_handler = SIG_DFL;
        sigemptyset(&default_action.sa_mask);
        sigaction(SIGPIPE, &default_action, NULL);
        execl("/bin/sh", "sh", "-c", job->command, (char *)NULL);
        _exit(127);
    }

    close(pipe_fd[1]);
    pipe_fd[1] = -1;
    setpgid(pid, pid);
    flags = fcntl(pipe_fd[0], F_GETFL, 0);
    if (flags == -1 || fcntl(pipe_fd[0], F_SETFL, flags | O_NONBLOCK) == -1) {
        kill(-pid, SIGKILL);
        waitpid(pid, &wait_status, 0);
        internal_error = 1;
        goto finish;
    }

    pthread_mutex_lock(&jobs_mutex);
    job->pid = pid;
    if (job->reason != STOP_NONE) kill(-pid, SIGKILL);
    pthread_mutex_unlock(&jobs_mutex);
    deadline = monotonic_seconds() + (double)job->timeout;

    while (!reaped || !eof) {
        struct pollfd poll_fd;
        pid_t waited;
        double now = monotonic_seconds();

        pthread_mutex_lock(&jobs_mutex);
        if (!reaped && job->reason == STOP_NONE && now >= deadline) {
            job->reason = STOP_TIMEOUT;
            kill(-pid, SIGKILL);
        }
        pthread_mutex_unlock(&jobs_mutex);

        if (drain_pipe(pipe_fd[0], output, &output_length, &eof) == -1) {
            internal_error = 1;
            kill(-pid, SIGKILL);
        }
        if (!reaped) {
            do {
                waited = waitpid(pid, &wait_status, WNOHANG);
            } while (waited == -1 && errno == EINTR);
            if (waited == pid) {
                reaped = 1;
                reaped_at = monotonic_seconds();
                kill(-pid, SIGKILL);
            } else if (waited == -1) {
                internal_error = 1;
                reaped = 1;
                reaped_at = monotonic_seconds();
            }
        }
        if (reaped && !eof && monotonic_seconds() - reaped_at >= 0.25) break;
        if (reaped && eof) break;

        poll_fd.fd = pipe_fd[0];
        poll_fd.events = POLLIN | POLLHUP;
        poll_fd.revents = 0;
        if (poll(&poll_fd, 1, 20) == -1 && errno != EINTR) {
            internal_error = 1;
            kill(-pid, SIGKILL);
        }
    }

    if (!reaped) {
        do {
            pid = waitpid(job->pid, &wait_status, 0);
        } while (pid == -1 && errno == EINTR);
        if (pid == -1) internal_error = 1;
    }
    if (pipe_fd[0] >= 0) {
        drain_pipe(pipe_fd[0], output, &output_length, &eof);
        close(pipe_fd[0]);
        pipe_fd[0] = -1;
    }

    pthread_mutex_lock(&jobs_mutex);
    job->pid = 0;
    reason = job->reason;
    pthread_mutex_unlock(&jobs_mutex);
    if (!internal_error) send_result(job, reason, wait_status, output, output_length);
    goto finish;

no_child:
    wait_status = 0;
    send_result(job, reason, wait_status, output, 0);

finish:
    if (pipe_fd[0] >= 0) close(pipe_fd[0]);
    if (pipe_fd[1] >= 0) close(pipe_fd[1]);
    if (internal_error) fail_connection();
    free(output);
    remove_job(job);
    return NULL;
}

static struct job *find_job_locked(const char *id)
{
    struct job *job;

    for (job = jobs; job != NULL; job = job->next)
        if (strcmp(job->id, id) == 0) return job;
    return NULL;
}

static int start_job(const char *id, long timeout, const char *command)
{
    struct job *job;
    pthread_t thread;
    pthread_attr_t attributes;
    int result;

    job = calloc(1, sizeof *job);
    if (job == NULL) return -1;
    snprintf(job->id, sizeof job->id, "%s", id);
    snprintf(job->command, sizeof job->command, "%s", command);
    job->timeout = timeout;

    pthread_mutex_lock(&jobs_mutex);
    if (stopping || active_jobs >= capacity || find_job_locked(id) != NULL) {
        pthread_mutex_unlock(&jobs_mutex);
        free(job);
        return -1;
    }
    job->next = jobs;
    jobs = job;
    active_jobs++;
    pthread_mutex_unlock(&jobs_mutex);

    if (pthread_attr_init(&attributes) != 0) {
        remove_job(job);
        return -1;
    }
    if (pthread_attr_setdetachstate(&attributes, PTHREAD_CREATE_DETACHED) != 0) {
        pthread_attr_destroy(&attributes);
        remove_job(job);
        return -1;
    }
    result = pthread_create(&thread, &attributes, run_job, job);
    pthread_attr_destroy(&attributes);
    if (result != 0) {
        remove_job(job);
        return -1;
    }
    return 0;
}

static int parse_run(char *line, char **id, long *timeout, char **command)
{
    char *space;
    char *timeout_text;

    if (strncmp(line, "RUN ", 4) != 0) return 0;
    *id = line + 4;
    space = strchr(*id, ' ');
    if (space == NULL) return 0;
    *space++ = '\0';
    timeout_text = space;
    space = strchr(timeout_text, ' ');
    if (space == NULL) return 0;
    *space++ = '\0';
    *command = space;
    return valid_job_id(*id) && strlen(*id) < sizeof ((struct job *)0)->id &&
           parse_number(timeout_text, 1, INT_MAX, timeout) &&
           **command != '\0' && strlen(*command) <= MAX_COMMAND_SIZE;
}

static int handle_message(char *line)
{
    char *id;
    char *command;
    long timeout;
    struct job *job;

    if (parse_run(line, &id, &timeout, &command))
        return start_job(id, timeout, command);

    if (strncmp(line, "CANCEL ", 7) != 0) return -1;
    id = line + 7;
    if (!valid_job_id(id) || strlen(id) >= sizeof ((struct job *)0)->id ||
        strchr(id, ' ') != NULL) return -1;
    pthread_mutex_lock(&jobs_mutex);
    job = find_job_locked(id);
    if (job == NULL) {
        pthread_mutex_unlock(&jobs_mutex);
        return -1;
    }
    kill_job_locked(job, STOP_CANCEL);
    pthread_mutex_unlock(&jobs_mutex);
    return 0;
}

static int receive_registration_response(char *buffer, size_t capacity)
{
    struct pollfd descriptors[2];
    size_t used = 0;

    for (;;) {
        int ready;
        char byte;
        ssize_t count;

        descriptors[0].fd = server_fd;
        descriptors[0].events = POLLIN;
        descriptors[0].revents = 0;
        descriptors[1].fd = signal_pipe[0];
        descriptors[1].events = POLLIN;
        descriptors[1].revents = 0;
        do {
            ready = poll(descriptors, 2, -1);
        } while (ready == -1 && errno == EINTR);
        if (ready == -1) return -1;

        if (descriptors[1].revents & POLLIN) {
            unsigned char bytes[32];
            while (read(signal_pipe[0], bytes, sizeof bytes) > 0) {}
            return 1;
        }
        if (descriptors[0].revents & POLLIN) {
            count = recv(server_fd, &byte, 1, MSG_DONTWAIT);
            if (count == 1) {
                if (byte == '\0' || (byte != '\n' && used >= capacity - 1))
                    return -1;
                if (byte == '\n') {
                    buffer[used] = '\0';
                    return 0;
                }
                buffer[used++] = byte;
                continue;
            }
            if (count == 0) return -1;
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
                continue;
            return -1;
        }
        if (descriptors[0].revents & (POLLERR | POLLHUP | POLLNVAL)) return -1;
    }
}

static int receive_messages(void)
{
    struct pollfd descriptors[2];
    char line[MAX_LINE_SIZE];
    size_t used = 0;

    for (;;) {
        int ready;
        unsigned char incoming[1024];
        ssize_t count;
        size_t i;

        descriptors[0].fd = server_fd;
        descriptors[0].events = POLLIN;
        descriptors[0].revents = 0;
        descriptors[1].fd = signal_pipe[0];
        descriptors[1].events = POLLIN;
        descriptors[1].revents = 0;
        do {
            ready = poll(descriptors, 2, -1);
        } while (ready == -1 && errno == EINTR);
        if (ready == -1) return -1;

        if (descriptors[1].revents & POLLIN) {
            unsigned char bytes[32];
            while (read(signal_pipe[0], bytes, sizeof bytes) > 0) {}
            pthread_mutex_lock(&jobs_mutex);
            ready = socket_failed;
            pthread_mutex_unlock(&jobs_mutex);
            if (!ready) stop_all_jobs(STOP_SHUTDOWN, 0);
            return ready ? -1 : 0;
        }

        if (descriptors[0].revents & (POLLERR | POLLHUP | POLLNVAL)) return -1;
        if (!(descriptors[0].revents & POLLIN)) continue;
        count = recv(server_fd, incoming, sizeof incoming, MSG_DONTWAIT);
        if (count == 0) return -1;
        if (count < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
                continue;
            return -1;
        }
        for (i = 0; i < (size_t)count; i++) {
            if (incoming[i] == '\0') return -1;
            if (incoming[i] == '\n') {
                line[used] = '\0';
                if (handle_message(line) == -1) return -1;
                used = 0;
            } else {
                if (used >= sizeof line - 1) return -1;
                line[used++] = (char)incoming[i];
            }
        }
    }
}

static void wait_for_jobs(void)
{
    pthread_mutex_lock(&jobs_mutex);
    while (active_jobs > 0) pthread_cond_wait(&jobs_done, &jobs_mutex);
    pthread_mutex_unlock(&jobs_mutex);
}

int main(int argc, char **argv)
{
    char registration[64];
    char response[MAX_LINE_SIZE];
    long parsed_capacity = 1;
    struct timeval send_timeout;
    int handshake;
    int result;

    if (argc != 3 && argc != 4) return 1;
    if (argc == 4 && !parse_number(argv[3], 1, INT_MAX, &parsed_capacity))
        return 1;
    capacity = parsed_capacity;
    if (install_signal_handlers() == -1) return 1;

    server_fd = connect_to_server(argv[1], argv[2]);
    if (server_fd < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }
    if (set_close_on_exec(server_fd) == -1) {
        close(server_fd);
        return 1;
    }
    send_timeout.tv_sec = 0;
    send_timeout.tv_usec = 250000;
    if (setsockopt(server_fd, SOL_SOCKET, SO_SNDTIMEO,
                   &send_timeout, sizeof send_timeout) == -1) {
        close(server_fd);
        return 1;
    }
    snprintf(registration, sizeof registration, "WORKER %ld", capacity);
    if (send_line(server_fd, registration) == -1) {
        close(server_fd);
        return 1;
    }
    handshake = receive_registration_response(response, sizeof response);
    if (handshake != 0 || strcmp(response, "OK") != 0) {
        close(server_fd);
        close(signal_pipe[0]);
        close(signal_pipe[1]);
        return handshake == 1 ? 0 : 1;
    }
    printf("worker: connected to %s:%s, K=%ld\n", argv[1], argv[2], capacity);
    fflush(stdout);

    result = receive_messages();
    pthread_mutex_lock(&jobs_mutex);
    if (!stopping) {
        pthread_mutex_unlock(&jobs_mutex);
        stop_all_jobs(STOP_SHUTDOWN, 1);
    } else {
        pthread_mutex_unlock(&jobs_mutex);
    }
    wait_for_jobs();
    close(server_fd);
    close(signal_pipe[0]);
    close(signal_pipe[1]);
    return result == 0 ? 0 : 1;
}
