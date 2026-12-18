#define _POSIX_C_SOURCE 200809L

#include "protocol.h"
#include "journal.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define PRIORITY_AGING_SECONDS 5
#define JOB_ID_SIZE 64

enum job_state {
    JOB_QUEUED,
    JOB_RUNNING,
    JOB_DONE,
    JOB_KILLED_TIMEOUT,
    JOB_KILLED_SIGNAL,
    JOB_CANCELLED
};

struct worker;

struct job {
    char id[JOB_ID_SIZE];
    char command[MAX_COMMAND_SIZE + 1];
    int timeout;
    int priority;
    uint64_t sequence;
    time_t queued_at;
    enum job_state state;
    int exit_code;
    int signal_number;
    int cancel_requested;
    struct worker *worker;
    struct job *next;
};

struct worker {
    int fd;
    int capacity;
    int busy;
    int alive;
    pthread_mutex_t write_mutex;
    struct worker *next;
};

struct connection {
    int fd;
};

struct parsed_result {
    char id[JOB_ID_SIZE];
    enum job_state state;
    int exit_code;
    int signal_number;
    size_t output_length;
};

static pthread_mutex_t jobs_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t jobs_changed = PTHREAD_COND_INITIALIZER;
static struct job *jobs;
static struct worker *workers;
static uint64_t next_job_number = 1;
static uint64_t next_sequence = 1;
static int journal_fd = -1;
static volatile sig_atomic_t listener_fd = -1;
static volatile sig_atomic_t stop_requested;

static void request_stop(void)
{
    stop_requested = 1;
    if (listener_fd >= 0) {
        int fd = listener_fd;
        listener_fd = -1;
        close(fd);
    }
}

static void handle_signal(int signal_number)
{
    int fd;
    (void)signal_number;
    stop_requested = 1;
    fd = listener_fd;
    listener_fd = -1;
    if (fd >= 0)
        close(fd);
}

static int parse_number(const char *text, long min, long max, long *value)
{
    const unsigned char *p = (const unsigned char *)text;
    char *end;

    if (*p == '\0')
        return 0;
    for (; *p; p++)
        if (!isdigit(*p))
            return 0;

    errno = 0;
    *value = strtol(text, &end, 10);
    return errno == 0 && *end == '\0' && *value >= min && *value <= max;
}

static int parse_job_id(const char *id, uint64_t *number)
{
    long parsed;

    if (strncmp(id, "T5-", 3) != 0 ||
        !parse_number(id + 3, 1, LONG_MAX, &parsed))
        return 0;
    if (number)
        *number = (uint64_t)parsed;
    return 1;
}

static struct job *find_job_locked(const char *id)
{
    struct job *job;

    for (job = jobs; job; job = job->next)
        if (strcmp(job->id, id) == 0)
            return job;
    return NULL;
}

static const char *state_text(const struct job *job, char *buffer, size_t size)
{
    switch (job->state) {
    case JOB_QUEUED: return "QUEUED";
    case JOB_RUNNING: return "RUNNING";
    case JOB_DONE:
        snprintf(buffer, size, "DONE %d", job->exit_code);
        return buffer;
    case JOB_KILLED_TIMEOUT: return "KILLED TIMEOUT";
    case JOB_KILLED_SIGNAL:
        snprintf(buffer, size, "KILLED SIGNAL %d", job->signal_number);
        return buffer;
    case JOB_CANCELLED: return "CANCELLED";
    }
    return "QUEUED";
}

static int parse_state_text(const char *text, struct job *job)
{
    long value;

    if (strcmp(text, "QUEUED") == 0) {
        job->state = JOB_QUEUED;
    } else if (strcmp(text, "RUNNING") == 0) {
        job->state = JOB_RUNNING;
    } else if (strcmp(text, "CANCELLED") == 0) {
        job->state = JOB_CANCELLED;
    } else if (strcmp(text, "KILLED TIMEOUT") == 0) {
        job->state = JOB_KILLED_TIMEOUT;
    } else if (strncmp(text, "DONE ", 5) == 0 &&
               parse_number(text + 5, 0, 255, &value)) {
        job->state = JOB_DONE;
        job->exit_code = (int)value;
    } else if (strncmp(text, "KILLED SIGNAL ", 14) == 0 &&
               parse_number(text + 14, 1, INT_MAX, &value)) {
        job->state = JOB_KILLED_SIGNAL;
        job->signal_number = (int)value;
    } else {
        return 0;
    }
    return 1;
}

static void set_state_memory(struct job *job, enum job_state state,
                             int exit_code, int signal_number)
{
    if (job->state == JOB_RUNNING && state != JOB_RUNNING && job->worker) {
        if (job->worker->busy > 0)
            job->worker->busy--;
        job->worker = NULL;
    }
    job->state = state;
    job->exit_code = exit_code;
    job->signal_number = signal_number;
    if (state == JOB_QUEUED)
        job->queued_at = time(NULL);
}

static int persist_state_locked(struct job *job, enum job_state state,
                                int exit_code, int signal_number)
{
    char state_buffer[64];
    char line[JOURNAL_LINE];
    const char *text;

    switch (state) {
    case JOB_QUEUED: text = "QUEUED"; break;
    case JOB_RUNNING: text = "RUNNING"; break;
    case JOB_DONE:
        snprintf(state_buffer, sizeof state_buffer, "DONE %d", exit_code);
        text = state_buffer;
        break;
    case JOB_KILLED_TIMEOUT: text = "KILLED TIMEOUT"; break;
    case JOB_KILLED_SIGNAL:
        snprintf(state_buffer, sizeof state_buffer, "KILLED SIGNAL %d",
                 signal_number);
        text = state_buffer;
        break;
    case JOB_CANCELLED: text = "CANCELLED"; break;
    default: return -1;
    }

    if (snprintf(line, sizeof line, "STATE %s %s", job->id, text) >=
        (int)sizeof line || journal_append(journal_fd, line) < 0) {
        fprintf(stderr, "server: cannot persist state for %s\n", job->id);
        request_stop();
        return -1;
    }
    set_state_memory(job, state, exit_code, signal_number);
    pthread_cond_broadcast(&jobs_changed);
    return 0;
}

static struct job *new_job(const char *id, int timeout, int priority,
                           const char *command)
{
    struct job *job = calloc(1, sizeof *job);

    if (!job)
        return NULL;
    if (snprintf(job->id, sizeof job->id, "%s", id) >= (int)sizeof job->id) {
        free(job);
        return NULL;
    }
    memcpy(job->command, command, strlen(command) + 1);
    job->timeout = timeout;
    job->priority = priority;
    job->sequence = next_sequence++;
    job->queued_at = time(NULL);
    job->state = JOB_QUEUED;
    return job;
}

static int replay_submit(const char *line)
{
    char id[JOB_ID_SIZE];
    char *command;
    char *end;
    long timeout, priority;
    uint64_t number;
    int consumed = 0;
    struct job *job;

    if (sscanf(line, "SUBMIT %63s %ld %ld %n", id, &timeout, &priority,
               &consumed) != 3 || consumed <= 0 ||
        !parse_job_id(id, &number) || timeout < 1 || timeout > INT_MAX ||
        priority < 0 || priority > 9)
        return 0;
    command = (char *)line + consumed;
    end = command + strlen(command);
    while (end > command && (end[-1] == '\r' || end[-1] == '\n'))
        *--end = '\0';
    if (*command == '\0' || strlen(command) > MAX_COMMAND_SIZE ||
        find_job_locked(id))
        return 0;

    job = new_job(id, (int)timeout, (int)priority, command);
    if (!job)
        return -1;
    job->next = jobs;
    jobs = job;
    if (number >= next_job_number)
        next_job_number = number + 1;
    return 1;
}

static int replay_state(const char *line)
{
    char id[JOB_ID_SIZE];
    char state[64];
    struct job *job;
    int consumed = 0;
    char *text;

    if (sscanf(line, "STATE %63s %n", id, &consumed) != 1 ||
        consumed <= 0 || !parse_job_id(id, NULL))
        return 0;
    text = (char *)line + consumed;
    if (strlen(text) >= sizeof state)
        return 0;
    strcpy(state, text);
    job = find_job_locked(id);
    if (!job || !parse_state_text(state, job))
        return 0;
    if (job->state == JOB_QUEUED)
        job->queued_at = time(NULL);
    return 1;
}

static int replay_journal(void)
{
    char line[JOURNAL_LINE];
    int fd = journal_read_open("jobs.log");

    if (fd < 0 && errno != ENOENT) {
        perror("server: open jobs.log for reading");
        return -1;
    }
    if (fd >= 0) {
        while (journal_next(fd, line, sizeof line) == 1) {
            int rc = 0;
            if (strncmp(line, "SUBMIT ", 7) == 0)
                rc = replay_submit(line);
            else if (strncmp(line, "STATE ", 6) == 0)
                rc = replay_state(line);
            if (rc < 0) {
                journal_read_close(fd);
                return -1;
            }
        }
        journal_read_close(fd);
    }

    for (struct job *job = jobs; job; job = job->next) {
        if (job->state == JOB_RUNNING &&
            persist_state_locked(job, JOB_QUEUED, 0, 0) < 0)
            return -1;
    }
    return 0;
}

static int write_all_file(int fd, const unsigned char *data, size_t length)
{
    size_t total = 0;

    while (total < length) {
        ssize_t written = write(fd, data + total, length - total);
        if (written < 0 && errno == EINTR)
            continue;
        if (written <= 0)
            return -1;
        total += (size_t)written;
    }
    return 0;
}

static int store_output(const char *id, const unsigned char *data, size_t length)
{
    char temporary[128];
    char final[128];
    int fd, rc = -1;

    if (snprintf(final, sizeof final, "out/%s", id) >= (int)sizeof final ||
        snprintf(temporary, sizeof temporary, "out/%s.tmp.%ld", id,
                 (long)getpid()) >= (int)sizeof temporary)
        return -1;
    fd = open(temporary, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
        return -1;
    if (write_all_file(fd, data, length) == 0 && fsync(fd) == 0) {
        int close_result = close(fd);
        fd = -1;
        if (close_result == 0 && rename(temporary, final) == 0)
            rc = 0;
    } else {
        close(fd);
        fd = -1;
    }
    if (rc < 0)
        unlink(temporary);
    return rc;
}

static int parse_result_header(const char *line, struct parsed_result *result)
{
    char copy[MAX_LINE_SIZE];
    char *save = NULL;
    char *token;
    char *state;
    long value;

    if (strlen(line) >= sizeof copy)
        return 0;
    strcpy(copy, line);
    token = strtok_r(copy, " ", &save);
    if (!token || strcmp(token, "RESULT") != 0)
        return 0;
    token = strtok_r(NULL, " ", &save);
    if (!token || strlen(token) >= sizeof result->id ||
        !parse_job_id(token, NULL))
        return 0;
    strcpy(result->id, token);
    state = strtok_r(NULL, " ", &save);
    if (!state)
        return 0;

    if (strcmp(state, "DONE") == 0) {
        token = strtok_r(NULL, " ", &save);
        if (!token || !parse_number(token, 0, 255, &value))
            return 0;
        result->state = JOB_DONE;
        result->exit_code = (int)value;
        token = strtok_r(NULL, " ", &save);
    } else if (strcmp(state, "CANCELLED") == 0) {
        result->state = JOB_CANCELLED;
        token = strtok_r(NULL, " ", &save);
    } else if (strcmp(state, "KILLED") == 0) {
        token = strtok_r(NULL, " ", &save);
        if (!token)
            return 0;
        if (strcmp(token, "TIMEOUT") == 0) {
            result->state = JOB_KILLED_TIMEOUT;
            token = strtok_r(NULL, " ", &save);
        } else if (strcmp(token, "SIGNAL") == 0) {
            token = strtok_r(NULL, " ", &save);
            if (!token || !parse_number(token, 1, INT_MAX, &value))
                return 0;
            result->state = JOB_KILLED_SIGNAL;
            result->signal_number = (int)value;
            token = strtok_r(NULL, " ", &save);
        } else {
            return 0;
        }
    } else {
        return 0;
    }

    if (!token || !parse_number(token, 0, MAX_OUTPUT_SIZE, &value) ||
        strtok_r(NULL, " ", &save) != NULL)
        return 0;
    result->output_length = (size_t)value;
    return 1;
}

static void disconnect_worker_locked(struct worker *worker)
{
    if (!worker->alive)
        return;
    worker->alive = 0;
    if (worker->fd >= 0) {
        shutdown(worker->fd, SHUT_RDWR);
        close(worker->fd);
        worker->fd = -1;
    }
    for (struct job *job = jobs; job; job = job->next) {
        if (job->state == JOB_RUNNING && job->worker == worker)
            persist_state_locked(job, JOB_QUEUED, 0, 0);
    }
    pthread_cond_broadcast(&jobs_changed);
}

static void disconnect_worker(struct worker *worker)
{
    pthread_mutex_lock(&jobs_mutex);
    disconnect_worker_locked(worker);
    pthread_mutex_unlock(&jobs_mutex);
}

static int worker_send(struct worker *worker, const char *line)
{
    int rc;

    pthread_mutex_lock(&worker->write_mutex);
    rc = worker->alive && send_line(worker->fd, line) == 0 ? 0 : -1;
    pthread_mutex_unlock(&worker->write_mutex);
    return rc;
}

static void *scheduler_thread(void *unused)
{
    (void)unused;
    pthread_mutex_lock(&jobs_mutex);
    while (!stop_requested) {
        int dispatched = 0;
        time_t now = time(NULL);

        for (struct worker *worker = workers; worker && !stop_requested;
             worker = worker->next) {
            while (worker->alive && worker->busy < worker->capacity) {
                struct job *selected = NULL;
                int selected_priority = -1;

                for (struct job *job = jobs; job; job = job->next) {
                    if (job->state != JOB_QUEUED)
                        continue;
                    if (job->cancel_requested) {
                        if (store_output(job->id, NULL, 0) < 0 ||
                            persist_state_locked(job, JOB_CANCELLED, 0, 0) < 0)
                            request_stop();
                        continue;
                    }
                    int age = now > job->queued_at
                                  ? (int)((now - job->queued_at) /
                                          PRIORITY_AGING_SECONDS)
                                  : 0;
                    int effective = job->priority + age;
                    if (effective > 9)
                        effective = 9;
                    if (!selected || effective > selected_priority ||
                        (effective == selected_priority &&
                         job->sequence < selected->sequence)) {
                        selected = job;
                        selected_priority = effective;
                    }
                }
                if (!selected || stop_requested)
                    break;

                if (persist_state_locked(selected, JOB_RUNNING, 0, 0) < 0)
                    break;
                selected->worker = worker;
                worker->busy++;

                char message[MAX_LINE_SIZE];
                if (snprintf(message, sizeof message, "RUN %s %d %s",
                             selected->id, selected->timeout,
                             selected->command) >= (int)sizeof message ||
                    worker_send(worker, message) < 0) {
                    disconnect_worker_locked(worker);
                    break;
                }
                dispatched = 1;
            }
        }

        if (!dispatched && !stop_requested) {
            struct timespec deadline;
            clock_gettime(CLOCK_REALTIME, &deadline);
            deadline.tv_nsec += 100000000L;
            if (deadline.tv_nsec >= 1000000000L) {
                deadline.tv_sec++;
                deadline.tv_nsec -= 1000000000L;
            }
            pthread_cond_timedwait(&jobs_changed, &jobs_mutex, &deadline);
        }
    }
    pthread_mutex_unlock(&jobs_mutex);
    return NULL;
}

static struct worker *add_worker(int fd, int capacity)
{
    struct worker *worker = calloc(1, sizeof *worker);

    if (!worker)
        return NULL;
    worker->fd = fd;
    worker->capacity = capacity;
    worker->alive = 1;
    if (pthread_mutex_init(&worker->write_mutex, NULL) != 0) {
        free(worker);
        return NULL;
    }
    pthread_mutex_lock(&jobs_mutex);
    worker->next = workers;
    workers = worker;
    pthread_cond_broadcast(&jobs_changed);
    pthread_mutex_unlock(&jobs_mutex);
    return worker;
}

static int send_client_line(int fd, const char *line)
{
    return send_line(fd, line);
}

static int valid_single_id_request(const char *line, const char *verb,
                                  char id[JOB_ID_SIZE])
{
    size_t verb_length = strlen(verb);
    const char *id_start;

    if (strncmp(line, verb, verb_length) != 0 || line[verb_length] != ' ')
        return 0;
    id_start = line + verb_length + 1;
    if (strlen(id_start) >= JOB_ID_SIZE ||
        strchr(id_start, ' ') != NULL ||
        !parse_job_id(id_start, NULL))
        return 0;
    strcpy(id, id_start);
    return 1;
}

static int parse_submit_request(const char *line, int *timeout, int *priority,
                                char command[MAX_COMMAND_SIZE + 1])
{
    const char *cursor = line;
    char first[32], second[32];
    size_t length;
    long timeout_value, priority_value;

    if (strncmp(cursor, "SUBMIT ", 7) != 0)
        return 0;
    cursor += 7;
    length = strcspn(cursor, " ");
    if (length == 0 || length >= sizeof first || cursor[length] != ' ')
        return 0;
    memcpy(first, cursor, length);
    first[length] = '\0';
    cursor += length + 1;

    length = strcspn(cursor, " ");
    if (length == 0 || length >= sizeof second || cursor[length] != ' ')
        return 0;
    memcpy(second, cursor, length);
    second[length] = '\0';
    cursor += length + 1;

    if (!parse_number(first, 1, INT_MAX, &timeout_value) ||
        !parse_number(second, 0, 9, &priority_value) ||
        *cursor == '\0' || strlen(cursor) > MAX_COMMAND_SIZE ||
        strchr(cursor, '\n') != NULL)
        return 0;
    *timeout = (int)timeout_value;
    *priority = (int)priority_value;
    strcpy(command, cursor);
    return 1;
}

static int send_output(int fd, const char *id)
{
    char path[128], header[64];
    unsigned char data[MAX_OUTPUT_SIZE];
    size_t total = 0;
    int file_fd;

    if (snprintf(path, sizeof path, "out/%s", id) >= (int)sizeof path)
        return -1;
    file_fd = open(path, O_RDONLY);
    if (file_fd < 0)
        return -1;
    while (total < sizeof data) {
        ssize_t count = read(file_fd, data + total, sizeof data - total);
        if (count < 0 && errno == EINTR)
            continue;
        if (count < 0) {
            close(file_fd);
            return -1;
        }
        if (count == 0)
            break;
        total += (size_t)count;
    }
    char extra;
    ssize_t extra_count;
    do {
        extra_count = read(file_fd, &extra, 1);
    } while (extra_count < 0 && errno == EINTR);
    close(file_fd);
    if (extra_count != 0)
        return -1;
    if (snprintf(header, sizeof header, "OUTPUT %zu", total) >=
            (int)sizeof header ||
        send_line(fd, header) < 0)
        return -1;
    return send_all(fd, data, total);
}

static int cancel_job(int fd, const char *id)
{
    char response[MAX_LINE_SIZE];

    pthread_mutex_lock(&jobs_mutex);
    struct job *job = find_job_locked(id);
    if (!job) {
        snprintf(response, sizeof response, "%s UNKNOWN", id);
    } else if (job->state != JOB_QUEUED && job->state != JOB_RUNNING) {
        snprintf(response, sizeof response, "%s ALREADY FINISHED", id);
    } else if (job->state == JOB_QUEUED) {
        if (store_output(job->id, NULL, 0) < 0 ||
            persist_state_locked(job, JOB_CANCELLED, 0, 0) < 0) {
            snprintf(response, sizeof response, "ERROR INTERNAL_ERROR");
        } else {
            snprintf(response, sizeof response, "%s CANCELLED", id);
        }
    } else {
        struct worker *cancel_sent_to = NULL;
        job->cancel_requested = 1;
        while (job->state == JOB_RUNNING && !stop_requested) {
            struct worker *worker = job->worker;
            if (worker && worker->alive && worker != cancel_sent_to) {
                char message[JOB_ID_SIZE + 16];
                snprintf(message, sizeof message, "CANCEL %s", id);
                if (worker_send(worker, message) < 0) {
                    disconnect_worker_locked(worker);
                } else {
                    cancel_sent_to = worker;
                }
            }
            if (job->state == JOB_RUNNING && !stop_requested)
                pthread_cond_wait(&jobs_changed, &jobs_mutex);
        }
        if (job->state == JOB_QUEUED) {
            if (store_output(job->id, NULL, 0) < 0 ||
                persist_state_locked(job, JOB_CANCELLED, 0, 0) < 0)
                snprintf(response, sizeof response, "ERROR INTERNAL_ERROR");
            else
                snprintf(response, sizeof response, "%s CANCELLED", id);
        } else if (job->state == JOB_CANCELLED) {
            snprintf(response, sizeof response, "%s CANCELLED", id);
        } else if (!stop_requested) {
            snprintf(response, sizeof response, "%s ALREADY FINISHED", id);
        } else {
            snprintf(response, sizeof response, "ERROR INTERNAL_ERROR");
        }
    }
    pthread_mutex_unlock(&jobs_mutex);
    return send_client_line(fd, response);
}

static void handle_client_request(int fd, const char *line)
{
    char response[MAX_LINE_SIZE];
    char id[JOB_ID_SIZE];

    if (strncmp(line, "SUBMIT ", 7) == 0) {
        char command[MAX_COMMAND_SIZE + 1];
        int timeout, priority;
        struct job *job;
        char new_id[JOB_ID_SIZE];
        if (!parse_submit_request(line, &timeout, &priority, command)) {
            send_client_line(fd, "ERROR INVALID_REQUEST");
            return;
        }

        pthread_mutex_lock(&jobs_mutex);
        if (next_job_number == 0 ||
            snprintf(new_id, sizeof new_id, "T5-%" PRIu64,
                     next_job_number) >= (int)sizeof new_id) {
            pthread_mutex_unlock(&jobs_mutex);
            send_client_line(fd, "ERROR INTERNAL_ERROR");
            return;
        }
        job = new_job(new_id, timeout, priority, command);
        if (!job) {
            pthread_mutex_unlock(&jobs_mutex);
            send_client_line(fd, "ERROR INTERNAL_ERROR");
            return;
        }
        char journal_line[JOURNAL_LINE];
        int length = snprintf(journal_line, sizeof journal_line,
                              "SUBMIT %s %d %d %s", job->id, timeout,
                              priority, command);
        if (length < 0 || length >= (int)sizeof journal_line ||
            journal_append(journal_fd, journal_line) < 0) {
            free(job);
            fprintf(stderr, "server: cannot persist submitted job\n");
            pthread_mutex_unlock(&jobs_mutex);
            send_client_line(fd, "ERROR INTERNAL_ERROR");
            request_stop();
            return;
        }
        job->next = jobs;
        jobs = job;
        next_job_number++;
        pthread_cond_broadcast(&jobs_changed);
        snprintf(response, sizeof response, "%s", job->id);
        pthread_mutex_unlock(&jobs_mutex);
        send_client_line(fd, response);
        return;
    }

    if (valid_single_id_request(line, "STATUS", id)) {
        pthread_mutex_lock(&jobs_mutex);
        struct job *job = find_job_locked(id);
        if (!job) {
            snprintf(response, sizeof response, "%s UNKNOWN", id);
        } else {
            char text[64];
            snprintf(response, sizeof response, "%s %s", id,
                     state_text(job, text, sizeof text));
        }
        pthread_mutex_unlock(&jobs_mutex);
        send_client_line(fd, response);
        return;
    }

    if (valid_single_id_request(line, "CANCEL", id)) {
        cancel_job(fd, id);
        return;
    }

    if (valid_single_id_request(line, "FETCH", id)) {
        pthread_mutex_lock(&jobs_mutex);
        struct job *job = find_job_locked(id);
        if (!job) {
            snprintf(response, sizeof response, "%s UNKNOWN", id);
            pthread_mutex_unlock(&jobs_mutex);
            send_client_line(fd, response);
        } else if (job->state == JOB_QUEUED || job->state == JOB_RUNNING) {
            snprintf(response, sizeof response, "%s NOT FINISHED", id);
            pthread_mutex_unlock(&jobs_mutex);
            send_client_line(fd, response);
        } else {
            pthread_mutex_unlock(&jobs_mutex);
            if (send_output(fd, id) < 0)
                send_client_line(fd, "ERROR INTERNAL_ERROR");
        }
        return;
    }

    send_client_line(fd, "ERROR INVALID_REQUEST");
}

static int parse_worker_capacity(const char *line, int *capacity)
{
    long value;
    const char *number;

    if (strncmp(line, "WORKER ", 7) != 0)
        return 0;
    number = line + 7;
    if (!parse_number(number, 1, INT_MAX, &value))
        return 0;
    *capacity = (int)value;
    return 1;
}

static void *connection_thread(void *argument)
{
    struct connection *connection = argument;
    int fd = connection->fd;
    char line[MAX_LINE_SIZE];
    ssize_t length = recv_line(fd, line, sizeof line);
    free(connection);

    if (length < 0) {
        close(fd);
        return NULL;
    }

    if (strncmp(line, "WORKER ", 7) == 0) {
        int capacity;
        if (!parse_worker_capacity(line, &capacity) ||
            send_client_line(fd, "OK") < 0) {
            close(fd);
            return NULL;
        }
        struct worker *worker = add_worker(fd, capacity);
        if (!worker) {
            close(fd);
            return NULL;
        }

        unsigned char output[MAX_OUTPUT_SIZE];
        while (!stop_requested) {
            struct parsed_result result = {0};
            length = recv_line(fd, line, sizeof line);
            if (length < 0 || !parse_result_header(line, &result))
                break;
            if (recv_all(fd, output, result.output_length) < 0)
                break;

            pthread_mutex_lock(&jobs_mutex);
            struct job *job = find_job_locked(result.id);
            if (!worker->alive || !job || job->state != JOB_RUNNING ||
                job->worker != worker ||
                store_output(result.id, output, result.output_length) < 0) {
                pthread_mutex_unlock(&jobs_mutex);
                break;
            }
            if (persist_state_locked(job, result.state, result.exit_code,
                                     result.signal_number) < 0) {
                pthread_mutex_unlock(&jobs_mutex);
                break;
            }
            pthread_mutex_unlock(&jobs_mutex);
        }
        disconnect_worker(worker);
        return NULL;
    }

    handle_client_request(fd, line);
    close(fd);
    return NULL;
}

static int create_listener(const char *port)
{
    struct sockaddr_in address;
    long port_number;
    int fd, enabled = 1;

    if (!parse_number(port, 1, 65535, &port_number))
        return -1;
    fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof enabled);
    memset(&address, 0, sizeof address);
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons((uint16_t)port_number);
    if (bind(fd, (struct sockaddr *)&address, sizeof address) < 0 ||
        listen(fd, 128) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

int main(int argc, char **argv)
{
    struct sigaction action;
    pthread_t scheduler;
    struct stat output_stat;

    if (argc != 2) {
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return 1;
    }
    if (stat("out", &output_stat) < 0) {
        if (errno != ENOENT || mkdir("out", 0755) < 0) {
            perror("server: create out directory");
            return 1;
        }
    } else if (!S_ISDIR(output_stat.st_mode)) {
        fprintf(stderr, "server: out is not a directory\n");
        return 1;
    }

    journal_fd = journal_open("jobs.log");
    if (journal_fd < 0) {
        perror("server: open jobs.log");
        return 1;
    }
    if (replay_journal() < 0) {
        close(journal_fd);
        return 1;
    }

    listener_fd = create_listener(argv[1]);
    if (listener_fd < 0) {
        perror("server: listen");
        close(journal_fd);
        return 1;
    }

    memset(&action, 0, sizeof action);
    action.sa_handler = handle_signal;
    sigemptyset(&action.sa_mask);
    sigaction(SIGTERM, &action, NULL);
    sigaction(SIGINT, &action, NULL);
    signal(SIGPIPE, SIG_IGN);

    if (pthread_create(&scheduler, NULL, scheduler_thread, NULL) != 0) {
        fprintf(stderr, "server: cannot start scheduler\n");
        close(listener_fd);
        close(journal_fd);
        return 1;
    }
    printf("server: listening on port %s\n", argv[1]);
    fflush(stdout);

    while (!stop_requested) {
        struct pollfd poll_fd = { .fd = listener_fd, .events = POLLIN };
        int ready = poll(&poll_fd, 1, 200);
        if (ready < 0) {
            if (errno == EINTR)
                continue;
            if (stop_requested)
                break;
            perror("server: poll");
            request_stop();
            break;
        }
        if (ready == 0)
            continue;
        if (poll_fd.revents & (POLLERR | POLLHUP | POLLNVAL)) {
            if (stop_requested)
                break;
            fprintf(stderr, "server: listening socket failed\n");
            request_stop();
            break;
        }

        int fd = accept(listener_fd, NULL, NULL);
        if (fd < 0) {
            if (errno == EINTR || stop_requested)
                continue;
            if (errno == EBADF || errno == EINVAL)
                break;
            perror("server: accept");
            continue;
        }
        struct connection *connection = malloc(sizeof *connection);
        pthread_t thread;
        if (!connection) {
            close(fd);
            continue;
        }
        connection->fd = fd;
        if (pthread_create(&thread, NULL, connection_thread, connection) != 0) {
            close(fd);
            free(connection);
            continue;
        }
        pthread_detach(thread);
    }

    request_stop();
    pthread_mutex_lock(&jobs_mutex);
    pthread_cond_broadcast(&jobs_changed);
    for (struct worker *worker = workers; worker; worker = worker->next) {
        if (worker->alive && worker->fd >= 0)
            shutdown(worker->fd, SHUT_RDWR);
    }
    pthread_mutex_unlock(&jobs_mutex);
    pthread_join(scheduler, NULL);
    printf("server: shutting down\n");
    fflush(stdout);
    close(journal_fd);
    return 0;
}