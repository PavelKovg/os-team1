#define _POSIX_C_SOURCE 200809L

#include "journal.h"
#include "protocol.h"
#include "scheduler_policy3.h"

#include <arpa/inet.h> // Provides byte-order conversion helpers (htonl, htons) between host and network byte order.
#include <errno.h> 
#include <fcntl.h>     // [DURABILITY] open() flags for the out/<id>.txt files.
#include <sys/stat.h>  // [DURABILITY] mkdir() for the out/ directory.
#include <limits.h> // Provides integer range limits for strict numeric validation
#include <netinet/in.h> // Provides IPv4/IPv6 address structures and constants
#include <pthread.h>
#include <signal.h> 
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h> // Provides dynamic memory management
#include <string.h>
#include <sys/socket.h> // Provides the socket API
#include <sys/types.h>  // Provides system types (such as ssize_t) used by OS and networking calls.
#include <unistd.h>     // Provides core POSIX system calls, notably close() for closing sockets and file descriptors.

#define SERVER_AGING_STEP 5

/* ====================================================================
 * [DURABILITY] Part 2: what was added to this file, and where.
 * Search for "[DURABILITY]" to find every line added or changed.
 *
 * The rule:  1. write the journal line (jobs.log)   2. change the table
 *            3. answer the client.  All under state_mutex.
 *
 *   - job_set_state_locked()  the ONE function that changes a job's state;
 *                             it writes the journal line first
 *   - save_output()           saves out/<id>.txt BEFORE the DONE line
 *   - load_output()           reads out/<id>.txt back after a restart
 *   - recover_from_journal()  replay of jobs.log at start (before listen)
 *   - handle_submit()         SUBMIT line written before the id is sent
 *   - handle_cancel()         "STATE <id> CANCELLED" written before the change
 *   - worker REPORT handling  output file, then journal line, then table
 *   - dispatcher / lost jobs  state changes go through job_set_state_locked
 *   - worker registration     OK|READY is sent before the worker is registered
 *   - main()                  mkdir out/, replay, then journal_open
 * Removed: srv_log() and remove_record_locked() (no longer needed).
 *
 * jobs.log: one line per change, only ever added at the end:
 *     SUBMIT <id> <timeout> <priority> <command>      job accepted
 *     STATE <id> RUNNING                              job handed to a worker
 *     STATE <id> DONE <exit code>                     job ended by itself
 *     STATE <id> KILLED TIMEOUT                       killed: time limit
 *     STATE <id> KILLED SIGNAL <n>                    killed by signal n
 *     STATE <id> CANCELLED                            cancelled by a client
 * A job lost together with its worker is NOT written: after a server
 * restart it is simply QUEUED again.
 * ==================================================================== */

/* Represents all lifecycle states a job can have on the server. */
typedef enum {
    JOB_QUEUED = 0,
    JOB_RUNNING,
    JOB_DONE,
    JOB_KILLED,
    JOB_CANCELLED
} JobState;

/* Stores server-side metadata, current state, output buffer, and worker binding for one job. */
typedef struct JobRecord {
    char id[32];
    int timeout;
    int priority;
    char command[4096];
    JobState state;
    int exit_code;
    int signal_num;
    int timed_out;
    int worker_lost;
    char *output;
    size_t output_len;
    int truncated;
    int worker_fd;
    pthread_mutex_t *worker_write_mutex;
    struct JobRecord *next;
} JobRecord;

/* Represents one connected worker, its slot capacity, active job count, and write mutex. */
typedef struct WorkerConn {
    int fd;
    int capacity;
    int active_jobs;
    pthread_mutex_t write_mutex;
    struct WorkerConn *next;
} WorkerConn;

/* Holds shared server state, scheduler queue, journal descriptor, locks, and active lists. */
typedef struct {
    Scheduler sched;
    int journal_fd;
    int listen_fd;
    pthread_mutex_t journal_mutex;
    pthread_mutex_t state_mutex;
    pthread_cond_t dispatch_cond;
    JobRecord *records;
    WorkerConn *workers;
    int team_num;
    int next_job_num;
    volatile sig_atomic_t running;
} ServerState;

/* Passes the server state pointer and accepted client socket descriptor to a handler thread. */
typedef struct {
    ServerState *srv;
    int conn_fd;
} ConnArg;

static ServerState *g_srv = NULL;

/* Handles SIGTERM by stopping the server loop, closing the listening socket, and waking threads. */
static void handle_sigterm(int sig)
{
    (void)sig;
    if (g_srv != NULL) {
        g_srv->running = 0;
        if (g_srv->listen_fd >= 0) {
            close(g_srv->listen_fd);
            g_srv->listen_fd = -1;
        }
        pthread_mutex_lock(&g_srv->state_mutex);
        pthread_cond_broadcast(&g_srv->dispatch_cond);
        pthread_mutex_unlock(&g_srv->state_mutex);
    }
}

/* Checks whether a job is in a terminal state so it cannot be overwritten later. */
static int is_final_state(JobState st)
{
    return st == JOB_DONE || st == JOB_KILLED || st == JOB_CANCELLED;
}

/* Sends all bytes in a buffer over a socket, retrying if interrupted by a signal. */
static int send_all(int fd, const void *data, size_t len)
{
    const char *p = (const char *)data;
    /* Loops until all bytes are transmitted or a socket error occurs. */
    while (len > 0) {
        ssize_t n = send(fd, p, len, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0)
            return -1;
        p += (size_t)n;
        len -= (size_t)n;
    }
    return 0;
}

/* Reads one newline-terminated line from a socket into a bounded buffer safely. */
static int read_line_checked(int fd, char *buf, size_t cap)
{
    size_t used = 0;
    if (!buf || cap == 0)
        return -1;
    /* Reads one byte at a time until '\n', EOF, or buffer capacity limit. */
    for (;;) {
        char c;
        ssize_t n = recv(fd, &c, 1, 0);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0)
            return -1;
        if (c == '\n') {
            if (used > 0 && buf[used - 1] == '\r')
                --used;
            buf[used] = '\0';
            return 0;
        }
        if (used + 1 >= cap)
            return -1;
        buf[used++] = c;
    }
}

/* Reads an exact number of raw bytes from a socket into a buffer. */
static int read_exact(int fd, void *data, size_t len)
{
    char *p = (char *)data;
    /* Loops until the requested byte count is read or the connection closes. */
    while (len > 0) {
        ssize_t n = recv(fd, p, len, 0);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0)
            return -1;
        p += (size_t)n;
        len -= (size_t)n;
    }
    return 0;
}

/* Strictly parses a base-10 integer string and validates that it lies within [min_v, max_v]. */
static int parse_int_strict(const char *s, int min_v, int max_v, int *out)
{
    char *end = NULL;
    long v;
    if (!s || *s == '\0' || !out)
        return -1;
    errno = 0;
    v = strtol(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0' || v < min_v || v > max_v)
        return -1;
    *out = (int)v;
    return 0;
}

/* Strictly parses an unsigned size string and ensures it does not exceed max_v. */
static int parse_size_strict(const char *s, size_t max_v, size_t *out)
{
    char *end = NULL;
    unsigned long long v;
    if (!s || *s == '\0' || *s == '-' || !out)
        return -1;
    errno = 0;
    v = strtoull(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0' || v > (unsigned long long)max_v)
        return -1;
    *out = (size_t)v;
    return 0;
}

/* Searches the server job table by job ID while state_mutex is held. */
static JobRecord *find_record_locked(ServerState *srv, const char *job_id)
{
    /* Scans the linked list of job records for a matching ID. */
    for (JobRecord *r = srv->records; r != NULL; r = r->next) {
        if (strcmp(r->id, job_id) == 0)
            return r;
    }
    return NULL;
}

/* Selects the connected worker with the highest number of free execution slots. */
static WorkerConn *pick_worker_locked(ServerState *srv)
{
    WorkerConn *best = NULL;
    int best_free = 0;

    /* Scans all active workers to find the one with the most free capacity. */
    for (WorkerConn *w = srv->workers; w != NULL; w = w->next) {
        int free_slots = w->capacity - w->active_jobs;
        if (free_slots > best_free) {
            best_free = free_slots;
            best = w;
        }
    }
    return best;
}

/* Unlinks a disconnected worker, closes its socket, destroys its mutex, and frees memory. */
static void remove_worker_locked(ServerState *srv, WorkerConn *w)
{
    WorkerConn **pp = &srv->workers;
    /* Finds and detaches the target worker node from the linked list. */
    while (*pp != NULL) {
        if (*pp == w) {
            *pp = w->next;
            break;
        }
        pp = &(*pp)->next;
    }
    close(w->fd);
    pthread_mutex_destroy(&w->write_mutex);
    free(w);
}

/* ------------------------------------------------------------------ */
/* [DURABILITY] the one state function, the output files, the replay. */
/* ------------------------------------------------------------------ */

/* [DURABILITY] THE one place where a job's state changes. The caller holds state_mutex.
 * Order: 1. the journal line is written   2. the table is changed.
 * The caller answers the client only after this returns.
 * Returns 0, or -1 if the journal write failed (nothing was changed). */
/* Persists a job state transition to jobs.log first and then updates the in-memory record. */
static int job_set_state_locked(ServerState *srv, JobRecord *rec, JobState st,
                                int exit_code, int sig_num, int timed_out)
{
    char line[JOURNAL_LINE];

    line[0] = '\0';
    if (st == JOB_RUNNING)
        snprintf(line, sizeof(line), "STATE %s RUNNING", rec->id);
    else if (st == JOB_DONE)
        snprintf(line, sizeof(line), "STATE %s DONE %d", rec->id, exit_code);
    else if (st == JOB_KILLED && timed_out)
        snprintf(line, sizeof(line), "STATE %s KILLED TIMEOUT", rec->id);
    else if (st == JOB_KILLED && sig_num > 0)
        snprintf(line, sizeof(line), "STATE %s KILLED SIGNAL %d", rec->id, sig_num);
    else if (st == JOB_CANCELLED)
        snprintf(line, sizeof(line), "STATE %s CANCELLED", rec->id);
    /* "Lost together with its worker" (and "could not be sent") are not
     * journalled: after a server restart such a job is QUEUED again. */

    if (line[0] != '\0' && journal_append(srv->journal_fd, line) != 0)
        return -1;

    rec->state = st;
    rec->exit_code = exit_code;
    rec->signal_num = sig_num;
    rec->timed_out = timed_out;
    return 0;
}

/* [DURABILITY] One file per job, out/<id>.txt. Written (and fsync'ed) BEFORE the job is
 * journalled as finished, so that fetch still works after a restart. */
/* Writes and fsyncs job output bytes to disk so they survive server restarts. */
static void save_output(const char *id, const char *data, size_t len)
{
    char path[64];
    int fd;

    mkdir("out", 0755);                      /* "already exists" is fine */
    snprintf(path, sizeof(path), "out/%s.txt", id);
    if (data == NULL || len == 0) {
        unlink(path);                        /* no output: remove an old file with this id */
        return;
    }
    fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        fprintf(stderr, "server: cannot write %s\n", path);
        return;
    }
    /* Writes the full output buffer to the file descriptor. */
    while (len > 0) {
        ssize_t w = write(fd, data, len);
        if (w < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        data += w;
        len -= (size_t)w;
    }
    fsync(fd);
    close(fd);
}

/* [DURABILITY] After a restart: reads out/<id>.txt back into the record, so fetch works. */
/* Loads saved job output from disk back into memory when recovering finished jobs. */
static void load_output(JobRecord *rec)
{
    char path[64];
    char *buf;
    size_t got = 0;
    int fd;

    snprintf(path, sizeof(path), "out/%s.txt", rec->id);
    fd = open(path, O_RDONLY);
    if (fd < 0)
        return;                              /* no file = empty output */
    buf = malloc(PROTO_MAX_OUTPUT);
    /* Reads saved output bytes from the file up to the maximum output limit. */
    while (buf != NULL && got < PROTO_MAX_OUTPUT) {
        ssize_t r = read(fd, buf + got, PROTO_MAX_OUTPUT - got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            break;
        got += (size_t)r;
    }
    close(fd);
    if (got == 0) {
        free(buf);
        return;
    }
    rec->output = buf;
    rec->output_len = got;
}

/* [DURABILITY] At start, BEFORE the journal is opened for adding and before listen():
 * read jobs.log from the top and repeat every line. Nothing is written to
 * the journal here (replay only changes the table). A line that is not
 * understood is skipped. A job whose last line is "RUNNING" had no final
 * line, so after the replay it goes back to QUEUED, as the assignment asks. */

/* what the replay found; main() prints it right AFTER the "listening" line */
static int g_recovered_jobs, g_recovered_final, g_recovered_queued;

/* Replays jobs.log at startup to restore job records, scheduler queue, and outputs. */
static void recover_from_journal(ServerState *srv)
{
    char line[JOURNAL_LINE];
    int r = journal_read_open("jobs.log");   /* -1 = no journal yet: fine */
    int n_jobs = 0, n_final = 0, n_queued = 0;

    /* Reads and applies each recorded journal event line by line. */
    while (journal_next(r, line, sizeof(line)) == 1) {
        char kind[32], id[32];

        if (sscanf(line, "%31s %31s", kind, id) != 2)
            continue;                        /* a line we do not understand is skipped */

        if (strcmp(kind, "SUBMIT") == 0) {
            int timeout, prio, team, num, off = 0;
            JobRecord *rec;
            Job *sjob;

            if (sscanf(line, "SUBMIT %31s %d %d %n", id, &timeout, &prio, &off) != 3 || off == 0)
                continue;
            if (sscanf(id, "T%d-%d", &team, &num) != 2 || find_record_locked(srv, id) != NULL)
                continue;
            rec = calloc(1, sizeof(*rec));
            sjob = calloc(1, sizeof(*sjob));
            if (!rec || !sjob ||
                proto_decode_field(line + off, rec->command, sizeof(rec->command)) != 0) {
                free(rec);
                free(sjob);
                continue;
            }
            snprintf(rec->id, sizeof(rec->id), "%s", id);
            rec->timeout = timeout;
            rec->priority = prio;
            rec->state = JOB_QUEUED;
            rec->worker_fd = -1;
            rec->next = srv->records;
            srv->records = rec;

            snprintf(sjob->id, sizeof(sjob->id), "%s", id);
            sjob->timeout = timeout;
            sjob->priority = prio;
            snprintf(sjob->command, sizeof(sjob->command), "%s", rec->command);
            if (scheduler_add(&srv->sched, sjob) != 0)
                free(sjob);

            /* new ids continue after the old ones: an id is never issued twice */
            if (team == srv->team_num && num >= srv->next_job_num)
                srv->next_job_num = num + 1;
        } else if (strcmp(kind, "STATE") == 0) {
            char what[16] = "", w1[16] = "", w2[16] = "";
            JobRecord *rec = find_record_locked(srv, id);
            int n = sscanf(line, "STATE %*s %15s %15s %15s", what, w1, w2);

            if (rec == NULL || n < 1)
                continue;
            if (strcmp(what, "RUNNING") == 0) {
                rec->state = JOB_RUNNING;    /* it stays in the scheduler queue: see below */
                continue;
            } else if (strcmp(what, "DONE") == 0 && n >= 2) {
                rec->state = JOB_DONE;
                rec->exit_code = atoi(w1);
            } else if (strcmp(what, "KILLED") == 0 && n >= 2 && strcmp(w1, "TIMEOUT") == 0) {
                rec->state = JOB_KILLED;
                rec->timed_out = 1;
                rec->exit_code = 124;
            } else if (strcmp(what, "KILLED") == 0 && n >= 3 && strcmp(w1, "SIGNAL") == 0) {
                rec->state = JOB_KILLED;
                rec->signal_num = atoi(w2);
                rec->exit_code = 128 + rec->signal_num;
            } else if (strcmp(what, "CANCELLED") == 0) {
                rec->state = JOB_CANCELLED;
            } else {
                continue;
            }
            free(scheduler_cancel(&srv->sched, id));   /* a finished job no longer waits */
        }
    }
    journal_read_close(r);

    /* Counts recovered jobs, resets interrupted RUNNING jobs to QUEUED, and loads outputs. */
    for (JobRecord *rec = srv->records; rec != NULL; rec = rec->next) {
        n_jobs++;
        if (rec->state == JOB_RUNNING)
            rec->state = JOB_QUEUED;         /* RUNNING goes back to QUEUED */
        if (rec->state == JOB_QUEUED) {
            n_queued++;
        } else if (is_final_state(rec->state)) {
            n_final++;
            load_output(rec);
        }
    }
    g_recovered_jobs = n_jobs;
    g_recovered_final = n_final;
    g_recovered_queued = n_queued;
}

/* Marks all running jobs assigned to a disconnected worker as KILLED without overwriting final states. */
static void mark_worker_jobs_lost_locked(ServerState *srv, WorkerConn *w)
{
    /* Iterates through job records to find running jobs owned by the lost worker. */
    for (JobRecord *r = srv->records; r != NULL; r = r->next) {
        if (r->state == JOB_RUNNING && r->worker_fd == w->fd && !is_final_state(r->state)) {
            /* [DURABILITY] was: r->state = JOB_KILLED; r->exit_code = 1;  (now one function) */
            job_set_state_locked(srv, r, JOB_KILLED, 1, 0, 0);
            r->worker_lost = 1;
            r->worker_fd = -1;
            r->worker_write_mutex = NULL;
            printf("server: job %s killed (worker lost)\n", r->id);
            fflush(stdout);
        }
    }
}

/* Background thread that matches queued jobs from the scheduler to available workers and logs dispatch details. */
static void *dispatcher_thread(void *arg)
{
    ServerState *srv = (ServerState *)arg;

    /* Continuously dispatches jobs while the server is running. */
    while (srv->running) {
        pthread_mutex_lock(&srv->state_mutex);

        /* Waits until there is both a queued job and a worker with free capacity, or shutdown. */
        while (srv->running && (srv->sched.count == 0 || pick_worker_locked(srv) == NULL))
            pthread_cond_wait(&srv->dispatch_cond, &srv->state_mutex);

        if (!srv->running) {
            pthread_mutex_unlock(&srv->state_mutex);
            break;
        }

        WorkerConn *worker = pick_worker_locked(srv);
        Job *sched_job = scheduler_next(&srv->sched);
        if (!worker || !sched_job) {
            free(sched_job);
            pthread_mutex_unlock(&srv->state_mutex);
            continue;
        }

        int job_age = sched_job->age;
        int eff_timeout = sched_job->timeout - job_age * SERVER_AGING_STEP;
        if (eff_timeout < 1)
            eff_timeout = 1;

        JobRecord *rec = find_record_locked(srv, sched_job->id);
        free(sched_job);

        if (!rec || rec->state != JOB_QUEUED || is_final_state(rec->state)) {
            pthread_mutex_unlock(&srv->state_mutex);
            continue;
        }

        char encoded_cmd[PROTO_MAX_LINE];
        char job_msg[PROTO_MAX_LINE + 128];
        int n = -1;
        if (proto_encode_field(rec->command, encoded_cmd, sizeof(encoded_cmd)) == 0) {
            n = snprintf(job_msg, sizeof(job_msg), "%s|%s|%d|%s\n",
                         PROTO_MSG_JOB, rec->id, rec->timeout, encoded_cmd);
        }

        if (n <= 0 || (size_t)n >= sizeof(job_msg)) {
            /* [DURABILITY] was: rec->state = JOB_KILLED; rec->exit_code = 1;  (now one function) */
            job_set_state_locked(srv, rec, JOB_KILLED, 1, 0, 0);
            rec->worker_fd = -1;
            rec->worker_write_mutex = NULL;
            pthread_mutex_unlock(&srv->state_mutex);
            continue;
        }
        
        
        /* [DURABILITY] write first: "STATE <id> RUNNING" is journalled before the job is sent.
         * After a restart a job that was RUNNING is QUEUED again (see recover_from_journal). */
        if (job_set_state_locked(srv, rec, JOB_RUNNING, 0, 0, 0) != 0) {
            /* the line could not be written: do not start the job, put it back in the queue */
            Job *again = calloc(1, sizeof(*again));
            if (again != NULL) {
                snprintf(again->id, sizeof(again->id), "%s", rec->id);
                again->timeout = rec->timeout;
                again->priority = rec->priority;
                snprintf(again->command, sizeof(again->command), "%s", rec->command);
                if (scheduler_add(&srv->sched, again) != 0)
                    free(again);
            }
            pthread_mutex_unlock(&srv->state_mutex);
            struct timespec pause_for = {0, 200000000L};   /* do not spin while the disk is failing */
            nanosleep(&pause_for, NULL);
            continue;
        }
        
        rec->worker_fd = worker->fd;
        rec->worker_write_mutex = &worker->write_mutex;
        worker->active_jobs++;
        pthread_mutex_unlock(&srv->state_mutex);

        pthread_mutex_lock(&worker->write_mutex);
        int sent = send_all(worker->fd, job_msg, (size_t)n);
        pthread_mutex_unlock(&worker->write_mutex);

        if (sent != 0) {
            pthread_mutex_lock(&srv->state_mutex);
            if (rec->state == JOB_RUNNING && !is_final_state(rec->state)) {
                /* [DURABILITY] was: rec->state = JOB_KILLED; rec->exit_code = 1;  (now one function) */
                job_set_state_locked(srv, rec, JOB_KILLED, 1, 0, 0);
                rec->worker_lost = 1;
                rec->worker_fd = -1;
                rec->worker_write_mutex = NULL;
            }
            if (worker->active_jobs > 0)
                worker->active_jobs--;
            pthread_cond_broadcast(&srv->dispatch_cond);
            pthread_mutex_unlock(&srv->state_mutex);
            printf("server: failed sending job %s to worker\n", rec->id);
            fflush(stdout);
        } else {
            printf("server: dispatch job=%s timeout=%d age=%d effective_timeout=%d\n",
                   rec->id, rec->timeout, job_age, eff_timeout);
            fflush(stdout);
        }
    }
    return NULL;
}

/* Validates a SUBMIT request, journals the job, enqueues it in the scheduler, and replies with its ID. */
static void handle_submit(ServerState *srv, int fd, char **fields, int count)
{
    int timeout = 0, priority = 0;
    char decoded_cmd[4096];
    char escaped_cmd[PROTO_MAX_LINE];   /* [DURABILITY] the command as written in the journal line */

    if (count != 4) {
        send_all(fd, "ERR|" PROTO_ERR_BAD_REQUEST "\n", strlen("ERR|" PROTO_ERR_BAD_REQUEST "\n"));
        return;
    }
    if (parse_int_strict(fields[1], 1, INT_MAX, &timeout) != 0) {
        send_all(fd, "ERR|" PROTO_ERR_BAD_TIMEOUT "\n", strlen("ERR|" PROTO_ERR_BAD_TIMEOUT "\n"));
        return;
    }
    if (parse_int_strict(fields[2], 0, 9, &priority) != 0) {
        send_all(fd, "ERR|" PROTO_ERR_BAD_PRIORITY "\n", strlen("ERR|" PROTO_ERR_BAD_PRIORITY "\n"));
        return;
    }
    if (proto_decode_field(fields[3], decoded_cmd, sizeof(decoded_cmd)) != 0 || decoded_cmd[0] == '\0' ||
        proto_encode_field(decoded_cmd, escaped_cmd, sizeof(escaped_cmd)) != 0) {
        send_all(fd, "ERR|" PROTO_ERR_BAD_REQUEST "\n", strlen("ERR|" PROTO_ERR_BAD_REQUEST "\n"));
        return;
    }

    JobRecord *rec = calloc(1, sizeof(*rec));
    Job *sjob = calloc(1, sizeof(*sjob));
    if (!rec || !sjob) {
        free(rec);
        free(sjob);
        send_all(fd, "ERR|" PROTO_ERR_INTERNAL "\n", strlen("ERR|" PROTO_ERR_INTERNAL "\n"));
        return;
    }

    pthread_mutex_lock(&srv->state_mutex);
    /* [DURABILITY] was: next_job_num++ here. Now the counter moves only after the SUBMIT line is safe. */
    snprintf(rec->id, sizeof(rec->id), "T%d-%d", srv->team_num, srv->next_job_num);
    rec->timeout = timeout;
    rec->priority = priority;
    snprintf(rec->command, sizeof(rec->command), "%s", decoded_cmd);
    rec->state = JOB_QUEUED;
    rec->worker_fd = -1;

    /* [DURABILITY] 1. write first: the SUBMIT line is on the disk before the id exists for anybody.
     * (was: written AFTER the table was changed and the mutex released) */
    char jline[JOURNAL_LINE + 128];
    int jn = snprintf(jline, sizeof(jline), "SUBMIT %s %d %d %s",
                      rec->id, rec->timeout, rec->priority, escaped_cmd);
    if (jn <= 0 || (size_t)jn >= JOURNAL_LINE || journal_append(srv->journal_fd, jline) != 0) {
        pthread_mutex_unlock(&srv->state_mutex);
        free(rec);
        free(sjob);
        send_all(fd, "ERR|" PROTO_ERR_INTERNAL "\n", strlen("ERR|" PROTO_ERR_INTERNAL "\n"));
        return;
    }
    srv->next_job_num++;                      /* this id is used up for good */

    /* [DURABILITY] 2. then change the table */
    rec->next = srv->records;
    srv->records = rec;

    snprintf(sjob->id, sizeof(sjob->id), "%s", rec->id);
    sjob->timeout = rec->timeout;
    sjob->priority = rec->priority;
    snprintf(sjob->command, sizeof(sjob->command), "%s", rec->command);

    if (scheduler_add(&srv->sched, sjob) != 0) {
        /* [DURABILITY] the SUBMIT line is already on the disk, so cancel the job in the journal too
         * (was: remove_record_locked) */
        job_set_state_locked(srv, rec, JOB_CANCELLED, 0, 0, 0);
        pthread_mutex_unlock(&srv->state_mutex);
        free(sjob);
        printf("server: scheduler_add failed, job %s cancelled\n", rec->id);
        fflush(stdout);
        send_all(fd, "ERR|" PROTO_ERR_INTERNAL "\n", strlen("ERR|" PROTO_ERR_INTERNAL "\n"));
        return;
    }

    pthread_cond_broadcast(&srv->dispatch_cond);
    pthread_mutex_unlock(&srv->state_mutex);

    printf("server: accepted job %s\n", rec->id);
    fflush(stdout);

    /* [DURABILITY] 3. then answer: the job is already in jobs.log */
    char resp[128];
    int rlen = snprintf(resp, sizeof(resp), "OK|%s\n", rec->id);
    if (rlen > 0)
        send_all(fd, resp, (size_t)rlen);
}

/* Looks up a job by ID and sends its current execution status to the client. */
static void handle_status(ServerState *srv, int fd, const char *job_id)
{
    char resp[128];
    int rlen = 0;

    pthread_mutex_lock(&srv->state_mutex);
    JobRecord *rec = find_record_locked(srv, job_id);
    if (!rec) {
        pthread_mutex_unlock(&srv->state_mutex);
        rlen = snprintf(resp, sizeof(resp), "ERR|%s\n", PROTO_ERR_UNKNOWN);
        send_all(fd, resp, (size_t)rlen);
        return;
    }

    switch (rec->state) {
    case JOB_QUEUED:
        rlen = snprintf(resp, sizeof(resp), "OK|%s\n", PROTO_STATE_QUEUED);
        break;
    case JOB_RUNNING:
        rlen = snprintf(resp, sizeof(resp), "OK|%s\n", PROTO_STATE_RUNNING);
        break;
    case JOB_CANCELLED:
        rlen = snprintf(resp, sizeof(resp), "OK|%s\n", PROTO_STATE_CANCELLED);
        break;
    case JOB_DONE:
        rlen = snprintf(resp, sizeof(resp), "OK|%s|%d\n", PROTO_STATE_DONE, rec->exit_code);
        break;
    case JOB_KILLED:
        if (rec->timed_out)
            rlen = snprintf(resp, sizeof(resp), "OK|%s|TIMEOUT\n", PROTO_STATE_KILLED);
        else if (rec->signal_num > 0)
            rlen = snprintf(resp, sizeof(resp), "OK|%s|SIGNAL|%d\n", PROTO_STATE_KILLED, rec->signal_num);
        else if (rec->worker_lost)
            rlen = snprintf(resp, sizeof(resp), "OK|%s|SIGNAL|9\n", PROTO_STATE_KILLED);
        else
            rlen = snprintf(resp, sizeof(resp), "OK|%s|%d\n", PROTO_STATE_DONE, rec->exit_code);
        break;
    }
    pthread_mutex_unlock(&srv->state_mutex);

    if (rlen > 0)
        send_all(fd, resp, (size_t)rlen);
}

/* [DURABILITY] Cancels a non-final queued or running job (journal line first), notifies the worker if running.
 * (was: the state was changed first and the CANCEL line written after the mutex was released) */
/* Cancels an active or queued job, logs the state change first, and notifies the worker if running. */
static void handle_cancel(ServerState *srv, int fd, const char *job_id)
{
    char resp[128];
    int rlen = 0;

    pthread_mutex_lock(&srv->state_mutex);
    JobRecord *rec = find_record_locked(srv, job_id);
    if (!rec) {
        pthread_mutex_unlock(&srv->state_mutex);
        rlen = snprintf(resp, sizeof(resp), "ERR|%s\n", PROTO_ERR_UNKNOWN);
        send_all(fd, resp, (size_t)rlen);
        return;
    }

    if (is_final_state(rec->state)) {
        pthread_mutex_unlock(&srv->state_mutex);
        rlen = snprintf(resp, sizeof(resp), "OK|ALREADY_FINISHED\n");
        send_all(fd, resp, (size_t)rlen);
        return;
    }

    int was_running = (rec->state == JOB_RUNNING);
    int wfd = rec->worker_fd;
    pthread_mutex_t *wmut = rec->worker_write_mutex;

    /* [DURABILITY] write first: the CANCEL line, then the change */
    if (job_set_state_locked(srv, rec, JOB_CANCELLED, 0, 0, 0) != 0) {
        pthread_mutex_unlock(&srv->state_mutex);
        rlen = snprintf(resp, sizeof(resp), "ERR|%s\n", PROTO_ERR_INTERNAL);
        send_all(fd, resp, (size_t)rlen);
        return;
    }
    if (was_running) {
        rec->worker_fd = -1;
        rec->worker_write_mutex = NULL;
    } else {
        free(scheduler_cancel(&srv->sched, job_id));
    }
    pthread_mutex_unlock(&srv->state_mutex);

    printf("server: cancelled %s job %s\n", was_running ? "running" : "queued", job_id);
    fflush(stdout);

    if (was_running && wfd >= 0 && wmut) {
        char cmsg[128];
        int clen = snprintf(cmsg, sizeof(cmsg), "%s|%s\n", PROTO_MSG_CANCEL, job_id);
        if (clen > 0) {
            pthread_mutex_lock(wmut);
            send_all(wfd, cmsg, (size_t)clen);
            pthread_mutex_unlock(wmut);
        }
    }

    rlen = snprintf(resp, sizeof(resp), "OK|CANCELLED\n");
    send_all(fd, resp, (size_t)rlen);
}

/* Sends the stored output bytes and truncation flag of a finished job to the client. */
static void handle_fetch(ServerState *srv, int fd, const char *job_id)
{
    char resp[128];
    int rlen;

    pthread_mutex_lock(&srv->state_mutex);
    JobRecord *rec = find_record_locked(srv, job_id);
    if (!rec) {
        pthread_mutex_unlock(&srv->state_mutex);
        rlen = snprintf(resp, sizeof(resp), "ERR|%s\n", PROTO_ERR_UNKNOWN);
        send_all(fd, resp, (size_t)rlen);
        return;
    }

    if (rec->state == JOB_QUEUED || rec->state == JOB_RUNNING) {
        pthread_mutex_unlock(&srv->state_mutex);
        rlen = snprintf(resp, sizeof(resp), "ERR|%s\n", PROTO_ERR_NOT_FINISHED);
        send_all(fd, resp, (size_t)rlen);
        return;
    }

    size_t out_len = rec->output_len;
    int trunc = rec->truncated ? 1 : 0;
    char *copy = NULL;
    if (out_len > 0 && rec->output) {
        copy = malloc(out_len);
        if (!copy) {
            pthread_mutex_unlock(&srv->state_mutex);
            rlen = snprintf(resp, sizeof(resp), "ERR|%s\n", PROTO_ERR_INTERNAL);
            send_all(fd, resp, (size_t)rlen);
            return;
        }
        memcpy(copy, rec->output, out_len);
    }
    pthread_mutex_unlock(&srv->state_mutex);

    rlen = snprintf(resp, sizeof(resp), "OK|%zu|%d\n", out_len, trunc);
    if (rlen > 0 && send_all(fd, resp, (size_t)rlen) == 0 && out_len > 0)
        send_all(fd, copy, out_len);

    free(copy);
}

/* Handles an incoming socket either as a persistent worker session or as a single client command. */
static void *conn_handler_thread(void *arg)
{
    ConnArg *carg = (ConnArg *)arg;
    ServerState *srv = carg->srv;
    int fd = carg->conn_fd;
    free(carg);

    char line[PROTO_MAX_LINE];
    char *fields[PROTO_MAX_FIELDS];

    if (read_line_checked(fd, line, sizeof(line)) == 0) {
        char hello_copy[PROTO_MAX_LINE];
        snprintf(hello_copy, sizeof(hello_copy), "%s", line);
        char *hfields[PROTO_MAX_FIELDS];
        int cap = 0;

        if (proto_split_fields(hello_copy, hfields, PROTO_MAX_FIELDS) == 2 &&
            strcmp(hfields[0], PROTO_MSG_WORKER_HELLO) == 0 &&
            parse_int_strict(hfields[1], 1, 256, &cap) == 0) {
            WorkerConn *w = calloc(1, sizeof(*w));
            if (!w) {
                close(fd);
                return NULL;
            }
            w->fd = fd;
            w->capacity = cap;
            pthread_mutex_init(&w->write_mutex, NULL);

            /* [DURABILITY] (order fixed) READY first, THEN register: otherwise the dispatcher can send
             * a JOB before the worker has seen OK|READY */
            if (send_all(w->fd, "OK|READY\n", 9) != 0) {
                close(fd);
                pthread_mutex_destroy(&w->write_mutex);
                free(w);
                return NULL;
            }

            pthread_mutex_lock(&srv->state_mutex);
            w->next = srv->workers;
            srv->workers = w;
            pthread_cond_broadcast(&srv->dispatch_cond);
            pthread_mutex_unlock(&srv->state_mutex);

            printf("server: worker registered (capacity=%d)\n", w->capacity);
            fflush(stdout);

            /* Continuously reads REPORT messages from this worker until disconnect or shutdown. */
            while (srv->running) {
                if (read_line_checked(w->fd, line, sizeof(line)) != 0)
                    break;

                int count = proto_split_fields(line, fields, PROTO_MAX_FIELDS);
                if (count < 5 || strcmp(fields[0], PROTO_MSG_REPORT) != 0)
                    break;

                const char *job_id = fields[1];
                const char *status = fields[2];

                JobState new_state = JOB_DONE;
                int exit_code = 0, sig_num = 0, timed_out = 0, parsed = 0;
                size_t byte_count = 0, trunc_val = 0;

                if (strcmp(status, PROTO_STATE_DONE) == 0 && count == 6 &&
                    parse_int_strict(fields[3], 0, 255, &exit_code) == 0 &&
                    parse_size_strict(fields[4], PROTO_MAX_OUTPUT, &byte_count) == 0 &&
                    parse_size_strict(fields[5], 1, &trunc_val) == 0) {
                    new_state = JOB_DONE;
                    parsed = 1;
                } else if (strcmp(status, PROTO_STATE_KILLED) == 0 &&
                           strcmp(fields[3], "TIMEOUT") == 0 && count == 6 &&
                           parse_size_strict(fields[4], PROTO_MAX_OUTPUT, &byte_count) == 0 &&
                           parse_size_strict(fields[5], 1, &trunc_val) == 0) {
                    new_state = JOB_KILLED;
                    timed_out = 1;
                    exit_code = 124;
                    parsed = 1;
                } else if (strcmp(status, PROTO_STATE_KILLED) == 0 &&
                           strcmp(fields[3], "SIGNAL") == 0 && count == 7 &&
                           parse_int_strict(fields[4], 1, 255, &sig_num) == 0 &&
                           parse_size_strict(fields[5], PROTO_MAX_OUTPUT, &byte_count) == 0 &&
                           parse_size_strict(fields[6], 1, &trunc_val) == 0) {
                    new_state = JOB_KILLED;
                    exit_code = 128 + sig_num;
                    parsed = 1;
                } else if (strcmp(status, PROTO_STATE_CANCELLED) == 0 && count == 5 &&
                           parse_size_strict(fields[3], PROTO_MAX_OUTPUT, &byte_count) == 0 &&
                           parse_size_strict(fields[4], 1, &trunc_val) == 0) {
                    new_state = JOB_CANCELLED;
                    parsed = 1;
                }

                if (!parsed)
                    break;

                char *out_buf = NULL;
                if (byte_count > 0) {
                    out_buf = malloc(byte_count);
                    if (!out_buf || read_exact(w->fd, out_buf, byte_count) != 0) {
                        free(out_buf);
                        break;
                    }
                }

                pthread_mutex_lock(&srv->state_mutex);
                JobRecord *rec = find_record_locked(srv, job_id);
                if (rec && !is_final_state(rec->state)) {
                    /* [DURABILITY] was: change the table, unlock, and only THEN srv_log() (wrong order).
                     * Now, still under state_mutex: 1. output file, 2. journal line, then the table. */
                    save_output(rec->id, out_buf, byte_count);          /* 1. the output file */
                    if (job_set_state_locked(srv, rec, new_state, exit_code,
                                             sig_num, timed_out) == 0) { /* 2. journal line, then table */
                        free(rec->output);
                        rec->output = out_buf;
                        out_buf = NULL;
                        rec->output_len = byte_count;
                        rec->truncated = (int)trunc_val;
                        rec->worker_lost = 0;
                        rec->worker_fd = -1;
                        rec->worker_write_mutex = NULL;

                        printf("server: job %s finished\n", rec->id);
                        fflush(stdout);
                    }
                }
                free(out_buf);

                if (w->active_jobs > 0)
                    w->active_jobs--;
                pthread_cond_broadcast(&srv->dispatch_cond);
                pthread_mutex_unlock(&srv->state_mutex);
            }

            printf("server: worker disconnected\n");
            fflush(stdout);

            pthread_mutex_lock(&srv->state_mutex);
            mark_worker_jobs_lost_locked(srv, w);
            remove_worker_locked(srv, w);
            pthread_cond_broadcast(&srv->dispatch_cond);
            pthread_mutex_unlock(&srv->state_mutex);
            return NULL;
        }

        int count = proto_split_fields(line, fields, PROTO_MAX_FIELDS);
        if (count >= 1) {
            if (strcmp(fields[0], PROTO_MSG_SUBMIT) == 0) {
                printf("server: client command SUBMIT\n");
                fflush(stdout);
                handle_submit(srv, fd, fields, count);
            } else if (strcmp(fields[0], PROTO_MSG_STATUS) == 0 && count == 2) {
                printf("server: client command STATUS (%s)\n", fields[1]);
                fflush(stdout);
                handle_status(srv, fd, fields[1]);
            } else if (strcmp(fields[0], PROTO_MSG_CANCEL) == 0 && count == 2) {
                printf("server: client command CANCEL (%s)\n", fields[1]);
                fflush(stdout);
                handle_cancel(srv, fd, fields[1]);
            } else if (strcmp(fields[0], PROTO_MSG_FETCH) == 0 && count == 2) {
                printf("server: client command FETCH (%s)\n", fields[1]);
                fflush(stdout);
                handle_fetch(srv, fd, fields[1]);
            } else {
                printf("server: client command BAD_REQUEST\n");
                fflush(stdout);
                send_all(fd, "ERR|" PROTO_ERR_BAD_REQUEST "\n", strlen("ERR|" PROTO_ERR_BAD_REQUEST "\n"));
            }
        }
    }

    close(fd);
    return NULL;
}

/* Creates, binds, and listens on a TCP IPv4 socket on the specified port. */
static int open_listen_socket(int port)
{
    int sfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sfd < 0)
        return -1;

    int opt = 1;
    setsockopt(sfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons((uint16_t)port);

    if (bind(sfd, (struct sockaddr *)&addr, sizeof(addr)) < 0 || listen(sfd, 64) < 0) {
        close(sfd);
        return -1;
    }
    return sfd;
}

/* Entry point: initializes state, replays journal recovery, starts dispatcher, and accepts connections. */
int main(int argc, char **argv)
{
    int port = 0, team_num = 1;

    if (argc < 2 || argc > 3 ||
        parse_int_strict(argv[1], 1, 65535, &port) != 0 ||
        (argc == 3 && parse_int_strict(argv[2], 1, 999999, &team_num) != 0)) {
        fprintf(stderr, "Usage: %s <port> [team-number]\n", argv[0]);
        return 2;
    }

    signal(SIGPIPE, SIG_IGN);

    ServerState srv;
    memset(&srv, 0, sizeof(srv));
    srv.team_num = team_num;
    srv.next_job_num = 1;
    srv.journal_fd = -1;
    srv.listen_fd = -1;
    srv.running = 1;

    if (scheduler_init(&srv.sched) != 0)
        return 1;

    pthread_mutex_init(&srv.state_mutex, NULL);
    pthread_mutex_init(&srv.journal_mutex, NULL);
    pthread_cond_init(&srv.dispatch_cond, NULL);

    /* [DURABILITY] recovery: create out/, replay jobs.log, and only then open the journal and listen() */
    mkdir("out", 0755);
    recover_from_journal(&srv);               /* before journal_open and before listen() */
    srv.journal_fd = journal_open("jobs.log");
    if (srv.journal_fd < 0)
        return 1;

    int listen_fd = open_listen_socket(port);
    if (listen_fd < 0) {
        close(srv.journal_fd);
        return 1;
    }
    srv.listen_fd = listen_fd;

    g_srv = &srv;
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_sigterm;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, NULL);

    pthread_t disp_tid;
    if (pthread_create(&disp_tid, NULL, dispatcher_thread, &srv) != 0) {
        close(srv.listen_fd);
        close(srv.journal_fd);
        return 1;
    }
    pthread_detach(disp_tid);

    printf("server: listening on port %d\n", port);
    if (g_recovered_jobs > 0)
        printf("server: recovered %d job(s) from jobs.log: %d finished, %d waiting again\n",
               g_recovered_jobs, g_recovered_final, g_recovered_queued);
    fflush(stdout);

    /* Accepts incoming client and worker connections until SIGTERM stops the server. */
    while (srv.running) {
        int cfd = accept(srv.listen_fd, NULL, NULL);
        if (cfd < 0) {
            if (!srv.running)
                break;
            if (errno == EINTR)
                continue;
            break;
        }

        ConnArg *carg = malloc(sizeof(*carg));
        if (!carg) {
            close(cfd);
            continue;
        }
        carg->srv = &srv;
        carg->conn_fd = cfd;

        pthread_t tid;
        if (pthread_create(&tid, NULL, conn_handler_thread, carg) != 0) {
            free(carg);
            close(cfd);
            continue;
        }
        pthread_detach(tid);
    }

    printf("server: shutting down on SIGTERM\n");
    fflush(stdout);

    if (srv.listen_fd >= 0) {
        close(srv.listen_fd);
        srv.listen_fd = -1;
    }

    pthread_mutex_lock(&srv.state_mutex);
    srv.running = 0;
    pthread_cond_broadcast(&srv.dispatch_cond);
    pthread_mutex_unlock(&srv.state_mutex);

    close(srv.journal_fd);
    return 0;
}
