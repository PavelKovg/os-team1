#define _GNU_SOURCE

#include "protocol.h"

#include <poll.h>
#include <limits.h>
#include <time.h>
#include <errno.h>
#include <netdb.h> // Provides host/service resolution (getaddrinfo, freeaddrinfo, struct addrinfo) so the worker can connect to a <host> and <port>.
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#include <sys/wait.h>
#include <fcntl.h>

#define OUT_CAP PROTO_MAX_OUTPUT
#define SHUTDOWN_MS 1500 

static int parse_int_strict(const char *s, int min_v, int max_v, int *out);
static void *job_conn_thread(void *arg);

static int wake_fd = -1;
static void on_signal(int sig)
{
    int saved = errno;
    char b = 1;
    ssize_t r = write(wake_fd, &b, 1);
    (void)r;
    (void)sig;
    errno = saved;
} 

enum {R_NONE = 0, R_TIMEOUT, R_CANCEL, R_SHUTDOWN}; //storing a reason why we killed a job 0-no job, 1-timeout, 2-cancel, 3-shutdown
typedef struct {
	int active;
	char id[32];
	pid_t pgid;
	int reason;
}Slot;

typedef struct {
    int sock_fd;
    pthread_mutex_t write_mutex;
    int k;
    Slot *slots;
    int link_dead;
    pthread_mutex_t mu;
    pthread_cond_t idle;
    int running;
} Worker;

typedef struct {
    Worker *link;
    char job_id[32];
    int slot;
    int timeout;
    char cmd[PROTO_MAX_LINE];
} JobArg;

static void kill_slot_locked(Slot *s, int reason){
	if(!s->active){return;}
	if(s->reason==0){s->reason=reason;}
	if(s->pgid>0){kill(-s->pgid, SIGKILL);}
}

static long long now_ms(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

int run_job(Worker *w,JobArg *a,char *out, ssize_t *out_len, int *truncated, int* status){
	*out_len=0;
	*truncated=0;
	*status=0;
	int fd[2];
	if(pipe2(fd,O_CLOEXEC)==-1){
		return -1;
	}
	pid_t pid=fork();
	if(pid<0){
		close(fd[0]);
		close(fd[1]);	
		return -1;
	}
	else if (pid==0){
		setpgid(0,0);
		signal(SIGPIPE, SIG_DFL);
		int dn = open("/dev/null", O_RDONLY);
		if (dn > 0) { dup2(dn, 0); close(dn); }
		dup2(fd[1],1);
		dup2(fd[1],2);
		close(fd[0]);
		close(fd[1]);
		execl("/bin/sh","sh","-c",a->cmd,(char *)NULL);
		_exit(127);
	}
	else {
		setpgid(pid,pid);
		pthread_mutex_lock(&w->mu);
		w->slots[a->slot].pgid = pid;                   /* publish the group so cancel can find it */
		if (w->slots[a->slot].reason != R_NONE)
    			kill(-pid, SIGKILL);                        /* a cancel arrived before fork finished */
		pthread_mutex_unlock(&w->mu);
		
		close(fd[1]);
		
		long long deadline = now_ms()+(long long)a->timeout*1000; //deadline of how long job can be done in seconds
		long long grace_end=0; //variable making sure parent don't hangs if pipe is failed to close
		struct pollfd pf = { .fd = fd[0], .events = POLLIN, .revents = 0 }; //monitor read end of pipe to trigger when  there is data ready to read 
		char buf[4096];
		ssize_t n;
		ssize_t already_read = 0;
		
		for (;;) {
			long long limit = grace_end ? grace_end : deadline;
			long long left = limit - now_ms();	//how much a job can run more
			if (left < 0) left = 0;
			if (left > INT_MAX) left = INT_MAX; 	//set time left into size of an int
			int pr = poll(&pf, 1, (int)left); //wait for left seconds until 1 file descriptor that is pf ready to read
			if (pr < 0) {
				if (errno == EINTR) continue;
				break;
			}
			if (pr == 0) {                    // no data arrived before the limit
				if (now_ms() < limit) continue;	//if there is still time wait for more
				if (grace_end) break;         // killed, but the pipe never closed 
				pthread_mutex_lock(&w->mu);
				kill_slot_locked(&w->slots[a->slot], R_TIMEOUT);
				pthread_mutex_unlock(&w->mu);           
				grace_end = now_ms() + 1000; //record that kill signal has been sent
				continue;
			}
			n = read(fd[0], buf, sizeof(buf));
			if (n < 0) {
				if (errno == EINTR) continue;
				break;
			}
			if (n == 0) break;                //EOF
			if (already_read < OUT_CAP) {     // keep only the bites that fir OUT_CAP 
				ssize_t room = OUT_CAP - already_read;
				ssize_t take = n < room ? n : room;
				memcpy(out + already_read, buf, (size_t)take); //write new bytes
			}
			already_read += n;                // count how many bytes are read
		}
		close(fd[0]);

		*truncated = already_read > OUT_CAP;
		if(*truncated){*out_len=(ssize_t)OUT_CAP;}
		else{*out_len=already_read;}

		struct timespec nap = { 0, 2 * 1000 * 1000 };   // 2ms 
		for (;;) {
			pid_t r = waitpid(pid, status, WNOHANG);
			if (r == pid) break; //child has finished
			if (r < 0 && errno != EINTR) return -1;
			if (!grace_end && now_ms() >= deadline) {
				pthread_mutex_lock(&w->mu);
				kill_slot_locked(&w->slots[a->slot], R_TIMEOUT);
				pthread_mutex_unlock(&w->mu);
				grace_end = now_ms() + 1000; //record that kill signal has been sent
			}
			nanosleep(&nap, NULL); //short a CPU usage because of infinite loop
		}
	return 0;
	}
}

static int connect_tcp(const char *host, const char *port)
{
    struct addrinfo hints, *res = NULL, *it;
    int fd = -1;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    if (getaddrinfo(host, port, &hints, &res) != 0)
        return -1;

    for (it = res; it != NULL; it = it->ai_next) {
        fd = socket(it->ai_family, it->ai_socktype | SOCK_CLOEXEC, it->ai_protocol);
        if (fd < 0)
            continue;
        if (connect(fd, it->ai_addr, it->ai_addrlen) == 0)
            break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return fd;
}

static int send_all(int fd, const void *data, size_t len)
{
    const char *p = (const char *)data;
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

static void send_failure(Worker *link, const char *job_id, const char *msg)
{
    char head[256];
    size_t len = strlen(msg);
    int n = snprintf(head, sizeof(head), "%s|%s|%s|127|%zu|0\n",
                     PROTO_MSG_REPORT, job_id, PROTO_STATE_DONE, len);
    if (n <= 0 || (size_t)n >= sizeof(head))
        return;
    pthread_mutex_lock(&link->write_mutex);
    if (!link->link_dead) {
        if (send_all(link->sock_fd, head, (size_t)n) != 0 ||
            send_all(link->sock_fd, msg, len) != 0)
            link->link_dead = 1;
    }
    pthread_mutex_unlock(&link->write_mutex);
}

static int handle_line(Worker *w, char *line)
{
    char *fields[PROTO_MAX_FIELDS];
    size_t len = strlen(line);

    if (len > 0 && line[len - 1] == '\r')
        line[len - 1] = '\0';

    int count = proto_split_fields(line, fields, PROTO_MAX_FIELDS);
    if (count < 1)
        return 0;

    if (count == 4 && strcmp(fields[0], PROTO_MSG_JOB) == 0) {
        JobArg *jarg = calloc(1, sizeof(*jarg));
        if (!jarg)
            return 0;

        int timeout;
        if (parse_int_strict(fields[2], 1, INT_MAX, &timeout) != 0 ||
            proto_decode_field(fields[3], jarg->cmd, sizeof(jarg->cmd)) != 0 ||
            jarg->cmd[0] == '\0') {
            send_failure(w, fields[1], "worker: bad JOB message\n");
            free(jarg);
            return 0;
        }
        snprintf(jarg->job_id, sizeof(jarg->job_id), "%s", fields[1]);
        jarg->timeout = timeout;
        jarg->link = w;

        int slot = -1;
        pthread_mutex_lock(&w->mu);
        for (int i = 0; i < w->k; i++) {
            if (!w->slots[i].active) {
                slot = i;
                break;
            }
        }
        if (slot >= 0) {
            w->slots[slot].active = 1;
            w->slots[slot].pgid = 0;
            w->slots[slot].reason = R_NONE;
            snprintf(w->slots[slot].id, sizeof(w->slots[slot].id), "%s", jarg->job_id);
            w->running++;
        }
        pthread_mutex_unlock(&w->mu);

        if (slot < 0) {                       
            send_failure(w, jarg->job_id, "worker: no free slot\n");
            free(jarg);
            return 0;
        }
        jarg->slot = slot;

        pthread_t tid;
        if (pthread_create(&tid, NULL, job_conn_thread, jarg) != 0) {
            pthread_mutex_lock(&w->mu);       
            w->slots[slot].active = 0;
            w->running--;
            pthread_mutex_unlock(&w->mu);
            send_failure(w, jarg->job_id, "worker: cannot create thread\n");
            free(jarg);
        } else {
            pthread_detach(tid);
        }
    } else if (count == 2 && strcmp(fields[0], PROTO_MSG_CANCEL) == 0) {
        pthread_mutex_lock(&w->mu);
        for (int i = 0; i < w->k; i++) {
            if (w->slots[i].active && strcmp(w->slots[i].id, fields[1]) == 0)
                kill_slot_locked(&w->slots[i], R_CANCEL);
        }
        pthread_mutex_unlock(&w->mu);
    } else if (strcmp(fields[0], PROTO_OK) == 0) {
        
    } else if (strcmp(fields[0], PROTO_ERR) == 0) {
        fprintf(stderr, "worker: server refused us: %s\n", count > 1 ? fields[1] : "?");
        return 1;
    }
    return 0;
}


static void shutdown_jobs(Worker *w)
{
    struct timespec until;
    clock_gettime(CLOCK_REALTIME, &until);          
    until.tv_sec += SHUTDOWN_MS / 1000;
    until.tv_nsec += (long)(SHUTDOWN_MS % 1000) * 1000000L;
    if (until.tv_nsec >= 1000000000L) {
        until.tv_sec++;
        until.tv_nsec -= 1000000000L;
    }

    pthread_mutex_lock(&w->mu);
    for (int i = 0; i < w->k; i++)
        kill_slot_locked(&w->slots[i], R_SHUTDOWN);
    while (w->running > 0) {
        if (pthread_cond_timedwait(&w->idle, &w->mu, &until) == ETIMEDOUT)
            break;                                  
    }
    pthread_mutex_unlock(&w->mu);
}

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

static void *job_conn_thread(void *arg)
{
    JobArg *jarg = (JobArg *)arg;
    Worker *link = jarg->link;

    char *out = malloc(OUT_CAP);
    ssize_t out_len = 0;
    int truncated = 0, status = 0;
    char what[64];

    int ok = out != NULL &&
             run_job(link, jarg, out, &out_len, &truncated, &status) == 0;

    /* the job is over: read the reason and free the slot BEFORE reporting */
    pthread_mutex_lock(&link->mu);
    int reason = link->slots[jarg->slot].reason;
    link->slots[jarg->slot].active = 0;
    link->slots[jarg->slot].pgid = 0;
    pthread_mutex_unlock(&link->mu);

    const char *body = out;
    size_t body_len = (size_t)out_len;

    if (!ok) {
        snprintf(what, sizeof(what), "%s|127", PROTO_STATE_DONE);
        body = "worker: could not start the job\n";
        body_len = strlen(body);
        truncated = 0;
    } else if (reason == R_TIMEOUT) {
        snprintf(what, sizeof(what), "%s|TIMEOUT", PROTO_STATE_KILLED);
    } else if (reason == R_CANCEL) {
        snprintf(what, sizeof(what), "%s", PROTO_STATE_CANCELLED);
    } else if (reason == R_SHUTDOWN) {
        snprintf(what, sizeof(what), "%s|SIGNAL|9", PROTO_STATE_KILLED);
    } else if (WIFSIGNALED(status)) {
        snprintf(what, sizeof(what), "%s|SIGNAL|%d", PROTO_STATE_KILLED, WTERMSIG(status));
    } else {
        snprintf(what, sizeof(what), "%s|%d", PROTO_STATE_DONE, WEXITSTATUS(status));
    }

    char head[256];
    int n = snprintf(head, sizeof(head), "%s|%s|%s|%zu|%d\n",
                     PROTO_MSG_REPORT, jarg->job_id, what, body_len, truncated);
    if (n > 0 && (size_t)n < sizeof(head)) {
        pthread_mutex_lock(&link->write_mutex);          /* header + bytes as one unit */
        if (!link->link_dead) {
            if (send_all(link->sock_fd, head, (size_t)n) != 0 ||
                (body_len > 0 && send_all(link->sock_fd, body, body_len) != 0))
                link->link_dead = 1;
        }
        pthread_mutex_unlock(&link->write_mutex);
    }

    free(out);
    free(jarg);

    pthread_mutex_lock(&link->mu);
    if (--link->running == 0)
        pthread_cond_broadcast(&link->idle);     /* tomorrow's shutdown waits on this */
    pthread_mutex_unlock(&link->mu);
    return NULL;
}

int main(int argc, char **argv)
{
    int concurrency = 1;

    if (argc < 3 || argc > 4 || argv[1][0] == '\0' ||
        (argc == 4 && parse_int_strict(argv[3], 1, 128, &concurrency) != 0)) {
        fprintf(stderr, "Usage: %s <host> <port> [concurrency]\n", argv[0]);
        return 2;
    }

    signal(SIGPIPE, SIG_IGN);

    /* SIGTERM and SIGINT only write one byte into this pipe; the main loop watches it */
    int selfpipe[2];
    if (pipe2(selfpipe, O_CLOEXEC | O_NONBLOCK) != 0) {
        perror("worker: pipe2");
        return 1;
    }
    wake_fd = selfpipe[1];

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);

    int fd = connect_tcp(argv[1], argv[2]);
    if (fd < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }
    printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], concurrency);
    fflush(stdout);

    
    struct timeval tv = { 1, 0 };
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    Worker w;
    memset(&w, 0, sizeof(w));
    w.sock_fd = fd;
    w.k = concurrency;
    w.slots = calloc((size_t)concurrency, sizeof(Slot));
    if (!w.slots) {
        close(fd);
        return 1;
    }
    pthread_mutex_init(&w.write_mutex, NULL);
    pthread_mutex_init(&w.mu, NULL);
    pthread_cond_init(&w.idle, NULL);

    char hello[128];
    int hlen = snprintf(hello, sizeof(hello), "%s|%d\n", PROTO_MSG_WORKER_HELLO, concurrency);
    if (hlen <= 0 || send_all(fd, hello, (size_t)hlen) != 0) {
        close(fd);
        return 1;
    }

    char in[2 * PROTO_MAX_LINE];          /* bytes received but not yet cut into lines */
    size_t in_len = 0;
    int stop = 0;                         /* 1 = signal, 2 = server gone or refused us */
    struct pollfd pfd[2] = {
        { .fd = fd,          .events = POLLIN, .revents = 0 },
        { .fd = selfpipe[0], .events = POLLIN, .revents = 0 },
    };

    while (!stop) {
        if (poll(pfd, 2, -1) < 0) {
            if (errno == EINTR)
                continue;
            stop = 2;
            break;
        }
        if (pfd[1].revents & POLLIN) {    /* SIGTERM or SIGINT */
            stop = 1;
            break;
        }
        if (pfd[0].revents & (POLLIN | POLLHUP | POLLERR)) {
            ssize_t n = recv(fd, in + in_len, sizeof(in) - in_len, 0);
            if (n < 0) {
                if (errno == EINTR)
                    continue;
                stop = 2;
                break;
            }
            if (n == 0) {                 /* server closed the connection */
                stop = 2;
                break;
            }
            in_len += (size_t)n;

            char *start = in;
            char *nl;
            while ((nl = memchr(start, '\n', (size_t)(in + in_len - start))) != NULL) {
                *nl = '\0';
                if (handle_line(&w, start))
                    stop = 2;
                start = nl + 1;
            }
            in_len = (size_t)(in + in_len - start);
            memmove(in, start, in_len);   /* keep a half-received line for next time */
            if (in_len == sizeof(in))     /* a line longer than we accept */
                stop = 2;
        }
    }

    if (stop == 1)
        fprintf(stderr, "worker: signal received, stopping jobs\n");
    else
        fprintf(stderr, "worker: server connection lost, stopping jobs\n");

    shutdown_jobs(&w);
    close(fd);
    return stop == 1 ? 0 : 1;
}

