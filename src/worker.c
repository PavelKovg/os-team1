#define _GNU_SOURCE	//enables GNU extensions such as pipe2() and O_CLOEXEC

#include "protocol.h"	//custom protocol constants, message types, and parsing/decoding helpers

#include <poll.h>
#include <limits.h>
#include <time.h>
#include <errno.h>
#include <netdb.h>	//provides host/service resolution (getaddrinfo, freeaddrinfo, struct addrinfo) so the worker can connect to a <host> and <port>.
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

#define OUT_CAP PROTO_MAX_OUTPUT	//maximum captured stdout/stderr bytes per job
#define SHUTDOWN_MS 1500	//grace period (in ms) to wait for running jobs during shutdown

static int parse_int_strict(const char *s, int min_v, int max_v, int *out);	//function to be defined later
static void *job_conn_thread(void *arg);	//function to be defined later

static int wake_fd = -1;	//a variable to wake file descriptor

//signal handler for SIGTERM/SIGINT to write a byte to wake_fd
static void on_signal(int sig)
{
    int saved = errno;	//preserve errno across signal handling
    char b = 1;
    ssize_t r = write(wake_fd, &b, 1);	//wake main poll
    (void)r;
    (void)sig;
    errno = saved;	//restore original errno
}

enum {R_NONE = 0, R_TIMEOUT, R_CANCEL, R_SHUTDOWN};	//storing a reason why we killed a job 0-no job, 1-timeout, 2-cancel, 3-shutdown

typedef struct {
	int active;	//slot has a job
	char id[32];	//job identifier
	pid_t pgid;	//process group ID
	int reason;	//termination/kill reason
}Slot;

//shared worker state managing connection, concurrency slots, and active job count
typedef struct {
    int sock_fd;	//TCP socket connected to the server
    pthread_mutex_t write_mutex;	//serializes socket writes so reports do not interleave
    int k;	//maximum number of concurrent jobs
    Slot *slots;	//array of k job slots
    int link_dead;	//flag set if sending to the server fails
    pthread_mutex_t mu;	//protects slots and running counter
    pthread_cond_t idle;	//signaled when running reaches 0
    int running;	//number of currently active job threads
} Worker;

//arguments passed to each detached job execution thread
typedef struct {
    Worker *link;	//pointer to parent Worker
    char job_id[32];	//job ID
    int slot;	//index into Worker.slots
    int timeout;	//job timeout in seconds
    char cmd[PROTO_MAX_LINE];	//shell command to execute
} JobArg;

//kills the process group for an active slot if not already marked with a kill reason
static void kill_slot_locked(Slot *s, int reason){
	if(!s->active){return;}	//if not active return
	if(s->reason==0){s->reason=reason;}	//if there is no reason assign it
	if(s->pgid>0){kill(-s->pgid, SIGKILL);}	//kill a whole group
}

//returns current time in milliseconds
static long long now_ms(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

//executes a comand in a new process group, captures output up to OUT_CAP, and enforces timeout
int run_job(Worker *w,JobArg *a,char *out, ssize_t *out_len, int *truncated, int* status){
	*out_len=0;
	*truncated=0;
	*status=0;
	int fd[2];	//pipe for communication between child and parent
	if(pipe2(fd,O_CLOEXEC)==-1){	//error handling
		return -1;
	}
	pid_t pid=fork();	//create a child
	if(pid<0){	//error handling
		close(fd[0]);
		close(fd[1]);	
		return -1;
	}
	else if (pid==0){	//child process setup that does a command
		setpgid(0,0);	//put child in its own process group
		signal(SIGPIPE, SIG_DFL);	//restore default SIGPIPE behavior in child
		int dn = open("/dev/null", O_RDONLY);	//preventing child from hanging on stdin
		if (dn > 0) { dup2(dn, 0); close(dn); }	//redirect stdin from /dev/null
		dup2(fd[1],1);	//redirect stdout to write end of pipe
		dup2(fd[1],2);	//redirect stderr to write end of pipe
		close(fd[0]);	//close unused descriptors
		close(fd[1]);	//close unused descriptors
		execl("/bin/sh","sh","-c",a->cmd,(char *)NULL);	//run a command using /bin/sh
		_exit(127);	//exec failure exit code
	}
	else {	//parent process manages child, output capture, and timeout/cancellation
		setpgid(pid,pid);	//give a parent its own process group
		pthread_mutex_lock(&w->mu);
		w->slots[a->slot].pgid = pid;	//publish the group so cancel can find it
		if (w->slots[a->slot].reason != R_NONE)
    			kill(-pid, SIGKILL);	//a cancel arrived before fork finished
		pthread_mutex_unlock(&w->mu);
		
		close(fd[1]);	//close unused end of pipe
		
		long long deadline = now_ms()+(long long)a->timeout*1000;	//deadline of how long job can be done in seconds
		long long grace_end=0;	//variable making sure parent don't hangs if pipe is failed to close
		struct pollfd pf = { .fd = fd[0], .events = POLLIN, .revents = 0 };	//monitor read end of pipe to trigger when  there is data ready to read
		char buf[4096];
		ssize_t n;
		ssize_t already_read = 0;
		
		for (;;) {	//while true
			long long limit = grace_end ? grace_end : deadline;	//if there is a grace end, set a limit to it, otherwise to deadline
			long long left = limit - now_ms();	//how much a job can run more
			if (left < 0) left = 0;
			if (left > INT_MAX) left = INT_MAX;	//set time left into size of an int
			int pr = poll(&pf, 1, (int)left);	//wait for left seconds until 1 file descriptor that is pf ready to read
			if (pr < 0) {	//error handling
				if (errno == EINTR) continue;
				break;
			}
			if (pr == 0) {	//no data arrived before the limit
				if (now_ms() < limit) continue;	//if there is still time wait for more
				if (grace_end) break;	//killed, but the pipe never closed
				pthread_mutex_lock(&w->mu);
				kill_slot_locked(&w->slots[a->slot], R_TIMEOUT);	//mark current job as killed
				pthread_mutex_unlock(&w->mu);           
				grace_end = now_ms() + 1000;	//record that kill signal has been sent
				continue;
			}
			n = read(fd[0], buf, sizeof(buf));	//read from read end of pipe to buf size of buf
			if (n < 0) {	//error handling
				if (errno == EINTR) continue;
				break;
			}
			if (n == 0) break;	//EOF
			if (already_read < OUT_CAP) {	//keep only the bites that fit OUT_CAP
				ssize_t room = OUT_CAP - already_read;
				ssize_t take = n < room ? n : room;
				memcpy(out + already_read, buf, (size_t)take);	//write new bytes
			}
			already_read += n;	//count how many bytes are read
		}
		close(fd[0]);	//done reading from pipe

		*truncated = already_read > OUT_CAP;	//set a flag if output is truncated
		if(*truncated){*out_len=(ssize_t)OUT_CAP;}	//if truncated, set length of output to max
		else{*out_len=already_read;}

		//reap the child process and ensure timeout kill is sent if deadline passes
		struct timespec nap = { 0, 2 * 1000 * 1000 };	//0 whole second, 2ms to nap
		for (;;) {
			pid_t r = waitpid(pid, status, WNOHANG);	//reap aa child saving an exit status without hanging
			if (r == pid) break;	//child has finished
			if (r < 0 && errno != EINTR) return -1;	//error handling
			if (!grace_end && now_ms() >= deadline) {	//if it works past the deadline
				pthread_mutex_lock(&w->mu);
				kill_slot_locked(&w->slots[a->slot], R_TIMEOUT);	//kill a slot with a specififc flag
				pthread_mutex_unlock(&w->mu);
				grace_end = now_ms() + 1000;	//record that kill signal has been sent
			}
			nanosleep(&nap, NULL);	//short a CPU usage because of infinite loop
		}
	return 0;
	}
}

//resolves host:port and connects a TCP socket using the first reachable address
static int connect_tcp(const char *host, const char *port)
{
    struct addrinfo hints, *res = NULL, *it;
    int fd = -1;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;	//allow IPv4 or IPv6
    hints.ai_socktype = SOCK_STREAM;	//TCP stream socket

    if (getaddrinfo(host, port, &hints, &res) != 0)	//error handling
        return -1;

    for (it = res; it != NULL; it = it->ai_next) {
        fd = socket(it->ai_family, it->ai_socktype | SOCK_CLOEXEC, it->ai_protocol);	//create a socket on address and close automatically on exec()
        if (fd < 0)
            continue;
        if (connect(fd, it->ai_addr, it->ai_addrlen) == 0)	//connected successfully
            break;  
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return fd;
}

//sends all len bytes over socket fd, retrying on EINTR and avoiding SIGPIPE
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

//sends a DONE (exit 127) report with an error message when a job cannot be accepted/started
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

//parses and handles a single protocol line received from the server
static int handle_line(Worker *w, char *line)
{
    char *fields[PROTO_MAX_FIELDS];
    size_t len = strlen(line);
    if (len > 0 && line[len - 1] == '\r')	//strip optional trailing
        line[len - 1] = '\0';
    int count = proto_split_fields(line, fields, PROTO_MAX_FIELDS);
    if (count < 1)
        return 0;
    if (count == 4 && strcmp(fields[0], PROTO_MSG_JOB) == 0) {
        //allocate and populate job arguments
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
        
        //reserve an available concurrency slot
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
        if (slot < 0) {	//all slots are busy
            send_failure(w, jarg->job_id, "worker: no free slot\n");
            free(jarg);
            return 0;
        }
        jarg->slot = slot;
        
        //spawn a detached worker thread to execute the job
        pthread_t tid;
        if (pthread_create(&tid, NULL, job_conn_thread, jarg) != 0) {
            pthread_mutex_lock(&w->mu);	//roll back slot reservation on thread creation failure
            w->slots[slot].active = 0;
            w->running--;
            pthread_mutex_unlock(&w->mu);
            send_failure(w, jarg->job_id, "worker: cannot create thread\n");
            free(jarg);
        } else {
            pthread_detach(tid);
        }
    } else if (count == 2 && strcmp(fields[0], PROTO_MSG_CANCEL) == 0) {
        //cancel any active slot matching the requested job ID
        pthread_mutex_lock(&w->mu);
        for (int i = 0; i < w->k; i++) {
            if (w->slots[i].active && strcmp(w->slots[i].id, fields[1]) == 0)
                kill_slot_locked(&w->slots[i], R_CANCEL);
        }
        pthread_mutex_unlock(&w->mu);
    } else if (strcmp(fields[0], PROTO_OK) == 0) {	//acknowledgment from server
    } else if (strcmp(fields[0], PROTO_ERR) == 0) {
        fprintf(stderr, "worker: server refused us: %s\n", count > 1 ? fields[1] : "?");
        return 1;
    }
    return 0;
}

//signals all active jobs to stop for shutdown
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
            break;	//stop waiting once shutdown grace period expires
    }
    pthread_mutex_unlock(&w->mu);
}

//strictly parses a base-10 integer in [min, max]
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

//thread entry point: runs a job, formats its outcome/output, sends REPORT, and releases slot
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

    //read termination reason and release the slot before sending REPORT
    pthread_mutex_lock(&link->mu);
    int reason = link->slots[jarg->slot].reason;
    link->slots[jarg->slot].active = 0;
    link->slots[jarg->slot].pgid = 0;
    pthread_mutex_unlock(&link->mu);

    const char *body = out;
    size_t body_len = (size_t)out_len;

    //determine protocol status string and report payload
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
        pthread_mutex_lock(&link->write_mutex);	//send header and body together without interleaving
        if (!link->link_dead) {
            if (send_all(link->sock_fd, head, (size_t)n) != 0 ||
                (body_len > 0 && send_all(link->sock_fd, body, body_len) != 0))
                link->link_dead = 1;
        }
        pthread_mutex_unlock(&link->write_mutex);
    }

    free(out);
    free(jarg);

    //decrement active job count and notify shutdown if this was the last running job
    pthread_mutex_lock(&link->mu);
    if (--link->running == 0)
        pthread_cond_broadcast(&link->idle);	//wake shutdown_jobs() if waiting for idle state
    pthread_mutex_unlock(&link->mu);
    return NULL;
}

int main(int argc, char **argv)
{
    int concurrency = 1;
    if (argc < 3 || argc > 4 || argv[1][0] == '\0' ||	//if wrong usage
        (argc == 4 && parse_int_strict(argv[3], 1, 128, &concurrency) != 0)) {
        fprintf(stderr, "Usage: %s <host> <port> [concurrency]\n", argv[0]);
        return 2;
    }

    signal(SIGPIPE, SIG_IGN);	//prevent SIGPIPE from killing worker on closed socket writes
    int selfpipe[2];	//create self pipe to safely wake poll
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
	
	/* the server may still be starting (or restarting): try for about 5 seconds */
    int fd = -1;
    for (int attempt = 0; attempt < 25; attempt++) {
        char wake;
        struct timespec pause_for = {0, 200000000L};

        fd = connect_tcp(argv[1], argv[2]);
        if (fd >= 0)
            break;
        if (read(selfpipe[0], &wake, 1) == 1)   /* SIGTERM or SIGINT while waiting: give up */
            break;
        nanosleep(&pause_for, NULL);
    }
	
    if (fd < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }
    printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], concurrency);
    fflush(stdout);

    
    struct timeval tv = { 1, 0 };	//set a 1-second send timeout on the socket to avoid indefinite blocking on writes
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

    //send initial worker info with limit
    char hello[128];
    int hlen = snprintf(hello, sizeof(hello), "%s|%d\n", PROTO_MSG_WORKER_HELLO, concurrency);
    if (hlen <= 0 || send_all(fd, hello, (size_t)hlen) != 0) {
        close(fd);
        return 1;
    }

    char in[2 * PROTO_MAX_LINE];	//bytes received but not yet cut into lines
    size_t in_len = 0;
    int stop = 0;	//1 = signal, 2 = server gone or refused us
    struct pollfd pfd[2] = {
        { .fd = fd,          .events = POLLIN, .revents = 0 },
        { .fd = selfpipe[0], .events = POLLIN, .revents = 0 },
    };

    //main event loop waiting on either server socket data or signal notification
    while (!stop) {
        if (poll(pfd, 2, -1) < 0) {
            if (errno == EINTR)
                continue;
            stop = 2;
            break;
        }
        if (pfd[1].revents & POLLIN) {	//SIGTERM or SIGINT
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
            if (n == 0) {	//server closed the connection
                stop = 2;
                break;
            }
            in_len += (size_t)n;

            //extract and process all complete newline-delimited messages
            char *start = in;
            char *nl;
            while ((nl = memchr(start, '\n', (size_t)(in + in_len - start))) != NULL) {
                *nl = '\0';
                if (handle_line(&w, start))
                    stop = 2;
                start = nl + 1;
            }
            in_len = (size_t)(in + in_len - start);
            memmove(in, start, in_len);	//keep a half-received line for next time
            if (in_len == sizeof(in))	//a line longer than we accept
                stop = 2;
        }
    }

    if (stop == 1)
        fprintf(stderr, "worker: signal received, stopping jobs\n");
    else
        fprintf(stderr, "worker: server connection lost, stopping jobs\n");

    shutdown_jobs(&w);	//stop running jobs cleanly before closing socket
    close(fd);
    return stop == 1 ? 0 : 1;
}
