#ifndef SCHEDULER_H
#define SCHEDULER_H

#include <pthread.h>
#include <stddef.h>

/* Represents one task in the scheduler queue, its limits, age, and linked-list pointer. */
typedef struct Job {
    char id[32];
    int timeout;
    int priority;
    int age;
    char command[4096];
    struct Job *next;
} Job;

/* Holds the linked list of queued jobs, job count, and a lock for safe thread access. */
typedef struct Scheduler {
    Job *head;
    Job *tail;
    size_t count;
    pthread_mutex_t mutex;
} Scheduler;

/* Initializes the scheduler queue and lock before use. */
int scheduler_init(Scheduler *scheduler);

/* Adds a new job to the back of the scheduler queue. */
int scheduler_add(Scheduler *scheduler, Job *job);

/* Picks and removes the next job to run based on shortest effective timeout and aging. */
Job *scheduler_next(Scheduler *scheduler);

/* Removes a queued job by its ID so it will not run. */
Job *scheduler_cancel(Scheduler *scheduler, const char *job_id);

/* Cleans up the scheduler lock once the queue is empty. */
int scheduler_destroy(Scheduler *scheduler);

#endif
