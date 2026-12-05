#include "scheduler_policy3.h"
#include <errno.h>
#include <string.h>

/* How much a job's effective timeout drops each time it waits while another job is picked. */
#define SCHEDULER_AGING_STEP 1
/* Upper cap on age so age counters stay safe and cannot overflow. */
#define SCHEDULER_MAX_AGE 1000000

/* Calculates a job's adjusted timeout after subtracting aging bonus, keeping it at least 1. */
static int effective_timeout(const Job *job)
{
    int age = job->age > SCHEDULER_MAX_AGE ? SCHEDULER_MAX_AGE : job->age;
    int bonus = age * SCHEDULER_AGING_STEP;
    int eff = job->timeout - bonus;
    return eff < 1 ? 1 : eff;
}

/* Sets up an empty scheduler queue and initializes its thread lock. */
int scheduler_init(Scheduler *scheduler)
{
    if (scheduler == NULL) {
        errno = EINVAL;
        return -1;
    }

    scheduler->head = NULL;
    scheduler->tail = NULL;
    scheduler->count = 0;

    int rc = pthread_mutex_init(&scheduler->mutex, NULL);
    if (rc != 0) {
        errno = rc;
        return -1;
    }

    return 0;
}

/* Validates and appends a new job to the queue with age set to 0. */
int scheduler_add(Scheduler *scheduler, Job *job)
{
    if (scheduler == NULL || job == NULL || job->timeout <= 0 ||
        job->id[0] == '\0') {
        errno = EINVAL;
        return -1;
    }

    int rc = pthread_mutex_lock(&scheduler->mutex);
    if (rc != 0) {
        errno = rc;
        return -1;
    }

    for (Job *p = scheduler->head; p != NULL; p = p->next) {
        if (p == job || strcmp(p->id, job->id) == 0) {
            pthread_mutex_unlock(&scheduler->mutex);
            errno = EEXIST;
            return -1;
        }
    }

    job->age = 0;
    job->next = NULL;

    if (scheduler->tail != NULL)
        scheduler->tail->next = job;
    else
        scheduler->head = job;

    scheduler->tail = job;
    scheduler->count++;

    pthread_mutex_unlock(&scheduler->mutex);

    return 0;
}

/* Picks the best job using shortest effective timeout + aging, ages waiting jobs, and removes the picked job. */
Job *scheduler_next(Scheduler *scheduler)
{
    if (scheduler == NULL) {
        errno = EINVAL;
        return NULL;
    }

    int rc = pthread_mutex_lock(&scheduler->mutex);
    if (rc != 0) {
        errno = rc;
        return NULL;
    }

    if (scheduler->head == NULL) {
        pthread_mutex_unlock(&scheduler->mutex);
        return NULL;
    }

    Job *best = scheduler->head;
    Job *best_prev = NULL;
    Job *prev = NULL;
    int best_eff = effective_timeout(best);

    for (Job *current = scheduler->head; current != NULL;
         current = current->next) {
        int cur_eff = effective_timeout(current);
        if (cur_eff < best_eff || (cur_eff == best_eff && current->age > best->age)) {
            best = current;
            best_prev = prev;
            best_eff = cur_eff;
        }
        prev = current;
    }

    for (Job *cur = scheduler->head; cur != NULL; cur = cur->next) {
        if (cur != best && cur->age < SCHEDULER_MAX_AGE) {
            cur->age++;
        }
    }

    if (best_prev == NULL)
        scheduler->head = best->next;
    else
        best_prev->next = best->next;

    if (scheduler->tail == best)
        scheduler->tail = best_prev;

    best->next = NULL;
    scheduler->count--;

    pthread_mutex_unlock(&scheduler->mutex);

    return best;
}

/* Finds a queued job by ID, removes it from the queue, and returns it to the caller. */
Job *scheduler_cancel(Scheduler *scheduler, const char *job_id)
{
    if (scheduler == NULL || job_id == NULL || job_id[0] == '\0') {
        errno = EINVAL;
        return NULL;
    }

    int rc = pthread_mutex_lock(&scheduler->mutex);
    if (rc != 0) {
        errno = rc;
        return NULL;
    }

    Job *prev = NULL;
    Job *current = scheduler->head;

    while (current != NULL) {
        if (strcmp(current->id, job_id) == 0) {
            if (prev == NULL)
                scheduler->head = current->next;
            else
                prev->next = current->next;

            if (scheduler->tail == current)
                scheduler->tail = prev;

            current->next = NULL;
            scheduler->count--;

            pthread_mutex_unlock(&scheduler->mutex);

            return current;
        }

        prev = current;
        current = current->next;
    }

    pthread_mutex_unlock(&scheduler->mutex);

    errno = ENOENT;
    return NULL;
}

/* Destroys the scheduler's mutex once the queue is completely empty. */
int scheduler_destroy(Scheduler *scheduler)
{
    if (scheduler == NULL) {
        errno = EINVAL;
        return -1;
    }

    int rc = pthread_mutex_lock(&scheduler->mutex);
    if (rc != 0) {
        errno = rc;
        return -1;
    }

    if (scheduler->head != NULL) {
        pthread_mutex_unlock(&scheduler->mutex);
        errno = EBUSY;
        return -1;
    }

    pthread_mutex_unlock(&scheduler->mutex);

    rc = pthread_mutex_destroy(&scheduler->mutex);
    if (rc != 0) {
        errno = rc;
        return -1;
    }

    return 0;
}
