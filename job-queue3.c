#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <time.h>
#include <stdio.h>
#include <errno.h>

struct job {
    struct job* next;
    long long time;
    int delay;
    long long submit_time;
};

struct job* job_delta_queue;
struct job* job_queue;

pthread_mutex_t job_queue_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t job_delta_queue_mutex = PTHREAD_MUTEX_INITIALIZER;

sem_t job_queue_count;
sem_t job_delta_queue_count;

timer_t timerid;
long long last_time;
int timer_stop = 0;
int worker_stop = 0;

long long current_time(void)
{
    struct timespec ts;

    if (clock_gettime(CLOCK_MONOTONIC, &ts) == -1)
    {
        perror("clock_gettime");
        exit(1);
    }

    return (long long)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

void initialize_job_queue(void)
{
    job_queue = NULL;
    job_delta_queue = NULL;

    if (sem_init(&job_queue_count, 0, 0) == -1 ||
        sem_init(&job_delta_queue_count, 0, 0) == -1)
    {
        perror("sem_init");
        exit(1);
    }

    last_time = current_time();
}

void process_job(struct job* job)
{
    long long elapsed = current_time() - job->submit_time;

    printf("Requested: %d ms, Actual: %.3f ms\n",
           job->delay, elapsed / 1000000.0);

    if (elapsed >= (long long)job->delay * 1000000LL)
    {
        printf("PASS\n");
    }
    else
    {
        printf("FAIL\n");
    }
}

void* thread_function(void* arg)
{
    (void)arg;

    while (1)
    {
        struct job* next_job;
        int ret;

        do {
            ret = sem_wait(&job_queue_count);
        } while (ret == -1 && errno == EINTR);

        if (ret == -1)
        {
            perror("sem_wait");
            exit(1);
        }

        pthread_mutex_lock(&job_queue_mutex);

        if (worker_stop && job_queue == NULL)
        {
            pthread_mutex_unlock(&job_queue_mutex);
            break;
        }

        next_job = job_queue;
        job_queue = job_queue->next;

        pthread_mutex_unlock(&job_queue_mutex);

        process_job(next_job);
        free(next_job);
    }

    return NULL;
}

void enqueue_job(struct job* new_job)
{
    pthread_mutex_lock(&job_queue_mutex);

    new_job->next = NULL;

    if (job_queue == NULL)
    {
        job_queue = new_job;
    }
    else
    {
        struct job* temp = job_queue;

        while (temp->next != NULL)
            temp = temp->next;

        temp->next = new_job;
    }

    sem_post(&job_queue_count);

    pthread_mutex_unlock(&job_queue_mutex);
}

void advance_time(long long now)
{
    long long elapsed = now - last_time;
    last_time = now;

    while (job_delta_queue != NULL &&
           elapsed >= job_delta_queue->time)
    {
        struct job* next_job = job_delta_queue;

        elapsed -= next_job->time;

        job_delta_queue = job_delta_queue->next;

        next_job->time = 0;

        enqueue_job(next_job);
    }

    if (job_delta_queue != NULL)
        job_delta_queue->time -= elapsed;
}

void arm_timer(void)
{
    struct itimerspec its = {0};

    if (job_delta_queue != NULL)
    {
        long long deadline = last_time + job_delta_queue->time;

        its.it_value.tv_sec = deadline / 1000000000LL;
        its.it_value.tv_nsec = deadline % 1000000000LL;
    }

    if (timer_settime(timerid, TIMER_ABSTIME, &its, NULL) == -1)
    {
        perror("timer_settime");
        exit(1);
    }
}

void enqueue_delta_job(int time)
{
    if (time < 0)
        return;

    struct job* new_job = malloc(sizeof(struct job));

    if (new_job == NULL)
    {
        perror("malloc");
        exit(1);
    }

    new_job->time = (long long)time * 1000000LL;
    new_job->delay = time;

    pthread_mutex_lock(&job_delta_queue_mutex);

    if (timer_stop)
    {
        pthread_mutex_unlock(&job_delta_queue_mutex);
        free(new_job);
        return;
    }

    long long now = current_time();

    new_job->submit_time = now;

    advance_time(now);

    struct job* temp = job_delta_queue;
    struct job* before = NULL;

    while (temp != NULL && new_job->time >= temp->time)
    {
        new_job->time -= temp->time;
        before = temp;
        temp = temp->next;
    }

    new_job->next = temp;

    if (before == NULL)
        job_delta_queue = new_job;
    else
        before->next = new_job;

    if (temp != NULL)
        temp->time -= new_job->time;

    advance_time(now);

    arm_timer();

    pthread_mutex_unlock(&job_delta_queue_mutex);
}

void handler(int signum)
{
    (void)signum;

    int saved_errno = errno;

    sem_post(&job_delta_queue_count);

    errno = saved_errno;
}

void* job_delta_timeout(void* arg)
{
    (void)arg;

    while (1)
    {
        int ret;

        do {
            ret = sem_wait(&job_delta_queue_count);
        } while (ret == -1 && errno == EINTR);

        if (ret == -1)
        {
            perror("sem_wait");
            exit(1);
        }

        pthread_mutex_lock(&job_delta_queue_mutex);

        if (timer_stop)
        {
            pthread_mutex_unlock(&job_delta_queue_mutex);
            break;
        }

        advance_time(current_time());

        arm_timer();

        pthread_mutex_unlock(&job_delta_queue_mutex);
    }

    return NULL;
}

void shutdown_job_queue(pthread_t timer_thread,
                        pthread_t* workers, int count)
{
    pthread_mutex_lock(&job_delta_queue_mutex);

    timer_stop = 1;

    advance_time(current_time());

    while (job_delta_queue != NULL)
    {
        struct job* temp = job_delta_queue;

        job_delta_queue = job_delta_queue->next;

        free(temp);
    }

    arm_timer();

    pthread_mutex_unlock(&job_delta_queue_mutex);

    sem_post(&job_delta_queue_count);

    pthread_join(timer_thread, NULL);

    pthread_mutex_lock(&job_queue_mutex);

    worker_stop = 1;

    pthread_mutex_unlock(&job_queue_mutex);

    for (int i = 0; i < count; i++)
        sem_post(&job_queue_count);

    for (int i = 0; i < count; i++)
        pthread_join(workers[i], NULL);

    sigset_t mask;

    sigemptyset(&mask);
    sigaddset(&mask, SIGALRM);

    pthread_sigmask(SIG_BLOCK, &mask, NULL);

    timer_delete(timerid);

    sem_destroy(&job_delta_queue_count);
    sem_destroy(&job_queue_count);

    pthread_mutex_destroy(&job_delta_queue_mutex);
    pthread_mutex_destroy(&job_queue_mutex);
}

int main(void)
{
    initialize_job_queue();

    struct sigaction sa = {0};

    sa.sa_handler = handler;

    sigemptyset(&sa.sa_mask);

    if (sigaction(SIGALRM, &sa, NULL) == -1)
    {
        perror("sigaction");
        return 1;
    }

    struct sigevent sev = {0};

    sev.sigev_notify = SIGEV_SIGNAL;
    sev.sigev_signo = SIGALRM;

    if (timer_create(CLOCK_MONOTONIC, &sev, &timerid) == -1)
    {
        perror("timer_create");
        return 1;
    }

    pthread_t timer_thread;
    pthread_t workers[3];

    if (pthread_create(&timer_thread, NULL,
                       job_delta_timeout, NULL) != 0)
    {
        fprintf(stderr, "pthread_create failed\n");
        return 1;
    }

    for (int i = 0; i < 3; i++)
    {
        if (pthread_create(&workers[i], NULL,
                           thread_function, NULL) != 0)
        {
            fprintf(stderr, "pthread_create failed\n");
            return 1;
        }
    }

    for (int i = 0; i < 1000; i++)
    {
        enqueue_delta_job(rand() % 500);
    }

    struct timespec wait_time = {3, 0};

    while (nanosleep(&wait_time, &wait_time) == -1 &&
           errno == EINTR)
        ;

    shutdown_job_queue(timer_thread, workers, 3);

    return 0;
}
