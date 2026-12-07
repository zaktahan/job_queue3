#include <stdio.h>
#include <assert.h>
#include <stdatomic.h>
#include <stdarg.h>
#include <string.h>
#include <time.h>

int test_print(const char* format, ...);
int test_clock_gettime(clockid_t clock, struct timespec* ts);

#define clock_gettime test_clock_gettime
#define printf test_print
#define main original_main
#include "job-queue3.c"
#undef main
#undef printf
#undef clock_gettime

atomic_int seen[1000];
atomic_int passed, failed;

sem_t started, release_job;

int hold_job;
int fake_clock;
long long fake_now;

pthread_t timer_thread, workers[6];

int test_clock_gettime(clockid_t clock, struct timespec* ts)
{
    if (!fake_clock || clock != CLOCK_MONOTONIC)
        return clock_gettime(clock, ts);

    ts->tv_sec = fake_now / 1000000000LL;
    ts->tv_nsec = fake_now % 1000000000LL;

    return 0;
}

void wait_sem(sem_t* sem)
{
    int ret;

    do {
        ret = sem_wait(sem);
    } while (ret == -1 && errno == EINTR);

    assert(ret == 0);
}

int test_print(const char* format, ...)
{
    if (strcmp(format, "PASS\n") == 0)
        atomic_fetch_add(&passed, 1);

    else if (strcmp(format, "FAIL\n") == 0)
        atomic_fetch_add(&failed, 1);

    else
    {
        va_list args;

        va_start(args, format);
        int id = va_arg(args, int);
        va_end(args);

        assert(id >= 0 && id < 1000);

        int previous = atomic_fetch_add(&seen[id], 1);

        if (hold_job && id == 0 && previous == 0)
        {
            sem_post(&started);
            wait_sem(&release_job);
        }
    }

    return 0;
}

void wait_ms(int ms)
{
    struct timespec ts = {
        ms / 1000,
        (ms % 1000) * 1000000L
    };

    while (nanosleep(&ts, &ts) == -1 && errno == EINTR)
    {
    }
}

void start(int count)
{
    initialize_job_queue();

    struct sigaction sa = {0};

    sa.sa_handler = handler;
    sigemptyset(&sa.sa_mask);

    assert(sigaction(SIGALRM, &sa, NULL) == 0);

    struct sigevent sev = {0};

    sev.sigev_notify = SIGEV_SIGNAL;
    sev.sigev_signo = SIGALRM;

    assert(timer_create(CLOCK_MONOTONIC, &sev, &timerid) == 0);

    assert(pthread_create(&timer_thread, NULL,
                          job_delta_timeout, NULL) == 0);

    for (int i = 0; i < count; i++)
    {
        assert(pthread_create(&workers[i], NULL,
                              thread_function, NULL) == 0);
    }
}

long long cpu_ns(clockid_t clock)
{
    struct timespec ts;

    assert(clock_gettime(clock, &ts) == 0);

    return (long long)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

void stress(void)
{
    start(6);

    clockid_t clocks[6];
    long long before[6];

    for (int i = 0; i < 6; i++)
    {
        assert(pthread_getcpuclockid(workers[i], &clocks[i]) == 0);

        before[i] = cpu_ns(clocks[i]);
    }

    wait_ms(200);

    assert(passed == 0 && failed == 0);

    for (int i = 0; i < 6; i++)
    {
        assert(cpu_ns(clocks[i]) - before[i] < 100000000LL);
    }

    puts("TC-3.2 PASS");

    for (int i = 0; i < 1000; i++)
    {
        enqueue_delta_job((i * 37) % 1000);
    }

    for (int i = 0; i < 500 && passed < 1000 && failed == 0; i++)
    {
        wait_ms(10);
    }

    shutdown_job_queue(timer_thread, workers, 6);

    assert(passed == 1000 && failed == 0);

    for (int i = 0; i < 1000; i++)
    {
        assert(seen[i] == 1);
    }

    puts("TC-3.1 PASS");
}

void* stop_queue(void* arg)
{
    (void)arg;

    shutdown_job_queue(timer_thread, workers, 1);

    return NULL;
}

void shutdown_test(void)
{
    hold_job = 1;

    assert(sem_init(&started, 0, 0) == 0);
    assert(sem_init(&release_job, 0, 0) == 0);

    start(1);

    enqueue_delta_job(0);

    wait_sem(&started);

    enqueue_delta_job(0);
    enqueue_delta_job(60000);

    pthread_mutex_lock(&job_queue_mutex);

    assert(job_queue != NULL);

    pthread_mutex_unlock(&job_queue_mutex);

    pthread_mutex_lock(&job_delta_queue_mutex);

    assert(job_delta_queue != NULL);

    pthread_mutex_unlock(&job_delta_queue_mutex);

    sigset_t mask;

    sigemptyset(&mask);
    sigaddset(&mask, SIGALRM);

    assert(pthread_sigmask(SIG_BLOCK, &mask, NULL) == 0);

    pthread_t stopper;

    assert(pthread_create(&stopper, NULL, stop_queue, NULL) == 0);

    for (;;)
    {
        pthread_mutex_lock(&job_queue_mutex);

        int stopping = worker_stop;

        pthread_mutex_unlock(&job_queue_mutex);

        if (stopping)
            break;

        wait_ms(1);
    }

    sem_post(&release_job);

    assert(pthread_join(stopper, NULL) == 0);

    assert(passed == 2 && failed == 0 && seen[0] == 2);

    assert(job_queue == NULL && job_delta_queue == NULL);

    sem_destroy(&started);
    sem_destroy(&release_job);

    puts("TC-3.3 PASS");
}

void tick(int ms)
{
    fake_now += (long long)ms * 1000000LL;

    advance_time(fake_now);
}

void ready(int delay)
{
    assert(job_queue && job_queue->delay == delay);

    assert(fake_now - job_queue->submit_time >=
           (long long)delay * 1000000LL);

    struct job* temp = job_queue;

    job_queue = temp->next;

    assert(sem_trywait(&job_queue_count) == 0);

    free(temp);
}

void empty(void)
{
    assert(job_queue == NULL && job_delta_queue == NULL);
}

void deltas(const int* expected, int count)
{
    struct job* temp = job_delta_queue;

    for (int i = 0; i < count; i++)
    {
        assert(temp &&
               temp->time == (long long)expected[i] * 1000000LL);

        temp = temp->next;
    }

    assert(temp == NULL);
}

void unit(void)
{
    fake_clock = 1;
    fake_now = 1000000000LL;

    initialize_job_queue();

    struct sigevent sev = {0};

    sev.sigev_notify = SIGEV_NONE;

    assert(timer_create(CLOCK_MONOTONIC, &sev, &timerid) == 0);

    // TC-1.1

    enqueue_delta_job(100);
    enqueue_delta_job(250);
    enqueue_delta_job(500);

    deltas((int[]){100, 150, 250}, 3);

    tick(100);
    ready(100);

    tick(150);
    ready(250);

    tick(250);
    ready(500);

    empty();

    puts("TC-1.1 PASS");

    // TC-1.2

    enqueue_delta_job(400);
    enqueue_delta_job(100);
    enqueue_delta_job(250);
    enqueue_delta_job(100);

    deltas((int[]){100, 0, 150, 150}, 4);

    tick(100);
    ready(100);
    ready(100);

    tick(150);
    ready(250);

    tick(150);
    ready(400);

    empty();

    puts("TC-1.2 PASS");

    // TC-1.3

    enqueue_delta_job(0);
    ready(0);

    empty();

    enqueue_delta_job(100);
    enqueue_delta_job(0);

    ready(0);

    tick(100);
    ready(100);

    empty();

    puts("TC-1.3 PASS");

    // TC-2.1

    enqueue_delta_job(100);
    enqueue_delta_job(150);
    enqueue_delta_job(200);
    enqueue_delta_job(600);

    tick(250);

    ready(100);
    ready(150);
    ready(200);

    assert(job_queue == NULL);

    deltas((int[]){350}, 1);

    tick(350);
    ready(600);

    empty();

    puts("TC-2.1 PASS");

    // TC-2.2

    enqueue_delta_job(120);
    enqueue_delta_job(300);
    enqueue_delta_job(500);

    for (int t = 50; t <= 500; t += 50)
    {
        tick(50);

        if (t == 150)
            ready(120);

        if (t == 300)
            ready(300);

        if (t == 500)
            ready(500);

        assert(job_queue == NULL);
    }

    empty();

    puts("TC-2.2 PASS");

    // TC-2.3

    tick(1000);

    empty();

    puts("TC-2.3 PASS");

    timer_delete(timerid);

    sem_destroy(&job_queue_count);
    sem_destroy(&job_delta_queue_count);

    pthread_mutex_destroy(&job_queue_mutex);
    pthread_mutex_destroy(&job_delta_queue_mutex);
}

int main(int argc, char** argv)
{
    assert(argc == 2);

    if (strcmp(argv[1], "unit") == 0)
        unit();

    else if (strcmp(argv[1], "stress") == 0)
        stress();

    else if (strcmp(argv[1], "shutdown") == 0)
        shutdown_test();

    else
        return 1;

    return 0;
}
