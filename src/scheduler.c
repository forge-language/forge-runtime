#include "forge_runtime.h"
#include "arena_internal.h"
#include "work_queue.h"
#include "forge/event.h"
#include "handle_internal.h"
#include "forge/platform.h"
#include "forge/thread.h"
#include <stdlib.h>
#include <stdbool.h>
#include <stddef.h>
#include <string.h>
#include <stdatomic.h>
#include <assert.h>
#include <limits.h>
#include <setjmp.h>
#include <stdio.h>
#ifdef FORGE_OS_WINDOWS
#include <windows.h>
#else
#include <time.h>
#endif

static char *fr_strdup(const char *s) {
    size_t n = strlen(s);
    char *out = (char *)malloc(n + 1);
    if (!out) return NULL;
    memcpy(out, s, n + 1);
    return out;
}

#define MAILBOX_CAP 256
#define FR_RESTART_LIMIT 5
#define FR_RESTART_WINDOW_MS 10000
#define FR_OFFLOAD_THREADS 16
#define FR_OFFLOAD_QUEUE_CAP 256

enum { OFFLOAD_QUEUED = 0, OFFLOAD_RUNNING, OFFLOAD_DONE };
typedef struct fr_offload_job {
    fr_offload_fn fn;
    void *arg;
    fr_offload_cleanup_fn cleanup;
    fr_coro_t *coro;
    int state;
    struct fr_offload_job *cleanup_next;
} fr_offload_job_t;

typedef struct {
    fr_thread_t *threads[FR_OFFLOAD_THREADS];
    int thread_count;
    int stopping;
    fr_cond_t *work_cond;
    fr_offload_job_t *ring[FR_OFFLOAD_QUEUE_CAP];
    size_t head;
    size_t count;
    size_t reserved;
    fr_coro_t *wait_head;
    fr_coro_t *wait_tail;
} fr_offload_pool_t;

enum { POOL_JOB_QUEUED = 0, POOL_JOB_RUNNING, POOL_JOB_DONE, POOL_JOB_DISCARDED };
typedef struct fr_pool_job {
    int64_t handle;
    fr_scheduler_t *sched;
    fr_sched_native_fn1_t fn;
    int64_t arg;
    int64_t result;
    int state;
    int joined;
    int queued_in_ring;
    struct fr_pool_job *prev;
    struct fr_pool_job *next;
} fr_pool_job_t;

typedef struct {
    int tag;
    int64_t value;
    void *payload;
    size_t payload_size;
} fr_mailbox_entry_t;

struct fr_coro {
    fr_coro_fn fn;
    void *state;
    void *initial; /* Bytes of state before the first run, kept for a coroutine restart. */
    size_t state_size;
    /* The zero-size callback state stays writable, malloc-aligned and distinct from its handle. */
    _Alignas(max_align_t) unsigned char empty_state;
    bool on_queue;
    bool executing;
    bool restart; /* Trapped under the coroutine policy; replaced when its worker commits. */
    bool transient; /* Released when it finishes; cleared once that has happened. */
    bool counted_active;
    bool counted_io;
    bool await_ready;
    bool offload_ready;
    bool offload_waiting_space;
    bool offload_reserved;
    fr_coro_status_t status;
    int step;
    int id;
    int await_fd;
    int recv_tag;
    bool timed;
    bool timer_armed;
    int64_t deadline;
    fr_coro_t *timer_next;
    fr_coro_t *offload_wait_next;
    fr_offload_job_t *offload_job;
    uint64_t ext_ticket;
    bool ext_ready;
    int64_t ext_value;
    fr_coro_ext_drop_fn ext_drop;
    void *ext_drop_arg;
    fr_process_t *proc;
    struct fr_coro *next, *prev;
    /* The coroutine of the same process that started this one. It stays allocated until this
     * one finishes: initial state can refer to the arena of the parent. */
    struct fr_coro *parent;
    size_t children;
    fr_arena_t *arena;
};

struct fr_process {
    char *name;
    fr_scheduler_t *sched;
    size_t mailbox_head;
    size_t mailbox_count;
    fr_coro_t *coros;
    fr_coro_t *coro_tail;
    int next_coro_id;
    int has_recv_waiters; /* Protected by the scheduler lock. */
    fr_coro_fn receive_handler;
    size_t receive_state_size;
    fr_message_handler_fn on_message;
    fr_process_t *handler_next;
    int handler_scheduled;
    int is_supervisor;
    int supervised;
    fr_process_t *supervisor; /* The first supervisor that registered this child. */
    fr_init_fn init;
    int restartable;
    void *args;
    size_t args_size;
    int dynamic, detached;
    int ended; /* Never runs again. Written under the scheduler and the process lock. */
    size_t live, walkers;
    /* The fields down to restart_next are protected by the scheduler lock. */
    size_t active; /* Queued or executing coroutines, plus running handlers and initializers. */
    int initializing; /* A restart holds back messages until the initializer returns. */
    int restart_pending, restart_queued, restarting;
    fr_process_t *restart_next;
    int64_t restart_times[FR_RESTART_LIMIT]; /* Ring of a supervisor's latest restarts. */
    size_t restart_count;
    /* Set by a trap, and while a supervisor stops the process. Running code
     * polls it through fr_stop_point; a restart clears it. */
    atomic_int failed;
    fr_arena_t *init_arena;
    fr_restart_policy_t restart_policy;
    fr_process_t **children;
    size_t child_count;
    int worker_id;
    int64_t handle; /* Zero until registration completes. */
    fr_mutex_t *lock;
    fr_cond_t *msg_cond;
    struct fr_process *next;
    fr_mailbox_entry_t messages[];
};

struct fr_scheduler {
    fr_process_t *processes, *retired_processes;
    int stopped;
    int worker_count;
    atomic_int running;
    atomic_int workers_started;
    int stopping;
    atomic_int has_supervisor;
    size_t runnable;
    size_t active_coros;
    fr_process_t *handler_head, *handler_tail;
    size_t executing_handlers;
    fr_process_t *restart_head, *restart_tail;
    size_t restarts; /* Pending, queued and running restarts. */
    int supervisor_failed;
    size_t polls; /* Threads inside the event loop, which hands back raw coroutine pointers. */
    fr_coro_t *retired; /* Unlinked coroutines, finished or restarted, that an active poll can still name. */
    size_t waiting_io;
    fr_coro_t *timers;
    int64_t (*clock_ms)(void);
    unsigned next_queue;
    unsigned next_worker;
    int native_pending;
    /* -1 leaves unobserved pools untracked. First multi-worker query derives the
     * claimed count from pending minus queued, under lock; later claims and
     * completions maintain it. Stop retains both the ledger and backlog. */
    int native_executing;
    fr_thread_t **workers;
    fr_run_queue_t *worker_queues;
    fr_native_queue_t *native_queues;
    fr_event_loop_t *event_loop;
    fr_mutex_t *lock;
    fr_cond_t *idle_cond;
    fr_cond_t *state_cond;
    fr_offload_pool_t *offload;
    fr_pool_job_t *pool_jobs;
    fr_cond_t *pool_job_cond;
    uint64_t next_ext_ticket;
};

static _Thread_local fr_coro_t *tls_current_coro = NULL;
static _Thread_local int tls_worker_id = -1;
static _Thread_local fr_scheduler_t *tls_worker_scheduler = NULL;
static _Thread_local int *tls_reductions_remaining = NULL;
static _Atomic(fr_scheduler_t *) g_global_sched = NULL;

fr_coro_t *fr_coro_current(void) {
    return tls_current_coro;
}

fr_arena_t *fr_coro_get_arena(fr_coro_t *coro) {
    if (!coro) return NULL;
    if (!coro->arena) coro->arena = fr_arena_create(0);
    return coro->arena;
}

static fr_arena_t *scheduler_coro_arena_provider(void) {
    return fr_coro_get_arena(tls_current_coro);
}

fr_scheduler_t *fr_scheduler_global(void) {
    return g_global_sched;
}

void fr_scheduler_set_global(fr_scheduler_t *sched) {
    g_global_sched = sched;
}

int fr_sched_pool_available(void) {
    fr_scheduler_t *sched = g_global_sched;
    return sched && sched->running && sched->workers_started;
}

static int default_worker_count(int n) {
    if (n > 0) return n;
    long cpus = fr_platform_available_cpu_count();
    return cpus > 0 ? (int)cpus : 4;
}

static int mailbox_push(fr_process_t *proc, fr_mailbox_entry_t msg) {
    if (proc->mailbox_count >= MAILBOX_CAP) return 0;
    size_t tail = (proc->mailbox_head + proc->mailbox_count) % MAILBOX_CAP;
    proc->messages[tail] = msg;
    proc->mailbox_count++;
    return 1;
}

static size_t mailbox_find(fr_process_t *proc, int tag) {
    for (size_t i = 0; i < proc->mailbox_count; i++) {
        if (!tag || proc->messages[(proc->mailbox_head + i) % MAILBOX_CAP].tag == tag)
            return i;
    }
    return proc->mailbox_count;
}

static int mailbox_take(fr_process_t *proc, int tag, fr_msg_t *out) {
    size_t offset = mailbox_find(proc, tag);
    if (offset == proc->mailbox_count) return 0;
    const fr_mailbox_entry_t *entry = &proc->messages[(proc->mailbox_head + offset) % MAILBOX_CAP];
    *out = (fr_msg_t){ .tag = entry->tag, .value = entry->value, .payload = entry->payload,
                       .payload_size = entry->payload_size, .owns_payload = entry->payload != NULL };
    for (; offset; --offset) {
        size_t pos = proc->mailbox_head + offset;
        proc->messages[pos % MAILBOX_CAP] = proc->messages[(pos - 1) % MAILBOX_CAP];
    }
    proc->mailbox_head = (proc->mailbox_head + 1) % MAILBOX_CAP;
    proc->mailbox_count--;
    return 1;
}

static int mailbox_pop(fr_process_t *proc, fr_msg_t *out) {
    return mailbox_take(proc, 0, out);
}

void fr_scheduler_set_clock(fr_scheduler_t *sched, int64_t (*clock_ms)(void)) {
    if (!sched) return;
    sched->clock_ms = clock_ms;
}

static int64_t now_ms(fr_scheduler_t *sched) {
    if (sched && sched->clock_ms) return sched->clock_ms();
#ifdef FORGE_OS_WINDOWS
    return (int64_t)GetTickCount64();
#else
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts)) abort();
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
#endif
}

/* Only parked coroutines are linked. Preserve the original deadline if a
 * competing receiver wins the message before this worker resumes. */
static void cancel_timer(fr_scheduler_t *sched, fr_coro_t *c) {
    if (!c->timer_armed) return;
    fr_coro_t **link = &sched->timers;
    while (*link && *link != c) link = &(*link)->timer_next;
    if (*link) *link = c->timer_next;
    c->timer_next = NULL;
    c->timer_armed = false;
}

static void arm_timer_locked(fr_scheduler_t *sched, fr_coro_t *coro) {
    assert(!coro->timer_armed);
    fr_coro_t **link = &sched->timers;
    while (*link && (*link)->deadline < coro->deadline)
        link = &(*link)->timer_next;
    coro->timer_next = *link;
    *link = coro;
    coro->timer_armed = true;
    fr_cond_signal(sched->state_cond);
}

int fr_coro_sleep_ms(fr_coro_t *c, int64_t ms) {
    if (!c || !c->proc) return 1;
    if (!c->timed && ms <= 0) return 1;
    int64_t now = now_ms(c->proc->sched);
    if (!c->timed) {
        c->timed = true;
        c->deadline = ms > INT64_MAX - now ? INT64_MAX : now + ms;
    }
    if (now >= c->deadline) {
        c->timed = false;
        return 1;
    }
    return 0;
}

int fr_coro_recv_tag(fr_coro_t *c, int tag, int64_t timeout_ms, fr_msg_t *out) {
    if (!c || !c->proc || !out) return 0;
    fr_process_t *proc = c->proc;
    fr_mutex_lock(proc->lock);
    int result = mailbox_take(proc, tag, out);
    fr_mutex_unlock(proc->lock);
    if (!result && timeout_ms >= 0) {
        int64_t now = now_ms(proc->sched);
        if (!c->timed) {
            c->timed = true;
            c->deadline = timeout_ms > INT64_MAX - now ? INT64_MAX : now + timeout_ms;
        }
        if (now >= c->deadline) result = -1;
    }
    c->recv_tag = result ? 0 : tag;
    if (result) c->timed = false;
    return result;
}

/* All contribution changes happen under sched->lock, including await while
 * executing and readiness published before the invocation returns. */
static void refresh_coro_counts_locked(fr_scheduler_t *sched, fr_coro_t *coro) {
    int active = coro->executing ||
        (coro->status != FR_CORO_DONE && coro->status != FR_CORO_ERROR);
    int io = coro->status == FR_CORO_WAITING_IO &&
        coro->await_fd >= 0 && !coro->await_ready;
    if (active != coro->counted_active) {
        if (active) { sched->active_coros++; coro->proc->live++; }
        else { sched->active_coros--; coro->proc->live--; }
        coro->counted_active = active;
    }
    if (io != coro->counted_io) {
        if (io) sched->waiting_io++;
        else sched->waiting_io--;
        coro->counted_io = io;
    }
}

static void notify_completion_locked(fr_scheduler_t *sched);

#ifndef NDEBUG
static void check_dispatch_inventory_locked(fr_scheduler_t *sched) {
    size_t coroutines = 0, native = 0;
    for (int i = 0; i < sched->worker_count; i++) {
        coroutines += sched->worker_queues[i].count;
        native += sched->native_queues[i].count;
    }
    assert(coroutines <= sched->active_coros);
    assert(coroutines + native == sched->runnable);
}
#else
#define check_dispatch_inventory_locked(sched) ((void)0)
#endif

/* Scheduler state and queue publication share this mutex. A running coroutine
 * stays exclusively owned by its worker until the worker commits its result. */
static void enqueue_coro_locked(fr_scheduler_t *sched, fr_coro_t *coro) {
    if (!coro || coro->on_queue || coro->executing) return;
    if (coro->status != FR_CORO_RUNNING) return;
    int wid = coro->proc->worker_id % sched->worker_count;
    if (!fr_run_queue_try_push_owned(&sched->worker_queues[wid], coro)) {
        coro->status = FR_CORO_ERROR;
        coro->transient = false; /* Its waits are still attached: keep it until the process ends. */
        refresh_coro_counts_locked(sched, coro);
        /* A failed wake can retire the last active coroutine while the run
         * controller sleeps. Publish that completion even without a worker. */
        notify_completion_locked(sched);
        check_dispatch_inventory_locked(sched);
        return;
    }
    coro->on_queue = 1;
    coro->proc->active++;
    sched->runnable++;
    check_dispatch_inventory_locked(sched);
    fr_cond_signal(sched->idle_cond);
}

static void event_resume_cb(fr_event_loop_t *loop, int fd, uint32_t events, void *userdata) {
    (void)loop;
    (void)fd;
    (void)events;
    fr_coro_t *coro = (fr_coro_t *)userdata;
    if (!coro || !coro->proc || !coro->proc->sched) return;
    fr_scheduler_t *sched = coro->proc->sched;
    fr_mutex_lock(sched->lock);
    if (coro->await_fd >= 0) {
        coro->await_ready = 1;
        if (!coro->executing && coro->status == FR_CORO_WAITING_IO) {
            coro->status = FR_CORO_RUNNING;
            enqueue_coro_locked(sched, coro);
        }
        refresh_coro_counts_locked(sched, coro);
    }
    fr_mutex_unlock(sched->lock);
}

#define FR_REDUCTION_BUDGET 2000

static void scan_enqueue_runnable(fr_scheduler_t *sched) {
    for (fr_process_t *p = sched->processes; p; p = p->next) {
        for (fr_coro_t *c = p->coros; c; c = c->next)
            enqueue_coro_locked(sched, c);
    }
}

typedef struct {
    fr_scheduler_t *sched;
    int wid;
} fr_worker_arg_t;

/* The run-loop predicate needs a completion wake only when all work is done.
 * I/O registration has its own wake, and stop still broadcasts to all waiters.
 * Test this predicate while holding the same mutex as fr_scheduler_run. */
static int scheduler_drained_locked(fr_scheduler_t *sched) {
    return !sched->active_coros && !sched->native_pending &&
           !sched->handler_head && !sched->executing_handlers && !sched->restarts;
}

static void notify_completion_locked(fr_scheduler_t *sched) {
    if (scheduler_drained_locked(sched)) fr_cond_signal(sched->state_cond);
}

typedef struct {
    jmp_buf target;
    uint64_t checkpoint;
    fr_cleanup_t *cleanup;
    int supervised;
    int unwinding;
    fr_process_t *proc;
    fr_coro_t *coro; /* NULL for a handler or an initializer. */
    fr_process_t *stopped; /* The process or supervisor this trap stopped. */
} execution_t;

static _Thread_local execution_t *execution;

void fr_cleanup_push(fr_cleanup_t *entry, void (*release)(int64_t), int64_t token) {
    if (!execution) return;
    *entry = (fr_cleanup_t){execution->cleanup, release, token};
    execution->cleanup = entry;
}

void fr_cleanup_remove(fr_cleanup_t *entry) {
    if (!execution) return;
    fr_cleanup_t **link = &execution->cleanup;
    while (*link && *link != entry) link = &(*link)->previous;
    if (*link) *link = entry->previous;
}

static void stop_parked(fr_process_t *leader);
static fr_process_t *claim_failure(const execution_t *frame, const char *message);

/* Every record is unlinked before its release runs, so a release that traps
 * resumes here with the remaining ones. */
static _Noreturn void unwind_execution(void) {
    while (execution->cleanup) {
        fr_cleanup_t *entry = execution->cleanup;
        execution->cleanup = entry->previous;
        entry->release(entry->token);
    }
    fr_unwind_pins(execution->checkpoint);
    if (execution->stopped) stop_parked(execution->stopped);
    longjmp(execution->target, 1);
}

_Noreturn void fr_trap(const char *message) {
    if (!execution || !execution->supervised) {
        fprintf(stderr, "%s\n", message);
        exit(1);
    }
    /* A cleanup record can own the message, so report it before unwinding. */
    if (!execution->unwinding) {
        execution->unwinding = 1;
        execution->stopped = claim_failure(execution, message);
    }
    unwind_execution();
}

void fr_stop_point(void) {
    if (!execution || execution->unwinding || !execution->proc->failed) return;
    execution->unwinding = 1;
    unwind_execution();
}

static void check_suspend(void) {
    if (execution && fr_mutex_pinned_since(execution->checkpoint))
        fr_trap("Forge suspension while holding a mutex");
}

int fr_process_failed(fr_process_t *proc) { return proc->failed; }

static void offload_wake_waiter_locked(fr_scheduler_t *sched, fr_offload_pool_t *pool) {
    if (!pool || pool->stopping || !pool->wait_head) return;
    if (pool->count + pool->reserved >= FR_OFFLOAD_QUEUE_CAP) return;
    fr_coro_t *w = pool->wait_head;
    pool->wait_head = w->offload_wait_next;
    if (!pool->wait_head) pool->wait_tail = NULL;
    w->offload_wait_next = NULL;
    w->offload_waiting_space = false;
    w->offload_ready = true;
    if (!w->executing && w->status == FR_CORO_WAITING_OFFLOAD) {
        w->status = FR_CORO_RUNNING;
        enqueue_coro_locked(sched, w);
    }
}

static void offload_unlink_waiter_locked(fr_offload_pool_t *pool, fr_coro_t *c) {
    if (!pool || !c->offload_waiting_space) return;
    fr_coro_t *prev = NULL, *cur = pool->wait_head;
    while (cur && cur != c) {
        prev = cur;
        cur = cur->offload_wait_next;
    }
    if (cur == c) {
        if (prev) prev->offload_wait_next = c->offload_wait_next;
        else pool->wait_head = c->offload_wait_next;
        if (pool->wait_tail == c) pool->wait_tail = prev;
    }
    c->offload_wait_next = NULL;
    c->offload_waiting_space = false;
}

typedef struct {
    fr_coro_ext_drop_fn fn;
    void *arg;
    int delivered;
    int64_t value;
} ext_drop_record_t;

static void coro_detach_waits_locked(fr_scheduler_t *sched, fr_coro_t *c,
                                     fr_offload_job_t **done_jobs,
                                     ext_drop_record_t *ext_out) {
    cancel_timer(sched, c);
    c->timed = false;
    if (c->await_fd >= 0) {
        fr_event_loop_del(sched->event_loop, c->await_fd);
        c->await_fd = -1;
        c->await_ready = false;
    }
    if (sched->offload) {
        offload_unlink_waiter_locked(sched->offload, c);
        if (c->offload_reserved) {
            c->offload_reserved = false;
            if (sched->offload->reserved > 0) sched->offload->reserved--;
            offload_wake_waiter_locked(sched, sched->offload);
        }
    }
    if (c->offload_job) {
        fr_offload_job_t *job = c->offload_job;
        c->offload_job = NULL;
        c->offload_ready = false;
        job->coro = NULL;
        if (job->state == OFFLOAD_DONE && done_jobs) {
            job->cleanup_next = *done_jobs;
            *done_jobs = job;
        }
    }
    if (ext_out) *ext_out = (ext_drop_record_t){0};
    if (c->ext_ticket) {
        if (ext_out && c->ext_drop) {
            *ext_out = (ext_drop_record_t){
                .fn = c->ext_drop,
                .arg = c->ext_drop_arg,
                .delivered = c->ext_ready ? 1 : 0,
                .value = c->ext_value
            };
        }
        c->ext_ticket = 0;
        c->ext_ready = false;
        c->ext_value = 0;
        c->ext_drop = NULL;
        c->ext_drop_arg = NULL;
    }
}

static void free_offload_jobs(fr_offload_job_t *list) {
    while (list) {
        fr_offload_job_t *next = list->cleanup_next;
        if (list->cleanup) list->cleanup(list->arg);
        free(list);
        list = next;
    }
}

static void *offload_worker(void *arg) {
    fr_scheduler_t *sched = (fr_scheduler_t *)arg;
    fr_offload_pool_t *pool = sched->offload;
    fr_arena_t *worker_arena = NULL;
    for (;;) {
        fr_mutex_lock(sched->lock);
        while (!pool->stopping && pool->count == 0)
            fr_cond_wait(pool->work_cond, sched->lock);
        if (pool->stopping) {
            fr_mutex_unlock(sched->lock);
            break;
        }
        fr_offload_job_t *job = pool->ring[pool->head];
        pool->ring[pool->head] = NULL;
        pool->head = (pool->head + 1) % FR_OFFLOAD_QUEUE_CAP;
        pool->count--;
        offload_wake_waiter_locked(sched, pool);
        if (!job->coro) {
            fr_mutex_unlock(sched->lock);
            if (job->cleanup) job->cleanup(job->arg);
            free(job);
            continue;
        }
        job->state = OFFLOAD_RUNNING;
        fr_mutex_unlock(sched->lock);

        fr_arena_bind_handler(&worker_arena);
        job->fn(job->arg);
        fr_arena_bind_handler(NULL);
        fr_arena_reset(worker_arena);

        fr_mutex_lock(sched->lock);
        if (!job->coro || pool->stopping) {
            if (job->coro) {
                job->coro->offload_job = NULL;
                job->coro = NULL;
            }
            fr_mutex_unlock(sched->lock);
            if (job->cleanup) job->cleanup(job->arg);
            free(job);
            continue;
        }
        job->state = OFFLOAD_DONE;
        fr_coro_t *coro = job->coro;
        coro->offload_ready = true;
        if (!coro->executing && coro->status == FR_CORO_WAITING_OFFLOAD) {
            coro->status = FR_CORO_RUNNING;
            enqueue_coro_locked(sched, coro);
        }
        fr_mutex_unlock(sched->lock);
    }
    fr_arena_destroy(worker_arena);
#ifdef FR_MINGW_HANDLER_TLS
    fr_arena_retire_handler();
#endif
    return NULL;
}

static fr_offload_pool_t *offload_pool_ensure_locked(fr_scheduler_t *sched) {
    if (sched->offload) return sched->offload;
    fr_offload_pool_t *pool = (fr_offload_pool_t *)calloc(1, sizeof(*pool));
    if (!pool) return NULL;
    pool->work_cond = fr_cond_create();
    if (!pool->work_cond) {
        free(pool);
        return NULL;
    }
    sched->offload = pool;
    for (int i = 0; i < FR_OFFLOAD_THREADS; i++) {
        if (fr_thread_start(&pool->threads[pool->thread_count], offload_worker, sched) == 0)
            pool->thread_count++;
    }
    if (pool->thread_count == 0) {
        sched->offload = NULL;
        fr_cond_destroy(pool->work_cond);
        free(pool);
        return NULL;
    }
    return pool;
}

static void offload_pool_destroy(fr_scheduler_t *sched) {
    fr_offload_pool_t *pool = sched->offload;
    if (!pool) return;
    fr_offload_job_t *discarded = NULL;
    fr_mutex_lock(sched->lock);
    pool->stopping = 1;
    while (pool->count > 0) {
        fr_offload_job_t *job = pool->ring[pool->head];
        pool->ring[pool->head] = NULL;
        pool->head = (pool->head + 1) % FR_OFFLOAD_QUEUE_CAP;
        pool->count--;
        if (job) {
            if (job->coro) {
                job->coro->offload_job = NULL;
                job->coro = NULL;
            }
            job->cleanup_next = discarded;
            discarded = job;
        }
    }
    while (pool->wait_head) {
        fr_coro_t *w = pool->wait_head;
        pool->wait_head = w->offload_wait_next;
        w->offload_wait_next = NULL;
        w->offload_waiting_space = false;
    }
    pool->wait_tail = NULL;
    pool->reserved = 0;
    fr_cond_broadcast(pool->work_cond);
    fr_mutex_unlock(sched->lock);
    for (int i = 0; i < pool->thread_count; i++) {
        if (pool->threads[i]) fr_thread_join(pool->threads[i]);
    }
    free_offload_jobs(discarded);
    fr_cond_destroy(pool->work_cond);
    free(pool);
    sched->offload = NULL;
}

int fr_coro_offload_poll(fr_coro_t *coro, void **arg_out, int *pending_out) {
    if (arg_out) *arg_out = NULL;
    if (pending_out) *pending_out = 0;
    if (!coro || !coro->proc || !coro->proc->sched) return 0;
    fr_scheduler_t *sched = coro->proc->sched;
    fr_mutex_lock(sched->lock);
    fr_offload_job_t *job = coro->offload_job;
    if (job && job->state == OFFLOAD_DONE) {
        coro->offload_job = NULL;
        coro->offload_ready = false;
        job->coro = NULL;
        fr_mutex_unlock(sched->lock);
        if (arg_out) *arg_out = job->arg;
        free(job);
        return 1;
    }
    if (job) {
        if (pending_out) *pending_out = 1;
    } else {
        coro->offload_ready = false;
    }
    fr_mutex_unlock(sched->lock);
    return 0;
}

int fr_coro_offload_reserve(fr_coro_t *coro) {
    if (!coro || !coro->proc || !coro->proc->sched) return -1;
    fr_scheduler_t *sched = coro->proc->sched;
    fr_mutex_lock(sched->lock);
    if (!sched->running || coro->proc->failed) {
        fr_mutex_unlock(sched->lock);
        return -1;
    }
    fr_offload_pool_t *pool = offload_pool_ensure_locked(sched);
    if (!pool || pool->stopping) {
        fr_mutex_unlock(sched->lock);
        return -1;
    }
    if (coro->offload_reserved) {
        fr_mutex_unlock(sched->lock);
        return 1;
    }
    if (pool->count + pool->reserved < FR_OFFLOAD_QUEUE_CAP) {
        pool->reserved++;
        coro->offload_reserved = true;
        fr_mutex_unlock(sched->lock);
        return 1;
    }
    if (!coro->offload_waiting_space) {
        coro->offload_wait_next = NULL;
        if (pool->wait_tail) pool->wait_tail->offload_wait_next = coro;
        else pool->wait_head = coro;
        pool->wait_tail = coro;
        coro->offload_waiting_space = true;
        coro->offload_ready = false;
    }
    fr_mutex_unlock(sched->lock);
    return 0;
}

void fr_coro_offload_cancel_reserve(fr_coro_t *coro) {
    if (!coro || !coro->proc || !coro->proc->sched) return;
    fr_scheduler_t *sched = coro->proc->sched;
    fr_mutex_lock(sched->lock);
    if (coro->offload_reserved && sched->offload) {
        coro->offload_reserved = false;
        if (sched->offload->reserved > 0) sched->offload->reserved--;
        offload_wake_waiter_locked(sched, sched->offload);
    }
    fr_mutex_unlock(sched->lock);
}

int fr_coro_offload_submit(fr_coro_t *coro, fr_offload_fn fn, void *arg,
                           fr_offload_cleanup_fn cleanup) {
    if (!coro || !coro->proc || !coro->proc->sched || !fn) {
        fr_coro_offload_cancel_reserve(coro);
        return -1;
    }
    fr_offload_job_t *job = (fr_offload_job_t *)calloc(1, sizeof(*job));
    if (!job) {
        fr_coro_offload_cancel_reserve(coro);
        return -1;
    }
    job->fn = fn;
    job->arg = arg;
    job->cleanup = cleanup;
    job->coro = coro;
    job->state = OFFLOAD_QUEUED;
    fr_scheduler_t *sched = coro->proc->sched;
    fr_mutex_lock(sched->lock);
    fr_offload_pool_t *pool = sched->offload;
    if (!pool || pool->stopping || !sched->running || coro->proc->failed ||
        !coro->offload_reserved || pool->count >= FR_OFFLOAD_QUEUE_CAP) {
        if (coro->offload_reserved && pool) {
            coro->offload_reserved = false;
            if (pool->reserved > 0) pool->reserved--;
            offload_wake_waiter_locked(sched, pool);
        }
        fr_mutex_unlock(sched->lock);
        free(job);
        return -1;
    }
    coro->offload_reserved = false;
    pool->reserved--;
    size_t tail = (pool->head + pool->count) % FR_OFFLOAD_QUEUE_CAP;
    pool->ring[tail] = job;
    pool->count++;
    coro->offload_job = job;
    coro->offload_ready = false;
    fr_cond_signal(pool->work_cond);
    fr_mutex_unlock(sched->lock);
    return 0;
}

uint64_t fr_coro_ext_begin(fr_coro_t *coro, fr_coro_ext_drop_fn drop_fn, void *drop_arg) {
    if (!coro || !coro->proc || !coro->proc->sched) return 0;
    fr_scheduler_t *sched = coro->proc->sched;
    fr_mutex_lock(sched->lock);
    if (!sched->running || coro->proc->failed) {
        fr_mutex_unlock(sched->lock);
        return 0;
    }
    uint64_t ticket = ++sched->next_ext_ticket;
    if (!ticket) ticket = ++sched->next_ext_ticket;
    coro->ext_ticket = ticket;
    coro->ext_ready = false;
    coro->ext_value = 0;
    coro->ext_drop = drop_fn;
    coro->ext_drop_arg = drop_arg;
    fr_mutex_unlock(sched->lock);
    return ticket;
}

int fr_coro_ext_complete(int64_t proc_handle, fr_coro_t *coro, uint64_t ticket, int64_t value) {
    if (!coro || !ticket) return 0;
    fr_process_t *proc = fr_process_pin(proc_handle);
    if (!proc) return 0;
    fr_scheduler_t *sched = fr_process_scheduler(proc);
    if (!sched) {
        fr_process_unpin(proc_handle);
        return 0;
    }
    int delivered = 0;
    fr_mutex_lock(sched->lock);
    /* A finished or restarted coroutine is freed while the process handle stays valid.
     * ponytail: linear in the live coroutines, index them by ticket if accepts get slow. */
    fr_coro_t *live = proc->coros;
    while (live && live != coro) live = live->next;
    coro = live;
    if (coro && sched->running && !proc->failed && coro->proc == proc &&
        coro->ext_ticket == ticket && !coro->ext_ready) {
        coro->ext_value = value;
        coro->ext_ready = true;
        delivered = 1;
        if (!coro->executing && coro->status == FR_CORO_WAITING_EXT) {
            coro->status = FR_CORO_RUNNING;
            enqueue_coro_locked(sched, coro);
        }
    }
    fr_mutex_unlock(sched->lock);
    fr_process_unpin(proc_handle);
    return delivered;
}

int fr_coro_ext_poll(fr_coro_t *coro, int64_t *out, int *waiting_out) {
    if (waiting_out) *waiting_out = 0;
    if (!coro || !coro->proc || !coro->proc->sched) return 0;
    fr_scheduler_t *sched = coro->proc->sched;
    fr_mutex_lock(sched->lock);
    if (coro->ext_ticket && coro->ext_ready) {
        int64_t value = coro->ext_value;
        fr_coro_ext_drop_fn drop_fn = coro->ext_drop;
        void *drop_arg = coro->ext_drop_arg;
        coro->ext_ticket = 0;
        coro->ext_ready = false;
        coro->ext_value = 0;
        coro->ext_drop = NULL;
        coro->ext_drop_arg = NULL;
        fr_mutex_unlock(sched->lock);
        if (drop_fn) drop_fn(drop_arg, 1, 1, value);
        if (out) *out = value;
        return 1;
    }
    if (coro->ext_ticket && waiting_out) *waiting_out = 1;
    fr_mutex_unlock(sched->lock);
    return 0;
}

/* A leader restarts as one unit: a supervisor with all its children, or one process. */
static size_t restart_group(fr_process_t **leader, fr_process_t ***members) {
    *members = (*leader)->is_supervisor ? (*leader)->children : leader;
    return (*leader)->is_supervisor ? (*leader)->child_count : 1;
}

static int group_active_locked(fr_process_t *leader) {
    fr_process_t **members;
    size_t count = restart_group(&leader, &members);
    for (size_t i = 0; i < count; i++)
        if (members[i]->restartable && members[i]->active) return 1;
    return 0;
}

/* Its waits are already detached, so only an active poll can still name a finished
 * coroutine; take_retired_locked frees it. */
static void retire_coro_locked(fr_scheduler_t *sched, fr_coro_t *c) {
    if (!c || !c->transient || c->counted_active || c->children) return;
    c->transient = false;
    fr_process_t *proc = c->proc;
    *(c->prev ? &c->prev->next : &proc->coros) = c->next;
    *(c->next ? &c->next->prev : &proc->coro_tail) = c->prev;
    c->next = sched->retired;
    sched->retired = c;
}

/* Call when c has finished. The parent waits for c alone, not for c's own children,
 * so a coroutine that keeps starting its successor does not retain every ancestor. */
static void release_coro_locked(fr_scheduler_t *sched, fr_coro_t *c) {
    fr_coro_t *parent = c->parent;
    c->parent = NULL;
    if (parent) parent->children--;
    retire_coro_locked(sched, c);
    retire_coro_locked(sched, parent);
}

/* Call after a process loses an active execution. */
static void schedule_restart_locked(fr_scheduler_t *sched, fr_process_t *proc) {
    if (!proc->restartable) return;
    fr_process_t *leader = proc->supervisor->restart_policy == FR_RESTART_ALL ? proc->supervisor : proc;
    if (!leader->restart_pending || leader->restart_queued || leader->restarting ||
        group_active_locked(leader)) return;
    leader->restart_queued = 1;
    leader->restart_next = NULL;
    if (sched->restart_tail) sched->restart_tail->restart_next = leader;
    else sched->restart_head = leader;
    sched->restart_tail = leader;
    fr_cond_signal(sched->idle_cond);
}

/* Records a restart unless the supervisor already spent its allowance. */
static int admit_restart_locked(fr_process_t *supervisor, int64_t now) {
    int64_t *slot = &supervisor->restart_times[supervisor->restart_count % FR_RESTART_LIMIT];
    if (supervisor->restart_count >= FR_RESTART_LIMIT && now - *slot < FR_RESTART_WINDOW_MS) return 0;
    *slot = now;
    supervisor->restart_count++;
    return 1;
}

/* From here on a send reports the process as dead. */
static void end_process_locked(fr_process_t *proc) {
    fr_mutex_lock(proc->lock);
    proc->ended = proc->failed = 1;
    fr_cond_broadcast(proc->msg_cond);
    fr_mutex_unlock(proc->lock);
}

/* Decides what one trap does. Returns the leader whose parked coroutines the
 * caller must stop, or NULL when the process keeps running or already stops:
 * a second trap in a stopping process belongs to the same failure. */
static fr_process_t *claim_failure(const execution_t *frame, const char *message) {
    fr_process_t *proc = frame->proc, *supervisor = proc->supervisor, *leader = proc;
    fr_scheduler_t *sched = fr_process_scheduler(proc);
    int exhausted = 0;
    if (!sched) {
        proc->failed = 1;
        fprintf(stderr, "forge: process '%s' failed: %s\n", proc->name, message);
        return NULL;
    }
    fr_mutex_lock(sched->lock);
    if (proc->failed) {
        fr_mutex_unlock(sched->lock);
        return NULL;
    }
    if (!proc->restartable) {
        end_process_locked(proc);
    } else if (!admit_restart_locked(supervisor, now_ms(sched))) {
        exhausted = 1;
        leader = supervisor;
        supervisor->failed = 1;
        sched->supervisor_failed = 1;
        for (size_t i = 0; i < supervisor->child_count; i++) end_process_locked(supervisor->children[i]);
    } else if (supervisor->restart_policy == FR_RESTART_CORO && frame->coro) {
        frame->coro->restart = true;
        leader = NULL;
    } else {
        if (supervisor->restart_policy == FR_RESTART_ALL) leader = supervisor;
        fr_process_t *group = leader, **members;
        size_t count = restart_group(&group, &members);
        for (size_t i = 0; i < count; i++)
            if (members[i]->restartable) members[i]->failed = 1;
        leader->restart_pending = 1;
        sched->restarts++;
    }
    fr_mutex_unlock(sched->lock);
    /* This execution still counts as active, so no restart can print first. */
    fprintf(stderr, "forge: process '%s' failed: %s\n", proc->name, message);
    if (exhausted)
        fprintf(stderr, "forge: supervisor '%s' failed: more than %d restarts in %d seconds\n",
                supervisor->name, FR_RESTART_LIMIT, FR_RESTART_WINDOW_MS / 1000);
    return leader;
}

static void reap_locked(fr_scheduler_t *sched, fr_process_t *p) {
    if (!p->dynamic || p->detached || p->active || p->live || p->handler_scheduled ||
        p->initializing || p->restart_pending || p->restarting || p->restart_queued) return;
    fr_process_t *sup = p->supervisor;
    if (sup && (sup->walkers || sup->restarting || sup->restart_pending)) return;
    if (p->on_message && !p->ended && !p->failed) return;
    p->detached = 1;
    end_process_locked(p);
    fr_handle_retire_deferred(p->handle);
    if (sup) {
        size_t i = 0;
        while (sup->children[i] != p) i++;
        sup->child_count--;
        memmove(sup->children + i, sup->children + i + 1,
                (sup->child_count - i) * sizeof(*sup->children));
    }
    fr_process_t **link = &sched->processes;
    while (*link != p) link = &(*link)->next;
    *link = p->next;
    if (sched->polls) {
        p->next = sched->retired_processes;
        sched->retired_processes = p;
    } else fr_handle_release(p->handle);
}

/* Appends may relocate children while callbacks run. Hold indices stable by
 * deferring removals, then collect backwards after the last traversal. */
static void finish_walk_locked(fr_scheduler_t *sched, fr_process_t *leader) {
    if (!leader->is_supervisor) {
        reap_locked(sched, leader);
        return;
    }
    if (--leader->walkers) return;
    for (size_t i = leader->child_count; i; i--) reap_locked(sched, leader->children[i - 1]);
}

static void stop_parked(fr_process_t *leader) {
    fr_scheduler_t *sched = fr_process_scheduler(leader);
    if (!sched) return;
    fr_mutex_lock(sched->lock);
    if (leader->is_supervisor) leader->walkers++;
    size_t count = leader->is_supervisor ? leader->child_count : 1;
    for (size_t i = 0; i < count; i++) {
        fr_process_t *proc = leader->is_supervisor ? leader->children[i] : leader;
        if (!proc->failed) continue;
        fr_offload_job_t *done_jobs = NULL;
        proc->active++; /* Keeps the list alive across the unlocked callbacks. */
        for (fr_coro_t *c = proc->coros, *next; c; c = next) {
            next = c->next; /* Releasing c can also retire its parent, which is earlier in the list. */
            if (c->executing || c->on_queue) continue;
            ext_drop_record_t ext = {0};
            coro_detach_waits_locked(sched, c, &done_jobs, &ext);
            c->status = FR_CORO_ERROR;
            refresh_coro_counts_locked(sched, c);
            release_coro_locked(sched, c);
            if (ext.fn) {
                fr_mutex_unlock(sched->lock);
                ext.fn(ext.arg, 0, ext.delivered, ext.value);
                fr_mutex_lock(sched->lock);
                /* Siblings can be released during the callback. A stopping process begins
                 * no new external wait, so starting over ends. */
                next = proc->coros;
            }
        }
        proc->active--;
        schedule_restart_locked(sched, proc);
        notify_completion_locked(sched);
        fr_mutex_unlock(sched->lock);
        free_offload_jobs(done_jobs);
        fr_mutex_lock(sched->lock);
    }
    finish_walk_locked(sched, leader);
    fr_mutex_unlock(sched->lock);
}

static void free_coros(fr_coro_t *c) {
    while (c) {
        fr_coro_t *next = c->next;
        if (c->state != &c->empty_state) free(c->state);
        free(c->initial);
        fr_arena_destroy(c->arena);
        free(c);
        c = next;
    }
}

/* Returns the coroutines that no poll can name; free them without the lock.
 * ponytail: waits for a moment without pollers, use epochs if polls ever overlap for long. */
static fr_coro_t *take_retired_locked(fr_scheduler_t *sched) {
    if (sched->polls) return NULL;
    fr_coro_t *list = sched->retired;
    sched->retired = NULL;
    return list;
}

static int poll_events(fr_scheduler_t *sched, int timeout_ms) {
    fr_mutex_lock(sched->lock);
    sched->polls++;
    fr_mutex_unlock(sched->lock);
    int ready = fr_event_loop_poll(sched->event_loop, timeout_ms);
    fr_mutex_lock(sched->lock);
    if (!--sched->polls) {
        while (sched->retired_processes) {
            fr_process_t *p = sched->retired_processes;
            sched->retired_processes = p->next;
            fr_handle_release(p->handle);
        }
    }
    fr_coro_t *retired = take_retired_locked(sched);
    fr_mutex_unlock(sched->lock);
    free_coros(retired);
    return ready;
}

/* The worker still owns the trapped coroutine. A fresh object keeps a late
 * event for the old one from marking a new await as ready. */
static fr_coro_t *prepare_coro_restart(fr_coro_t *coro) {
    fr_coro_t *fresh = calloc(1, sizeof(*fresh));
    if (!fresh) {
        fputs("forge: cannot restart coroutine\n", stderr);
        abort();
    }
    /* Restoring in place keeps pointers into the state's own allocation valid. */
    if (coro->initial) memcpy(coro->state, coro->initial, coro->state_size);
    return fresh;
}

static void replace_coro_locked(fr_scheduler_t *sched, fr_coro_t *coro, fr_coro_t *fresh) {
    fr_process_t *proc = coro->proc;
    fresh->fn = coro->fn;
    fresh->state = coro->state == &coro->empty_state ? &fresh->empty_state : coro->state;
    fresh->initial = coro->initial;
    fresh->state_size = coro->state_size;
    fresh->id = coro->id;
    fresh->proc = proc;
    fresh->await_fd = -1;
    fresh->transient = coro->transient;
    fresh->parent = coro->parent;
    /* A restart frees the arena at once, as it always has for the whole process. */
    for (fr_coro_t *c = coro->children ? proc->coros : NULL; c; c = c->next)
        if (c->parent == coro) c->parent = NULL;
    fresh->next = coro->next;
    fresh->prev = coro->prev;
    coro->state = &coro->empty_state;
    coro->initial = NULL;
    *(coro->prev ? &coro->prev->next : &proc->coros) = fresh;
    *(coro->next ? &coro->next->prev : &proc->coro_tail) = fresh;
    coro->next = sched->retired;
    sched->retired = coro;
    refresh_coro_counts_locked(sched, fresh);
    /* Under the lock, so the line neither trails the new run nor reports a restart
     * that a concurrent supervisor failure cancelled. */
    fprintf(stderr, "forge: supervisor '%s' restarted coroutine %d of process '%s'\n",
            proc->supervisor->name, fresh->id, proc->name);
    enqueue_coro_locked(sched, fresh);
}

static fr_coro_status_t run_execution(fr_process_t *proc, fr_coro_t *coro,
                                      const fr_msg_t *msg, fr_init_fn init) {
    execution_t *previous = execution;
    execution_t frame = {.checkpoint = fr_pin_checkpoint(), .supervised = proc->supervised,
                         .proc = proc, .coro = coro};
    execution = &frame;
    if (setjmp(frame.target)) {
        execution = previous;
        return FR_CORO_ERROR;
    }
    fr_coro_status_t status = FR_CORO_DONE;
    if (init) init(proc);
    else if (msg) proc->on_message(proc, msg);
    else {
        status = coro->fn(coro, coro->state);
        if (status != FR_CORO_DONE && status != FR_CORO_ERROR) check_suspend();
    }
    execution = previous;
    return status;
}

void fr_process_init(fr_process_t *proc, fr_init_fn init) {
    fr_scheduler_t *sched = fr_process_scheduler(proc);
    if (sched) {
        fr_mutex_lock(sched->lock);
        /* An earlier sibling's trap can stop this process first; its restart runs init. */
        int stopped = proc->failed;
        if (!stopped) proc->active++;
        fr_mutex_unlock(sched->lock);
        if (stopped) return;
    }
    fr_arena_bind_handler(&proc->init_arena);
    run_execution(proc, NULL, NULL, init);
    fr_arena_bind_handler(NULL);
    if (sched) {
        fr_mutex_lock(sched->lock);
        proc->active--;
        schedule_restart_locked(sched, proc);
        fr_mutex_unlock(sched->lock);
    }
}

void fr_process_set_restart(fr_process_t *proc, fr_init_fn init) {
    if (!proc || !proc->supervisor) return;
    proc->init = init;
    proc->restartable = 1;
}

static fr_coro_status_t worker_init(fr_coro_t *coro, void *state) {
    fr_process_init(coro->proc, *(fr_init_fn *)state);
    return coro->proc->failed ? FR_CORO_ERROR : FR_CORO_DONE;
}

int fr_process_schedule_init(fr_process_t *proc, fr_init_fn init) {
    fr_init_fn *state = malloc(sizeof(*state));
    if (!state) return -1;
    *state = init;
    if (fr_coro_spawn(proc, worker_init, state, sizeof(*state))) return 0;
    free(state);
    return -1;
}

/* Each process owns one ready-list link. Keep it scheduled across a callback
 * so a concurrent send cannot publish another invocation of the same actor. */
static void schedule_handler_locked(fr_scheduler_t *sched, fr_process_t *proc) {
    if (!proc->on_message || proc->handler_scheduled || proc->failed || proc->initializing) return;
    proc->handler_scheduled = 1;
    if (sched->handler_tail) sched->handler_tail->handler_next = proc;
    else sched->handler_head = proc;
    sched->handler_tail = proc;
    fr_cond_signal(sched->idle_cond);
}

static void dispatch_handler_locked(fr_scheduler_t *sched, fr_arena_t **worker_arena) {
    fr_process_t *proc = sched->handler_head;
    sched->handler_head = proc->handler_next;
    if (!sched->handler_head) sched->handler_tail = NULL;
    proc->handler_next = NULL;

    fr_msg_t msg;
    fr_mutex_lock(proc->lock);
    /* A stopping process keeps its queued messages for the restart. */
    if (!proc->failed && !proc->initializing && mailbox_pop(proc, &msg)) {
        sched->executing_handlers++;
        proc->active++;
        fr_mutex_unlock(proc->lock);
        fr_mutex_unlock(sched->lock);
        fr_arena_bind_handler(worker_arena);
        run_execution(proc, NULL, &msg, NULL);
        fr_arena_bind_handler(NULL);
        fr_arena_reset(*worker_arena);
        fr_msg_free_payload(&msg);
        fr_mutex_lock(sched->lock);
        fr_mutex_lock(proc->lock);
        sched->executing_handlers--;
        proc->active--;
        schedule_restart_locked(sched, proc);
    }
    proc->handler_scheduled = 0;
    if (proc->mailbox_count) schedule_handler_locked(sched, proc);
    fr_mutex_unlock(proc->lock);
    reap_locked(sched, proc);
    notify_completion_locked(sched);
}

/* Runs with every member stopped. Entered and left with the scheduler lock held. */
static void dispatch_restart_locked(fr_scheduler_t *sched) {
    fr_process_t *leader = sched->restart_head;
    sched->restart_head = leader->restart_next;
    if (!sched->restart_head) sched->restart_tail = NULL;
    leader->restart_queued = 0;
    /* A spawn can add work after queueing; its commit schedules the restart again. */
    if (group_active_locked(leader)) return;
    leader->restart_pending = 0;
    leader->restarting = 1;
    fr_process_t *supervisor = leader->is_supervisor ? leader : leader->supervisor;
    int allowed = !supervisor->failed && !leader->ended;
    if (leader->is_supervisor) leader->walkers++;
    fr_process_t *group = leader, **members;
    size_t count = restart_group(&group, &members);
    for (size_t i = 0; i < count; i++) {
        fr_process_t *proc = members[i];
        if (!proc->restartable) continue;
        if (proc->coros) {
            proc->coro_tail->next = sched->retired;
            sched->retired = proc->coros;
            proc->coros = proc->coro_tail = NULL;
        }
        proc->has_recv_waiters = 0;
        proc->initializing = 1;
        if (allowed && !proc->ended) proc->failed = 0;
    }
    fr_coro_t *retired = take_retired_locked(sched);
    fr_mutex_unlock(sched->lock);
    free_coros(retired);
    if (allowed && leader->is_supervisor)
        fprintf(stderr, "forge: supervisor '%s' restarted all processes\n", supervisor->name);
    else if (allowed)
        fprintf(stderr, "forge: supervisor '%s' restarted process '%s'\n", supervisor->name, leader->name);
    for (size_t i = 0; i < count; i++) {
        fr_mutex_lock(sched->lock);
        fr_process_t *proc = leader->is_supervisor ? leader->children[i] : leader;
        fr_mutex_unlock(sched->lock);
        if (!proc->restartable) continue;
        fr_arena_destroy(proc->init_arena);
        proc->init_arena = NULL;
        if (proc->init) fr_process_init(proc, proc->init);
        fr_mutex_lock(sched->lock);
        fr_mutex_lock(proc->lock);
        proc->initializing = 0;
        if (proc->mailbox_count) schedule_handler_locked(sched, proc);
        fr_mutex_unlock(proc->lock);
        fr_mutex_unlock(sched->lock);
    }
    fr_mutex_lock(sched->lock);
    leader->restarting = 0;
    sched->restarts--;
    for (size_t i = 0; i < count; i++)
        schedule_restart_locked(sched, leader->is_supervisor ? leader->children[i] : leader);
    finish_walk_locked(sched, leader);
    notify_completion_locked(sched);
}

static void *worker_main(void *arg) {
    fr_worker_arg_t *wa = (fr_worker_arg_t *)arg;
    fr_scheduler_t *sched = wa->sched;
    int wid = wa->wid;
    free(wa);

    /* Keep the creator's affinity. CPU ordinals are not CPU IDs in a sparse
     * mask; placement policy belongs to the caller and the OS scheduler. */
    tls_worker_id = wid;
    tls_worker_scheduler = sched;
    int last_was_handler = 0;
    fr_arena_t *handler_arena = NULL;

    for (;;) {
        fr_mutex_lock(sched->lock);
        check_dispatch_inventory_locked(sched);
        while (sched->running && sched->runnable == 0 && !sched->handler_head && !sched->restart_head)
            fr_cond_wait(sched->idle_cond, sched->lock);
        if (!sched->running) { fr_mutex_unlock(sched->lock); break; }

        if (sched->restart_head) {
            dispatch_restart_locked(sched);
            fr_mutex_unlock(sched->lock);
            continue;
        }

        if (sched->handler_head && (!last_was_handler || !sched->runnable)) {
            dispatch_handler_locked(sched, &handler_arena);
            last_was_handler = 1;
            fr_mutex_unlock(sched->lock);
            continue;
        }
        last_was_handler = 0;

        fr_coro_t *coro = NULL;
        /* Only this scheduler can access these queue objects, and all its
         * publication/claim paths hold sched->lock. A head peek is therefore
         * stable through the owner-serialized queue operation below. The private
         * queue mutex is redundant here; standalone queue APIs still lock. */
        if (sched->active_coros > 0) {
            if (sched->worker_queues[wid].head)
                coro = fr_run_queue_pop_owned(&sched->worker_queues[wid]);
            if (!coro) {
                for (int i = 0; i < sched->worker_count; i++) {
                    if (i == wid || !sched->worker_queues[i].head) continue;
                    coro = fr_run_queue_steal_owned(&sched->worker_queues[i]);
                    if (coro) break;
                }
            }
        }
        if (coro) {
            sched->runnable--;
            coro->on_queue = 0;
            coro->executing = 1;
            fr_mutex_unlock(sched->lock);
            fr_coro_status_t status = FR_CORO_RUNNING;
            int budget = FR_REDUCTION_BUDGET;
            tls_current_coro = coro;
            tls_reductions_remaining = &budget;
            while (budget-- > 0 && sched->running) {
                if (coro->proc->failed) { status = FR_CORO_ERROR; break; }
                status = run_execution(coro->proc, coro, NULL, NULL);
                if (status == FR_CORO_YIELDED) status = FR_CORO_RUNNING;
                if (status != FR_CORO_RUNNING) break;
            }
            tls_reductions_remaining = NULL;
            tls_current_coro = NULL;
            fr_process_t *proc = coro->proc;
            fr_coro_t *fresh = coro->restart ? prepare_coro_restart(coro) : NULL;
            fr_mutex_lock(sched->lock);
            coro->executing = 0;
            proc->active--;
            fr_offload_job_t *done_jobs = NULL;
            ext_drop_record_t ext_drop = {0};
            if (coro->proc->failed) status = FR_CORO_ERROR;
            if (status == FR_CORO_WAITING_IO && coro->await_ready)
                status = FR_CORO_RUNNING;
            if (status == FR_CORO_WAITING_OFFLOAD && coro->offload_ready)
                status = FR_CORO_RUNNING;
            if (status == FR_CORO_WAITING_EXT && coro->ext_ready)
                status = FR_CORO_RUNNING;
            if (status == FR_CORO_WAITING_SLEEP) {
                if (now_ms(sched) >= coro->deadline) status = FR_CORO_RUNNING;
                else arm_timer_locked(sched, coro);
            }
            if (status == FR_CORO_WAITING_RECV) {
                fr_mutex_lock(coro->proc->lock);
                if (mailbox_find(coro->proc, coro->recv_tag) < coro->proc->mailbox_count) {
                    status = FR_CORO_RUNNING;
                } else {
                    coro->proc->has_recv_waiters = 1;
                    if (coro->timed) arm_timer_locked(sched, coro);
                }
                fr_mutex_unlock(coro->proc->lock);
            }
            if (status == FR_CORO_ERROR || status == FR_CORO_DONE)
                coro_detach_waits_locked(sched, coro, &done_jobs, &ext_drop);
            coro->status = status;
            refresh_coro_counts_locked(sched, coro);
            enqueue_coro_locked(sched, coro);
            if (fresh && !proc->failed) {
                replace_coro_locked(sched, coro, fresh);
                fresh = NULL;
            } else if (status == FR_CORO_DONE || status == FR_CORO_ERROR) release_coro_locked(sched, coro);
            if (coro->fn == worker_init && proc->dynamic) {
                proc->initializing = 0;
                fr_mutex_lock(proc->lock);
                if (proc->mailbox_count) schedule_handler_locked(sched, proc);
                fr_mutex_unlock(proc->lock);
            }
            schedule_restart_locked(sched, proc);
            reap_locked(sched, proc);
            notify_completion_locked(sched);
            fr_coro_t *retired = take_retired_locked(sched);
            fr_mutex_unlock(sched->lock);
            free(fresh);
            free_coros(retired);
            if (ext_drop.fn) ext_drop.fn(ext_drop.arg, 0, ext_drop.delivered, ext_drop.value);
            free_offload_jobs(done_jobs);
            continue;
        }

        void *narg = NULL;
        fr_native_fn nfn = NULL;
        if (sched->native_queues[wid].head)
            nfn = fr_native_queue_pop_owned(&sched->native_queues[wid], &narg);
        if (!nfn) {
            for (int i = 0; i < sched->worker_count; i++) {
                if (i == wid || !sched->native_queues[i].head) continue;
                nfn = fr_native_queue_steal_owned(&sched->native_queues[i], &narg);
                if (nfn) break;
            }
        }
        if (nfn) {
            sched->runnable--;
            if (sched->native_executing >= 0) sched->native_executing++;
            fr_mutex_unlock(sched->lock);
            nfn(narg);
            fr_mutex_lock(sched->lock);
            /* A query can activate tracking while this callback runs. */
            if (sched->native_executing >= 0) {
                assert(sched->native_executing > 0);
                sched->native_executing--;
            }
            sched->native_pending--;
            notify_completion_locked(sched);
        }
        fr_mutex_unlock(sched->lock);
    }
    fr_arena_destroy(handler_arena);
#ifdef FR_MINGW_HANDLER_TLS
    fr_arena_retire_handler();
#endif
    tls_worker_id = -1;
    tls_worker_scheduler = NULL;
    return NULL;
}

fr_scheduler_t *fr_scheduler_create(int worker_count) {
    fr_scheduler_t *s = (fr_scheduler_t *)calloc(1, sizeof(fr_scheduler_t));
    if (!s) return NULL;
    atomic_init(&s->running, 0);
    atomic_init(&s->workers_started, 0);
    s->native_executing = -1;
    s->worker_count = default_worker_count(worker_count);
    s->event_loop = fr_event_loop_create();
    if (s->event_loop) fr_event_loop_set_cb(s->event_loop, event_resume_cb);
    s->lock = fr_mutex_create();
    s->idle_cond = fr_cond_create();
    s->state_cond = fr_cond_create();
    /* Both queue arrays are zero-initialized and guarded exclusively by s->lock. */
    s->worker_queues = (fr_run_queue_t *)calloc((size_t)s->worker_count, sizeof(fr_run_queue_t));
    s->native_queues = (fr_native_queue_t *)calloc((size_t)s->worker_count, sizeof(fr_native_queue_t));
    s->workers = (fr_thread_t **)calloc((size_t)s->worker_count, sizeof(fr_thread_t *));
    if (!s->event_loop || !s->lock || !s->idle_cond || !s->state_cond ||
        !s->worker_queues || !s->native_queues || !s->workers) {
        fr_scheduler_destroy(s);
        return NULL;
    }
    fr_arena_set_coro_provider(scheduler_coro_arena_provider);
    return s;
}

static void discard_native(fr_native_fn fn, void *arg);

void fr_scheduler_destroy(fr_scheduler_t *sched) {
    if (!sched) return;
    fr_scheduler_stop(sched);
    offload_pool_destroy(sched);
    sched->timers = NULL;
    for (fr_process_t *p = sched->processes; p; p = p->next) {
        for (fr_coro_t *c = p->coros; c; c = c->next) {
            fr_offload_job_t *done_jobs = NULL;
            ext_drop_record_t ext_drop = {0};
            fr_mutex_lock(sched->lock);
            coro_detach_waits_locked(sched, c, &done_jobs, &ext_drop);
            fr_mutex_unlock(sched->lock);
            if (ext_drop.fn) ext_drop.fn(ext_drop.arg, 0, ext_drop.delivered, ext_drop.value);
            free_offload_jobs(done_jobs);
        }
    }
    if (sched->worker_queues) {
        for (int i = 0; i < sched->worker_count; i++) {
            fr_run_queue_destroy(&sched->worker_queues[i]);
        }
    }
    if (sched->native_queues) {
        for (int i = 0; i < sched->worker_count; i++) {
            fr_native_queue_destroy_with_cleanup(&sched->native_queues[i], discard_native);
        }
    }
    while (sched->pool_jobs) {
        fr_pool_job_t *job = sched->pool_jobs;
        sched->pool_jobs = job->next;
        if (sched->pool_jobs) sched->pool_jobs->prev = NULL;
        job->prev = job->next = NULL;
        job->sched = NULL;
        if (job->state == POOL_JOB_QUEUED) job->state = POOL_JOB_DISCARDED;
        fr_handle_retire_deferred(job->handle);
    }
    while (sched->processes) {
        fr_process_t *p = sched->processes;
        sched->processes = p->next;
        int64_t handle = p->handle;
        fr_handle_release(handle);
        if (fr_handle_retire_wait(handle) == FR_HANDLE_SELF_PIN)
            fr_handle_retire_deferred(handle);
    }
    free_coros(sched->retired);
    fr_event_loop_destroy(sched->event_loop);
    fr_cond_destroy(sched->pool_job_cond);
    fr_mutex_destroy(sched->lock);
    fr_cond_destroy(sched->idle_cond);
    fr_cond_destroy(sched->state_cond);
    free(sched->worker_queues);
    free(sched->native_queues);
    free(sched->workers);
    free(sched);
}

static void scheduler_start_workers(fr_scheduler_t *sched) {
    if (!sched || sched->workers_started) return;
    for (int i = 0; i < sched->worker_count; i++) {
        fr_worker_arg_t *wa = (fr_worker_arg_t *)malloc(sizeof(fr_worker_arg_t));
        if (!wa) continue;
        wa->sched = sched;
        wa->wid = i;
        if (fr_thread_start(&sched->workers[i], worker_main, wa) != 0) free(wa);
        else sched->workers_started = 1;
    }
}

void fr_scheduler_start(fr_scheduler_t *sched) {
    if (!sched) return;
    fr_mutex_lock(sched->lock);
    while (sched->stopping) fr_cond_wait(sched->idle_cond, sched->lock);
    sched->running = 1;
    sched->stopped = 0;
    scan_enqueue_runnable(sched);
    scheduler_start_workers(sched);
    if (sched->workers_started) fr_scheduler_set_global(sched);
    else sched->running = 0; /* Retain pending work for a later successful start. */
    fr_mutex_unlock(sched->lock);
}

void fr_scheduler_stop(fr_scheduler_t *sched) {
    if (!sched) return;
    fr_mutex_lock(sched->lock);
    while (sched->stopping) fr_cond_wait(sched->idle_cond, sched->lock);
    sched->stopping = sched->stopped = 1;
    sched->running = 0;
    fr_cond_broadcast(sched->idle_cond);
    fr_cond_broadcast(sched->state_cond);
    fr_mutex_unlock(sched->lock);
    for (int i = 0; sched->workers && i < sched->worker_count; i++) {
        if (sched->workers[i]) fr_thread_join(sched->workers[i]);
        sched->workers[i] = NULL;
    }
    fr_mutex_lock(sched->lock);
    sched->workers_started = 0;
    /* Clear the old generation before a waiting start can publish this same
     * scheduler again. An unlocked CAS could erase the new generation. */
    fr_scheduler_t *expected = sched;
    atomic_compare_exchange_strong(&g_global_sched, &expected, NULL);
    sched->stopping = 0;
    fr_cond_broadcast(sched->idle_cond);
    fr_mutex_unlock(sched->lock);
}

static int sched_pool_submit(fr_scheduler_t *sched, fr_native_fn fn, void *arg) {
    if (!sched || !fn) return 0;
    fr_mutex_lock(sched->lock);
    int q = (int)(sched->next_queue++ % (unsigned)sched->worker_count);
    int ok = fr_native_queue_try_push_owned(&sched->native_queues[q], fn, arg);
    if (ok) {
        sched->native_pending++;
        sched->runnable++;
        fr_cond_signal(sched->idle_cond);
    }
    fr_mutex_unlock(sched->lock);
    return ok;
}

int fr_sched_pool_submit(fr_scheduler_t *sched, void (*fn)(void *), void *arg) {
    return sched_pool_submit(sched, fn, arg) ? 0 : -1;
}

size_t fr_sched_pool_queued(fr_scheduler_t *sched) {
    if (!sched) return 0;
    fr_mutex_lock(sched->lock);
    /* One queue is already a constant-cost snapshot; avoid per-callback
     * accounting in this existing small-pool fast path. */
    if (sched->worker_count == 1) {
        size_t count = sched->native_queues[0].count;
        fr_mutex_unlock(sched->lock);
        return count;
    }
    if (sched->native_executing < 0) {
        size_t queued = 0;
        for (int i = 0; i < sched->worker_count; i++)
            queued += sched->native_queues[i].count;
        assert(sched->native_pending >= 0 && queued <= (size_t)sched->native_pending);
        sched->native_executing = sched->native_pending - (int)queued;
    }
    assert(sched->native_pending >= sched->native_executing);
    size_t count = (size_t)(sched->native_pending - sched->native_executing);
    fr_mutex_unlock(sched->lock);
    return count;
}

typedef struct {
    fr_sched_native_fn1_t fn;
    int64_t arg;
} sched_native_arg1_t;

typedef struct {
    fr_sched_native_fn2_t fn;
    int64_t id;
    int64_t total;
    fr_mutex_t *lock;
    int *remaining;
    fr_cond_t *done;
} sched_indexed_ctx_t;

static int64_t run_isolated_1(fr_sched_native_fn1_t fn, int64_t arg) {
    fr_coro_t *saved_coro = tls_current_coro;
    int *saved_red = tls_reductions_remaining;
    execution_t *saved_exec = execution;
    fr_arena_t *job_arena = NULL;
    tls_current_coro = NULL;
    tls_reductions_remaining = NULL;
    execution = NULL;
    fr_arena_t **saved_handler = fr_arena_swap_handler(&job_arena);
    int64_t result = fn(arg);
    fr_arena_bind_handler(saved_handler);
    fr_arena_destroy(job_arena);
    execution = saved_exec;
    tls_reductions_remaining = saved_red;
    tls_current_coro = saved_coro;
    return result;
}

static int64_t run_isolated_2(fr_sched_native_fn2_t fn, int64_t id, int64_t total) {
    fr_coro_t *saved_coro = tls_current_coro;
    int *saved_red = tls_reductions_remaining;
    execution_t *saved_exec = execution;
    fr_arena_t *job_arena = NULL;
    tls_current_coro = NULL;
    tls_reductions_remaining = NULL;
    execution = NULL;
    fr_arena_t **saved_handler = fr_arena_swap_handler(&job_arena);
    int64_t result = fn(id, total);
    fr_arena_bind_handler(saved_handler);
    fr_arena_destroy(job_arena);
    execution = saved_exec;
    tls_reductions_remaining = saved_red;
    tls_current_coro = saved_coro;
    return result;
}

static void sched_native_trampoline1(void *p) {
    sched_native_arg1_t *ctx = (sched_native_arg1_t *)p;
    fr_sched_native_fn1_t fn = ctx->fn;
    int64_t arg = ctx->arg;
    free(ctx);
    (void)run_isolated_1(fn, arg);
}

static void finish_indexed(sched_indexed_ctx_t *ctx) {
    fr_mutex_lock(ctx->lock);
    (*ctx->remaining)--;
    if (*ctx->remaining == 0) fr_cond_broadcast(ctx->done);
    fr_mutex_unlock(ctx->lock);
    free(ctx);
}

static void sched_native_trampoline2(void *p) {
    sched_indexed_ctx_t *ctx = (sched_indexed_ctx_t *)p;
    (void)run_isolated_2(ctx->fn, ctx->id, ctx->total);
    finish_indexed(ctx);
}

static void pool_job_free(void *ptr) {
    free(ptr);
}

static void pool_job_unlink_locked(fr_scheduler_t *sched, fr_pool_job_t *job) {
    if (job->prev) job->prev->next = job->next;
    else if (sched->pool_jobs == job) sched->pool_jobs = job->next;
    if (job->next) job->next->prev = job->prev;
    job->prev = job->next = NULL;
}

static void sched_pool_job_trampoline(void *p) {
    fr_pool_job_t *job = (fr_pool_job_t *)p;
    int64_t handle = job->handle;
    fr_scheduler_t *sched = job->sched;
    fr_mutex_lock(sched->lock);
    job->queued_in_ring = 0;
    if (job->state != POOL_JOB_QUEUED) {
        fr_mutex_unlock(sched->lock);
        fr_handle_release(handle);
        return;
    }
    job->state = POOL_JOB_RUNNING;
    fr_mutex_unlock(sched->lock);

    int64_t res = run_isolated_1(job->fn, job->arg);

    fr_mutex_lock(sched->lock);
    job->result = res;
    job->state = POOL_JOB_DONE;
    if (sched->pool_job_cond) fr_cond_broadcast(sched->pool_job_cond);
    fr_mutex_unlock(sched->lock);
    fr_handle_release(handle);
}

/* Only the runtime's private wrappers own their arguments. Public submit's
 * opaque arguments remain borrowed and user callbacks are never run here. */
static void discard_native(fr_native_fn fn, void *arg) {
    if (fn == sched_native_trampoline1) free(arg);
    else if (fn == sched_native_trampoline2) finish_indexed(arg);
    else if (fn == sched_pool_job_trampoline) {
        fr_pool_job_t *job = (fr_pool_job_t *)arg;
        job->queued_in_ring = 0;
        if (job->state == POOL_JOB_QUEUED) job->state = POOL_JOB_DISCARDED;
        fr_handle_release(job->handle);
    }
}

int64_t fr_sched_pool_spawn(fr_sched_native_fn1_t fn, int64_t arg) {
    fr_scheduler_t *sched = g_global_sched;
    if (!sched || !sched->running || !fn) return -1;
    sched_native_arg1_t *ctx = (sched_native_arg1_t *)malloc(sizeof(sched_native_arg1_t));
    if (!ctx) return -1;
    ctx->fn = fn;
    ctx->arg = arg;
    if (!sched_pool_submit(sched, sched_native_trampoline1, ctx)) { free(ctx); return -1; }
    return 0;
}

int64_t fr_sched_pool_spawn_handle(fr_sched_native_fn1_t fn, int64_t arg) {
    fr_scheduler_t *sched = g_global_sched;
    if (!sched || !sched->running || !fn) return -1;
    fr_pool_job_t *job = (fr_pool_job_t *)calloc(1, sizeof(*job));
    if (!job) return -1;
    int64_t h = fr_handle_new(FR_HANDLE_POOL_JOB, job, pool_job_free);
    if (!h) { free(job); return -1; }
    job->handle = h;
    job->sched = sched;
    job->fn = fn;
    job->arg = arg;
    job->state = POOL_JOB_QUEUED;
    job->queued_in_ring = 1;
    if (!fr_handle_acquire(h, FR_HANDLE_POOL_JOB)) {
        fr_handle_retire_deferred(h);
        return -1;
    }
    fr_mutex_lock(sched->lock);
    if (!sched->running) {
        fr_mutex_unlock(sched->lock);
        fr_handle_release(h);
        fr_handle_retire_deferred(h);
        return -1;
    }
    if (!sched->pool_job_cond) {
        sched->pool_job_cond = fr_cond_create();
        if (!sched->pool_job_cond) {
            fr_mutex_unlock(sched->lock);
            fr_handle_release(h);
            fr_handle_retire_deferred(h);
            return -1;
        }
    }
    int q = (int)(sched->next_queue++ % (unsigned)sched->worker_count);
    if (!fr_native_queue_try_push_owned(&sched->native_queues[q], sched_pool_job_trampoline, job)) {
        fr_mutex_unlock(sched->lock);
        fr_handle_release(h);
        fr_handle_retire_deferred(h);
        return -1;
    }
    sched->native_pending++;
    sched->runnable++;
    job->next = sched->pool_jobs;
    if (sched->pool_jobs) sched->pool_jobs->prev = job;
    sched->pool_jobs = job;
    fr_cond_signal(sched->idle_cond);
    fr_mutex_unlock(sched->lock);
    return h;
}

int fr_sched_pool_join(int64_t handle, int64_t *result_out) {
    fr_pool_job_t *job = (fr_pool_job_t *)fr_handle_pin(handle, FR_HANDLE_POOL_JOB);
    if (!job) return 0;
    fr_scheduler_t *sched = job->sched;
    if (!sched) {
        fr_handle_unpin(handle);
        return 0;
    }
    fr_mutex_lock(sched->lock);
    if (job->joined) {
        fr_mutex_unlock(sched->lock);
        fr_handle_unpin(handle);
        return 0;
    }
    job->joined = 1;
    pool_job_unlink_locked(sched, job);
    if (job->state == POOL_JOB_QUEUED && tls_worker_scheduler == sched) {
        job->state = POOL_JOB_RUNNING;
        fr_mutex_unlock(sched->lock);
        int64_t res = run_isolated_1(job->fn, job->arg);
        fr_mutex_lock(sched->lock);
        job->result = res;
        job->state = POOL_JOB_DONE;
        fr_mutex_unlock(sched->lock);
        fr_handle_retire_deferred(handle);
        fr_handle_unpin(handle);
        if (result_out) *result_out = res;
        return 1;
    }
    while (job->state == POOL_JOB_QUEUED || job->state == POOL_JOB_RUNNING)
        fr_cond_wait(sched->pool_job_cond, sched->lock);
    int ok = job->state == POOL_JOB_DONE;
    int64_t res = job->result;
    fr_mutex_unlock(sched->lock);
    fr_handle_retire_deferred(handle);
    fr_handle_unpin(handle);
    if (ok && result_out) *result_out = res;
    return ok;
}

void fr_sched_pool_join_all(void) {
    fr_scheduler_t *sched = g_global_sched;
    if (!sched) return;
    for (;;) {
        fr_mutex_lock(sched->lock);
        int64_t h = sched->pool_jobs ? sched->pool_jobs->handle : 0;
        fr_mutex_unlock(sched->lock);
        if (!h) break;
        (void)fr_sched_pool_join(h, NULL);
    }
}

void fr_sched_pool_spawn_indexed(fr_sched_native_fn2_t fn, int64_t count) {
    fr_scheduler_t *sched = g_global_sched;
    if (!sched || !sched->running || !fn || count <= 0) return;
    if (count > sched->worker_count * 64) count = sched->worker_count * 64;

    /* This API waits for the batch to finish. A worker must not enqueue a
     * nested batch and block on its own pool: one worker (or all busy parents)
     * leaves no worker available to run the children. Keep nested same-pool
     * batches synchronous and inline; callers outside the pool retain the
     * parallel path below. No extra threads or ownership changes are needed. */
    if (tls_worker_scheduler == sched) {
        for (int64_t i = 0; i < count; i++) (void)run_isolated_2(fn, i, count);
        return;
    }

    fr_mutex_t *lock = fr_mutex_create();
    fr_cond_t *done = fr_cond_create();
    int remaining = 0;
    if (!lock || !done) {
        fr_mutex_destroy(lock);
        fr_cond_destroy(done);
        return;
    }

    for (int64_t i = 0; i < count; i++) {
        sched_indexed_ctx_t *ctx = (sched_indexed_ctx_t *)calloc(1, sizeof(sched_indexed_ctx_t));
        if (!ctx) break;
        ctx->fn = fn;
        ctx->id = i;
        ctx->total = count;
        ctx->lock = lock;
        ctx->remaining = &remaining;
        ctx->done = done;
        fr_mutex_lock(lock);
        remaining++;
        if (!sched_pool_submit(sched, sched_native_trampoline2, ctx)) {
            remaining--;
            free(ctx);
            fr_mutex_unlock(lock);
            break;
        }
        fr_mutex_unlock(lock);
    }

    fr_mutex_lock(lock);
    while (remaining > 0) fr_cond_wait(done, lock);
    fr_mutex_unlock(lock);
    fr_mutex_destroy(lock);
    fr_cond_destroy(done);
}

static void attach_locked(fr_scheduler_t *sched, fr_process_t *proc) {
    fr_mutex_lock(proc->lock);
    if (proc->sched) {
        fr_mutex_unlock(proc->lock);
        return;
    }
    /* Coroutines are queued only on attached processes, so this one
     * reference keeps the process alive while any of them is queued. */
    if (!fr_handle_acquire(proc->handle, FR_HANDLE_PROCESS)) {
        fr_mutex_unlock(proc->lock);
        return;
    }
    proc->sched = sched;
    if (proc->is_supervisor) sched->has_supervisor = 1;
    if (proc->mailbox_count) schedule_handler_locked(sched, proc);
    fr_mutex_unlock(proc->lock);
    proc->worker_id = (int)(sched->next_worker++ % (unsigned)sched->worker_count);
    proc->next = sched->processes;
    sched->processes = proc;
    for (fr_coro_t *c = proc->coros; c; c = c->next) {
        refresh_coro_counts_locked(sched, c);
        enqueue_coro_locked(sched, c);
    }
}

void fr_scheduler_add_process(fr_scheduler_t *sched, fr_process_t *proc) {
    if (!sched || !proc) return;
    fr_mutex_lock(sched->lock);
    attach_locked(sched, proc);
    fr_mutex_unlock(sched->lock);
}

fr_event_loop_t *fr_scheduler_event_loop(fr_scheduler_t *sched) {
    return sched ? sched->event_loop : NULL;
}

int fr_scheduler_worker_count(fr_scheduler_t *sched) {
    return sched ? sched->worker_count : 0;
}

void fr_scheduler_run(fr_scheduler_t *sched) {
    if (!sched) return;
    fr_scheduler_start(sched);
    fr_mutex_lock(sched->lock);
    while (sched->running) {
        if (scheduler_drained_locked(sched)) break;
        int delay = 10;
        if (sched->timers) {
            fr_coro_t *c = sched->timers;
            int64_t now = now_ms(sched);
            if (now >= c->deadline) {
                cancel_timer(sched, c);
                c->status = FR_CORO_RUNNING;
                enqueue_coro_locked(sched, c);
                continue;
            }
            if (c->deadline - delay < now) delay = (int)(c->deadline - now);
        }
        if (sched->waiting_io > 0 || sched->timers) {
            /* Never hold state across a blocking poll: callbacks and workers
             * need it to publish readiness/completion. Stop latency is bounded. */
            fr_mutex_unlock(sched->lock);
            poll_events(sched, delay);
            fr_mutex_lock(sched->lock);
        } else {
            /* Running jobs and mailbox waiters do not need an event-loop poll.
             * Await registration and worker completion wake this predicate. */
            fr_cond_wait(sched->state_cond, sched->lock);
        }
    }
    fr_mutex_unlock(sched->lock);
    fr_scheduler_stop(sched);
}

int fr_scheduler_failed(fr_scheduler_t *sched) {
    if (!sched) return 0;
    fr_mutex_lock(sched->lock);
    int failed = sched->supervisor_failed;
    fr_mutex_unlock(sched->lock);
    return failed;
}

static void process_free(void *ptr);

fr_process_t *fr_process_create(const char *name) {
    /* Reserve every slot up front. Only the occupied ring interval is initialized. */
    fr_process_t *p = malloc(sizeof(*p) + MAILBOX_CAP * sizeof(*p->messages));
    if (!p) return NULL;
    *p = (fr_process_t){0};
    p->name = fr_strdup(name ? name : "process");
    p->next_coro_id = 1;
    p->lock = fr_mutex_create();
    p->msg_cond = fr_cond_create();
    if (!p->name || !p->lock || !p->msg_cond) {
        process_free(p);
        return NULL;
    }
    p->handle = fr_handle_new(FR_HANDLE_PROCESS, p, process_free);
    if (!p->handle) {
        process_free(p);
        return NULL;
    }
    return p;
}

void fr_process_destroy(fr_process_t *proc) {
    if (!proc) return;
    if (!proc->handle) { process_free(proc); return; }
    /* A destroy from a thread pinning this process frees on its unpin. */
    if (fr_handle_retire_wait(proc->handle) == FR_HANDLE_SELF_PIN)
        fr_handle_retire_deferred(proc->handle);
}

int64_t fr_process_handle(fr_process_t *proc) {
    return proc ? proc->handle : 0;
}

fr_process_t *fr_process_pin(int64_t handle) {
    return fr_handle_pin(handle, FR_HANDLE_PROCESS);
}

void fr_process_unpin(int64_t handle) {
    fr_handle_unpin(handle);
}

static void process_free(void *ptr) {
    fr_process_t *proc = ptr;
    free_coros(proc->coros);
    for (size_t i = 0; i < proc->mailbox_count; i++) {
        free(proc->messages[(proc->mailbox_head + i) % MAILBOX_CAP].payload);
    }
    fr_mutex_destroy(proc->lock);
    fr_cond_destroy(proc->msg_cond);
    fr_arena_destroy(proc->init_arena);
    free(proc->args);
    free(proc->children);
    free(proc->name);
    free(proc);
}

fr_scheduler_t *fr_process_scheduler(fr_process_t *proc) {
    if (!proc) return NULL;
    fr_mutex_lock(proc->lock);
    fr_scheduler_t *sched = proc->sched;
    fr_mutex_unlock(proc->lock);
    return sched;
}

const char *fr_process_name(fr_process_t *proc) {
    return proc ? proc->name : "";
}

void fr_process_set_receive_handler(fr_process_t *proc, fr_coro_fn handler, size_t state_size) {
    proc->receive_handler = handler;
    proc->receive_state_size = state_size;
}

void fr_process_set_message_handler(fr_process_t *proc, fr_message_handler_fn handler) {
    if (!proc) return;
    fr_mutex_lock(proc->lock);
    if (!proc->sched) proc->on_message = handler;
    fr_mutex_unlock(proc->lock);
}

static fr_coro_t *spawn_coro(fr_process_t *proc, fr_coro_fn fn, void *init_state, size_t state_size,
                             bool transient) {
    if (!proc || !fn || (state_size && !init_state)) return NULL;
    fr_coro_t *c = (fr_coro_t *)calloc(1, sizeof(fr_coro_t));
    if (!c) return NULL;
    if (state_size && proc->restartable && proc->supervisor->restart_policy == FR_RESTART_CORO) {
        c->initial = malloc(state_size);
        if (!c->initial) { free(c); return NULL; }
        memcpy(c->initial, init_state, state_size);
        c->state_size = state_size;
    }
    c->fn = fn;
    if (state_size) {
        /* Generated spawn stubs already build an owned, initialized state
         * object. Keep it instead of allocating, copying, and freeing it. */
        c->state = init_state;
    } else {
        c->state = &c->empty_state;
        free(init_state);
    }
    c->status = FR_CORO_RUNNING;
    c->step = 0;
    c->proc = proc;
    c->transient = transient;
    c->await_fd = -1;
    /* Before attachment the process guards its coroutine list. Attachment
     * transfers that list to one scheduler for the rest of its lifetime. */
    fr_mutex_t *guard = proc->lock;
    fr_mutex_lock(guard);
    fr_scheduler_t *sched = proc->sched;
    if (sched) {
        fr_mutex_unlock(guard);
        guard = sched->lock;
        fr_mutex_lock(guard);
    }
    c->id = proc->next_coro_id;
    proc->next_coro_id = c->id == INT_MAX ? 1 : c->id + 1;
    c->prev = proc->coro_tail;
    *(c->prev ? &c->prev->next : &proc->coros) = c;
    proc->coro_tail = c;
    if (sched) {
        fr_coro_t *parent = tls_current_coro;
        if (parent && parent->proc == proc) {
            c->parent = parent;
            parent->children++;
        }
        refresh_coro_counts_locked(sched, c);
        enqueue_coro_locked(sched, c);
    }
    fr_mutex_unlock(guard);
    return c;
}

fr_coro_t *fr_coro_spawn(fr_process_t *proc, fr_coro_fn fn, void *init_state, size_t state_size) {
    return spawn_coro(proc, fn, init_state, state_size, false);
}

int fr_coro_start(fr_process_t *proc, fr_coro_fn fn, void *init_state, size_t state_size) {
    return spawn_coro(proc, fn, init_state, state_size, true) ? 0 : -1;
}

fr_coro_status_t fr_yield(fr_coro_t *coro) {
    (void)coro;
    check_suspend();
    return FR_CORO_YIELDED;
}

int fr_coro_inline_yield(fr_coro_t *coro, int next_step) {
    check_suspend();
    if (!coro || coro != tls_current_coro || !tls_worker_scheduler ||
        !tls_reductions_remaining || !tls_worker_scheduler->running ||
        *tls_reductions_remaining <= 0) {
        if (coro) coro->step = next_step;
        return 1;
    }
    --*tls_reductions_remaining;
    return 0;
}

int fr_coro_id(fr_coro_t *coro) {
    return coro ? coro->id : -1;
}

fr_process_t *fr_coro_process(fr_coro_t *coro) {
    return coro ? coro->proc : NULL;
}

int fr_coro_step(fr_coro_t *coro) {
    return coro ? coro->step : 0;
}

void fr_coro_set_step(fr_coro_t *coro, int step) {
    if (coro) coro->step = step;
}

int fr_send_status(fr_process_t *dst, int tag, int64_t value, void *payload, size_t payload_size) {
    /* A send consumes its heap payload even when delivery is impossible. */
    if (!dst) { free(payload); return FR_SEND_DEAD; }
    fr_mailbox_entry_t msg = { tag, value, payload, payload_size };
    fr_mutex_lock(dst->lock);
    int status = dst->ended ? FR_SEND_DEAD : mailbox_push(dst, msg) ? FR_SEND_DELIVERED : FR_SEND_FULL;
    fr_scheduler_t *sched = dst->sched;
    if (status == FR_SEND_DELIVERED) fr_cond_broadcast(dst->msg_cond);
    fr_mutex_unlock(dst->lock);
    if (status != FR_SEND_DELIVERED) { free(payload); return status; }
    if (sched) {
        fr_mutex_lock(sched->lock);
        schedule_handler_locked(sched, dst);
        if (dst->has_recv_waiters) {
            dst->has_recv_waiters = 0;
            for (fr_coro_t *c = dst->coros; c; c = c->next) {
                if (!c->executing && c->status == FR_CORO_WAITING_RECV) {
                    if (c->recv_tag && c->recv_tag != tag) {
                        dst->has_recv_waiters = 1;
                        continue;
                    }
                    cancel_timer(sched, c);
                    c->status = FR_CORO_RUNNING;
                    enqueue_coro_locked(sched, c);
                }
            }
        }
        fr_mutex_unlock(sched->lock);
    }
    return FR_SEND_DELIVERED;
}

int fr_send_status_handle(int64_t dst, int tag, int64_t value, void *payload, size_t payload_size) {
    /* The pin spans the scheduler section, which still touches dst. */
    fr_process_t *proc = fr_process_pin(dst);
    int status = fr_send_status(proc, tag, value, payload, payload_size);
    if (proc) fr_process_unpin(dst);
    return status;
}

int fr_send(fr_process_t *dst, int tag, int64_t value, void *payload, size_t payload_size) {
    return fr_send_status(dst, tag, value, payload, payload_size) == FR_SEND_DELIVERED;
}

int fr_send_handle(int64_t dst, int tag, int64_t value, void *payload, size_t payload_size) {
    return fr_send_status_handle(dst, tag, value, payload, payload_size) == FR_SEND_DELIVERED;
}

int fr_try_recv(fr_process_t *self, fr_msg_t *out) {
    if (!self || !out) return 0;
    fr_mutex_lock(self->lock);
    int ok = mailbox_pop(self, out);
    fr_mutex_unlock(self->lock);
    return ok;
}

int fr_recv(fr_process_t *self, fr_msg_t *out) {
    if (!self || !out) return 0;
    fr_mutex_lock(self->lock);
    while (!mailbox_pop(self, out)) {
        if (self->failed) { fr_mutex_unlock(self->lock); return 0; }
        fr_cond_wait(self->msg_cond, self->lock);
    }
    fr_mutex_unlock(self->lock);
    return 1;
}

void fr_msg_free_payload(fr_msg_t *msg) {
    if (msg && msg->owns_payload && msg->payload) {
        free(msg->payload);
        msg->payload = NULL;
        msg->owns_payload = 0;
    }
}

int64_t fr_await_fd(fr_coro_t *coro, int64_t fd, uint32_t events) {
    if (!coro) return 1;
    if (!coro->proc || !coro->proc->sched || fd < 0 || fd > INT_MAX) return -1;
    fr_scheduler_t *sched = coro->proc->sched;
    fr_mutex_lock(sched->lock);
    if (coro->await_ready && coro->await_fd == (int)fd) {
        coro->await_ready = 0;
        coro->await_fd = -1;
        fr_event_loop_del(sched->event_loop, (int)fd);
        fr_mutex_unlock(sched->lock);
        return 1;
    }
    coro->await_fd = (int)fd;
    coro->await_ready = 0;
    coro->status = FR_CORO_WAITING_IO;
    int ok = fr_event_loop_add(sched->event_loop, (int)fd, events | FR_EVENT_ONESHOT, coro);
    fr_cond_signal(sched->state_cond);
    if (ok < 0) { coro->await_fd = -1; coro->status = FR_CORO_ERROR; }
    refresh_coro_counts_locked(sched, coro);
    fr_mutex_unlock(sched->lock);
    return ok < 0 ? -1 : 0;
}

fr_process_t *fr_supervisor_create(const char *name, fr_restart_policy_t policy) {
    fr_process_t *p = fr_process_create(name);
    if (!p) return NULL;
    p->is_supervisor = 1;
    p->restart_policy = policy;
    return p;
}

static void add_child_locked(fr_process_t *supervisor, fr_process_t *child) {
    if (!supervisor || !child || child->supervisor || supervisor->child_count >= SIZE_MAX / sizeof(fr_process_t *)) return;
    size_t count = supervisor->child_count + 1;
    fr_process_t **children = (fr_process_t **)realloc(
        supervisor->children, count * sizeof(*children));
    if (!children) return;
    children[count - 1] = child;
    supervisor->children = children;
    supervisor->child_count = count;
    child->supervisor = supervisor;
    child->supervised = 1;
}

void fr_supervisor_add_child(fr_process_t *supervisor, fr_process_t *child) {
    fr_scheduler_t *sched = fr_process_scheduler(supervisor);
    if (!sched) sched = fr_process_scheduler(child);
    if (sched) fr_mutex_lock(sched->lock);
    add_child_locked(supervisor, child);
    if (sched) fr_mutex_unlock(sched->lock);
}

const void *fr_process_args(fr_process_t *proc) { return proc->args; }

int64_t fr_process_spawn(const char *name, fr_init_fn init, fr_message_handler_fn handler,
                         void *args, size_t args_size) {
    fr_process_t *parent = execution ? execution->proc : NULL;
    fr_scheduler_t *sched = fr_process_scheduler(parent);
    if (!sched || !name || !init || !!args != !!args_size) { free(args); return 0; }
    fr_process_t *p = fr_process_create(name);
    if (!p) { free(args); return 0; }
    p->args = args;
    p->args_size = args_size;
    p->dynamic = p->initializing = 1;
    p->on_message = handler;
    if (fr_process_schedule_init(p, init)) { fr_process_destroy(p); return 0; }
    fr_mutex_lock(sched->lock);
    fr_process_t *sup = parent->supervisor;
    if (sched->stopped || parent->failed || (sup && sup->failed)) goto fail;
    if (sup) {
        add_child_locked(sup, p);
        if (!p->supervisor) goto fail;
        fr_process_set_restart(p, init);
    }
    attach_locked(sched, p);
    if (!p->coros->on_queue) {
        sched->processes = p->next;
        fr_handle_release(p->handle);
        if (sup) sup->child_count--;
        goto fail;
    }
    int64_t handle = p->handle;
    fr_mutex_unlock(sched->lock);
    return handle;
fail:
    fr_mutex_unlock(sched->lock);
    fr_process_destroy(p);
    return 0;
}

void fr_process_stop_handle(int64_t handle) {
    fr_process_t *p = fr_process_pin(handle);
    if (!p) return;
    fr_scheduler_t *sched = fr_process_scheduler(p);
    if (sched && !p->is_supervisor) {
        fr_mutex_lock(sched->lock);
        end_process_locked(p);
        fr_handle_retire_deferred(handle);
        fr_mutex_unlock(sched->lock);
        stop_parked(p);
    }
    fr_process_unpin(handle);
    fr_stop_point();
}

int fr_event_poll(fr_scheduler_t *sched, int timeout_ms) {
    if (!sched || !sched->event_loop) return -1;
    return poll_events(sched, timeout_ms);
}

int64_t fr_event_add_read(fr_scheduler_t *sched, int64_t fd) {
    if (!sched || !sched->event_loop || fd < 0 || fd > INT_MAX) return -1;
    if (fr_event_loop_add(sched->event_loop, (int)fd, FR_EVENT_READ, NULL) < 0) return -1;
    return fd;
}
