#define _POSIX_C_SOURCE 200809L
#include "forge_runtime.h"
#include "forge/event.h"
#include "forge/thread.h"
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <unistd.h>

#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
#define KEEPS_FREED_MEMORY 1
#elif defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer)
#define KEEPS_FREED_MEMORY 1
#endif
#endif

#define CHECK(c) do { if (!(c)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #c); exit(1); } } while (0)
enum { CHILDREN = 3 };
typedef enum { IN_CORO, IN_INIT, IN_HANDLER } site_t;

static _Atomic int64_t clock_now;
static int64_t fake_clock(void) { return atomic_load(&clock_now); }

static fr_scheduler_t *sched;
static fr_process_t *supervisor, *child[CHILDREN];
static int workers;

static void begin(fr_restart_policy_t policy, int children, const fr_init_fn *init,
                  fr_message_handler_fn handler) {
    sched = fr_scheduler_create(workers);
    supervisor = fr_supervisor_create("sup", policy);
    CHECK(sched && supervisor);
    fr_scheduler_set_clock(sched, fake_clock);
    for (int i = 0; i < children; ++i) {
        child[i] = fr_process_create((const char *[]){"a", "b", "c"}[i]);
        CHECK(child[i]);
        fr_process_set_message_handler(child[i], handler);
        fr_scheduler_add_process(sched, child[i]);
        fr_supervisor_add_child(supervisor, child[i]);
        fr_process_set_restart(child[i], init[i]);
    }
    fr_scheduler_add_process(sched, supervisor);
}

static void finish(int children, const fr_init_fn *init) {
    for (int i = 0; i < children; ++i) fr_process_init(child[i], init[i]);
    fr_scheduler_run(sched);
}

/* Each policy restarts exactly its documented set, for a trap at each site. */
static site_t site;
static int fail_limit;
static atomic_int inits[CHILDREN], coro_runs, sibling_runs, traps, taken, handled[4], order_count;
static int order[64];

static void maybe_trap(site_t here) {
    if (here == site && atomic_load(&traps) < fail_limit) {
        atomic_fetch_add(&traps, 1);
        fr_trap("expected");
    }
}

typedef struct { int64_t value; int64_t *self; char text[8]; } args_t;

static fr_coro_status_t worker(fr_coro_t *c, void *state) {
    args_t *args = state;
    /* A restart sees the initial arguments, not what an earlier run stored. */
    CHECK(args->value == 41 && args->self == &args->value && !strcmp(args->text, "text"));
    CHECK(fr_arena_alloc(fr_coro_get_arena(c), 32, 8));
    args->value = 0;
    memset(args->text, 'x', sizeof(args->text));
    atomic_fetch_add(&coro_runs, 1);
    maybe_trap(IN_CORO);
    return FR_CORO_DONE;
}
static fr_coro_status_t sibling(fr_coro_t *c, void *state) {
    (void)c; (void)state;
    atomic_fetch_add(&sibling_runs, 1);
    return FR_CORO_DONE;
}
static void enter(int index) {
    atomic_fetch_add(&inits[index], 1);
    order[atomic_fetch_add(&order_count, 1) % 64] = index;
}
static void init_a(fr_process_t *p) { (void)p; enter(0); }
static void init_b(fr_process_t *p) {
    enter(1);
    CHECK(p == child[1] && fr_arena_tls());
    maybe_trap(IN_INIT);
    args_t *args = calloc(1, sizeof(*args));
    CHECK(args);
    *args = (args_t){41, &args->value, "text"};
    CHECK(fr_coro_spawn(p, worker, args, sizeof(*args)));
    CHECK(fr_coro_spawn(p, sibling, NULL, 0));
}
static void init_c(fr_process_t *p) { (void)p; enter(2); }
static void on_message(fr_process_t *p, const fr_msg_t *msg) {
    CHECK(p == child[1]);
    atomic_fetch_add(&taken, 1);
    fr_stop_point();
    atomic_fetch_add(&handled[msg->value], 1);
    if (msg->value == 1) maybe_trap(IN_HANDLER);
}
static const fr_init_fn trio[] = {init_a, init_b, init_c};

static void run_trio(fr_restart_policy_t policy, site_t where, int limit) {
    site = where;
    fail_limit = limit;
    traps = taken = coro_runs = sibling_runs = order_count = 0;
    for (int i = 0; i < CHILDREN; ++i) inits[i] = 0;
    for (int i = 0; i < 4; ++i) handled[i] = 0;
    begin(policy, CHILDREN, trio, on_message);
    for (int i = 1; i < 4; ++i) CHECK(fr_send(child[1], 1, i, malloc(4), 4));
}

static void test_policies(void) {
    for (int policy = FR_RESTART_CORO; policy <= FR_RESTART_ALL; ++policy) {
        for (int where = IN_CORO; where <= IN_HANDLER; ++where) {
            run_trio((fr_restart_policy_t)policy, (site_t)where, 1);
            int64_t handle = fr_process_handle(child[1]);
            finish(CHILDREN, trio);
            CHECK(!fr_scheduler_failed(sched) && traps == 1);
            int alone = policy == FR_RESTART_CORO && where == IN_CORO;
            int all = policy == FR_RESTART_ALL;
            CHECK(inits[1] == (alone ? 1 : 2));
            /* A trap in b's first init stops c before its own, so c only starts in the restart. */
            CHECK(inits[0] == 1 + all && inits[2] == 1 + (all && where != IN_INIT));
            if (all) {
                int last = order_count;
                CHECK(order[last - 3] == 0 && order[last - 2] == 1 && order[last - 1] == 2);
            }
            if (alone) CHECK(coro_runs == 2 && sibling_runs == 1);
            if (where == IN_CORO) CHECK(coro_runs == 2);
            /* Every queued message is taken once. A trap on another worker can still
             * interrupt the one being handled; a stopping process takes no more. */
            int interrupted = taken - handled[1] - handled[2] - handled[3];
            CHECK(taken == 3 && handled[1] <= 1 && handled[2] <= 1 && handled[3] <= 1);
            CHECK(interrupted <= (workers > 1 && where == IN_CORO && !alone));
            CHECK(fr_process_handle(child[1]) == handle && fr_process_pin(handle) == child[1]);
            fr_process_unpin(handle);
            for (int i = 0; i < CHILDREN; ++i) CHECK(!fr_process_failed(child[i]));
            fr_scheduler_destroy(sched);
        }
    }
}

/* The sixth trap inside the window stops the supervisor, not unsupervised work. */
static atomic_int outside;
static fr_coro_status_t outsider(fr_coro_t *c, void *state) {
    (void)state;
    int step = fr_coro_step(c);
    if (step == 5000) { atomic_fetch_add(&outside, 1); return FR_CORO_DONE; }
    fr_coro_set_step(c, step + 1);
    return fr_yield(c);
}
static void test_limit(void) {
    for (int policy = FR_RESTART_CORO; policy <= FR_RESTART_ALL; ++policy) {
        for (int where = IN_CORO; where <= IN_INIT; ++where) {
            outside = 0;
            run_trio((fr_restart_policy_t)policy, (site_t)where, 1000);
            fr_process_t *other = fr_process_create("other");
            CHECK(other && fr_coro_spawn(other, outsider, NULL, 0));
            fr_scheduler_add_process(sched, other);
            finish(CHILDREN, trio);
            CHECK(traps == 6 && outside == 1 && fr_scheduler_failed(sched));
            for (int i = 0; i < CHILDREN; ++i) CHECK(fr_process_failed(child[i]));
            CHECK(!fr_process_failed(other));
            fr_scheduler_destroy(sched);
        }
    }
}

/* A message to a stopping child waits for its restart. After the last restart the child is dead. */
static int64_t to_self;
static atomic_int runs, accepted, dead;
static void send_while_stopping(int64_t run) {
    int status = fr_send_status_handle(to_self, 1, run, malloc(8), 8);
    CHECK(status == (run <= 5 ? FR_SEND_DELIVERED : FR_SEND_DEAD));
    atomic_fetch_add(run <= 5 ? &accepted : &dead, 1);
}
static fr_coro_status_t doomed(fr_coro_t *c, void *state) {
    (void)state;
    int run = atomic_fetch_add(&runs, 1) + 1;
    fr_msg_t msg;
    CHECK(fr_try_recv(fr_coro_process(c), &msg) == (run > 1));
    if (run > 1) {
        CHECK(msg.value == run - 1);
        fr_msg_free_payload(&msg);
    }
    fr_cleanup_t entry;
    fr_cleanup_push(&entry, send_while_stopping, run); /* Runs once the trap has been claimed. */
    fr_trap("expected");
}
static fr_coro_status_t late_sender(fr_coro_t *c, void *state) {
    (void)state;
    if (!fr_scheduler_failed(sched)) return fr_yield(c);
    for (int i = 0; i < 300; ++i)
        for (int j = 0; j < 2; ++j)
            CHECK(fr_send_status_handle(fr_process_handle(child[j]), 1, i, malloc(8), 8) == FR_SEND_DEAD);
    atomic_fetch_add(&dead, 1);
    return FR_CORO_DONE;
}
static void init_doomed(fr_process_t *p) { CHECK(fr_coro_spawn(p, doomed, NULL, 0)); }
static void init_idle(fr_process_t *p) { (void)p; }
static void test_send_after_failure(void) {
    const fr_init_fn init[] = {init_doomed, init_idle};
    for (int policy = FR_RESTART_CORO; policy <= FR_RESTART_ALL; ++policy) {
        runs = accepted = dead = 0;
        begin((fr_restart_policy_t)policy, 2, init, NULL);
        to_self = fr_process_handle(child[0]);
        fr_process_t *other = fr_process_create("other");
        CHECK(other && fr_coro_spawn(other, late_sender, NULL, 0));
        fr_scheduler_add_process(sched, other);
        finish(2, init);
        CHECK(runs == 6 && accepted == 5 && dead == 2);
        CHECK(fr_send_status(other, 1, 0, NULL, 0) == FR_SEND_DELIVERED);
        fr_scheduler_destroy(sched);
    }
}

/* Restarts five apart by at least the window never exhaust the allowance. */
static int64_t clock_step;
static fr_coro_status_t aging(fr_coro_t *c, void *state) {
    CHECK(*(int64_t *)state == 7);
    char *scratch = fr_arena_alloc(fr_coro_get_arena(c), 16384, 8);
    CHECK(scratch);
    memset(scratch, 1, 16384);
    atomic_fetch_add(&clock_now, clock_step);
    maybe_trap(IN_CORO);
    return FR_CORO_DONE;
}
static void init_aging(fr_process_t *p) {
    int64_t *state = calloc(1, 8192);
    CHECK(state && memset(fr_arena_alloc(fr_arena_tls(), 8192, 8), 1, 8192));
    *state = 7;
    CHECK(fr_coro_spawn(p, aging, state, 8192));
}
static long resident_kib(void) {
    long pages = 0, resident = 0;
    FILE *f = fopen("/proc/self/statm", "r");
    if (!f) return 0;
    CHECK(fscanf(f, "%ld %ld", &pages, &resident) == 2);
    fclose(f);
    return resident * (sysconf(_SC_PAGESIZE) / 1024);
}
static void run_aging(fr_restart_policy_t policy, int restarts, int64_t step) {
    const fr_init_fn init[] = {init_aging};
    site = IN_CORO;
    fail_limit = restarts;
    clock_step = step;
    traps = 0;
    begin(policy, 1, init, NULL);
    finish(1, init);
}
static long rss_growth(fr_restart_policy_t policy) {
    run_aging(policy, 100, 2000);
    fr_scheduler_destroy(sched);
    long before = resident_kib();
    run_aging(policy, 1000, 2000);
    long after = resident_kib(); /* Before destruction, which would hide retained objects. */
    CHECK(traps == 1000 && !fr_scheduler_failed(sched));
    fr_scheduler_destroy(sched);
    return after - before;
}
static void test_window(void) {
    for (int policy = FR_RESTART_CORO; policy <= FR_RESTART_ALL; ++policy) {
        long growth = rss_growth((fr_restart_policy_t)policy);
        printf("workers=%d policy=%d 1000 restarts rss growth %ld KiB\n", workers, policy, growth);
        /* Every restart touches at least 24 KiB, so a leak costs over 23 MiB.
         * Sanitizers keep freed memory on purpose. */
#ifndef KEEPS_FREED_MEMORY
        CHECK(growth < 4096);
#endif
        run_aging((fr_restart_policy_t)policy, 1000, 1999);
        CHECK(traps == 6 && fr_scheduler_failed(sched));
        fr_scheduler_destroy(sched);
    }
}

/* A restarted process can wait for the descriptor its stopped coroutine waited for. */
static int pipe_fd[2], ready_early;
static atomic_int attempt, waiting, woken;
int __real_epoll_wait(int, struct epoll_event *, int, int);
int __wrap_epoll_wait(int fd, struct epoll_event *events, int limit, int timeout) {
    int n = __real_epoll_wait(fd, events, limit, timeout);
    /* Hold a batch that names the first reader until the restart has replaced it. */
    while (n > 0 && ready_early && attempt == 1) fr_thread_yield();
    return n;
}
static fr_coro_status_t reader(fr_coro_t *c, void *state) {
    (void)state;
    int64_t ready = fr_await_fd(c, pipe_fd[0], FR_EVENT_READ);
    CHECK(ready >= 0);
    atomic_store(&waiting, 1);
    if (!ready) return FR_CORO_WAITING_IO;
    if (attempt == 2) atomic_fetch_add(&woken, 1);
    return FR_CORO_DONE;
}
static fr_coro_status_t breaker(fr_coro_t *c, void *state) {
    (void)state;
    if (!atomic_load(&waiting)) return fr_yield(c);
    if (attempt == 1) {
        if (ready_early) CHECK(write(pipe_fd[1], "x", 1) == 1);
        fr_trap("expected");
    }
    if (!ready_early) CHECK(write(pipe_fd[1], "x", 1) == 1);
    return FR_CORO_DONE;
}
static void init_reader(fr_process_t *p) {
    atomic_fetch_add(&attempt, 1);
    atomic_store(&waiting, 0);
    CHECK(fr_coro_spawn(p, reader, NULL, 0) && fr_coro_spawn(p, breaker, NULL, 0));
}
static void test_descriptor(void) {
    const fr_init_fn init[] = {init_reader};
    for (int round = 0; round < 200; ++round) {
        ready_early = round & 1;
        attempt = woken = 0;
        CHECK(pipe(pipe_fd) == 0);
        begin(FR_RESTART_PROCESS, 1, init, NULL);
        finish(1, init);
        CHECK(attempt == 2 && woken == 1);
        fr_scheduler_destroy(sched);
        close(pipe_fd[0]);
        close(pipe_fd[1]);
    }
    ready_early = 0;
}

/* Stopping reaches siblings in every kind of wait and in a loop that never suspends. */
typedef enum { SPIN, RECEIVE, SLEEP, EXTERNAL, OFFLOAD, WAITS } wait_t;
static wait_t wait_kind;
static atomic_int spins_stopped, drops, jobs_freed, job_gate;
static fr_coro_t *old_coro;
static uint64_t old_ticket;
static void count_stop(int64_t token) { (void)token; atomic_fetch_add(&spins_stopped, 1); }
static void count_drop(void *arg, int taken, int delivered, int64_t value) {
    (void)arg; (void)value;
    CHECK(!taken && !delivered);
    atomic_fetch_add(&drops, 1);
}
static void gated_job(void *arg) { (void)arg; while (!atomic_load(&job_gate)) fr_thread_yield(); }
static void free_job(void *arg) { free(arg); atomic_fetch_add(&jobs_freed, 1); }
static fr_coro_status_t waiter(fr_coro_t *c, void *state) {
    (void)state;
    if (attempt == 2) return FR_CORO_DONE;
    atomic_store(&waiting, 1);
    switch (wait_kind) {
    case SPIN: {
        fr_cleanup_t entry;
        fr_cleanup_push(&entry, count_stop, 1);
        for (;;) fr_stop_point();
    }
    case RECEIVE: return FR_CORO_WAITING_RECV;
    case SLEEP: CHECK(!fr_coro_sleep_ms(c, 1000000)); return FR_CORO_WAITING_SLEEP;
    case EXTERNAL:
        old_coro = c;
        old_ticket = fr_coro_ext_begin(c, count_drop, NULL);
        return FR_CORO_WAITING_EXT;
    default:
        if (fr_coro_offload_reserve(c) != 1) return FR_CORO_ERROR; /* Already stopping. */
        void *arg = malloc(16);
        CHECK(arg);
        if (fr_coro_offload_submit(c, gated_job, arg, free_job)) { free_job(arg); return FR_CORO_ERROR; }
        return FR_CORO_WAITING_OFFLOAD;
    }
}
static fr_coro_status_t stopper(fr_coro_t *c, void *state) {
    (void)state;
    if (attempt == 1) {
        if (!atomic_load(&waiting)) return fr_yield(c);
        fr_trap("expected");
    }
    if (wait_kind == EXTERNAL && old_ticket)
        CHECK(!fr_coro_ext_complete(fr_process_handle(fr_coro_process(c)), old_coro, old_ticket, 1));
    atomic_store(&job_gate, 1);
    return FR_CORO_DONE;
}
static void init_waiter(fr_process_t *p) {
    atomic_fetch_add(&attempt, 1);
    CHECK(fr_coro_spawn(p, waiter, NULL, 0) && fr_coro_spawn(p, stopper, NULL, 0));
}
static void test_waits(void) {
    const fr_init_fn init[] = {init_waiter};
    for (int kind = SPIN; kind < WAITS; ++kind) {
        /* One worker never gets past a sibling that spins, so nothing can trap. */
        if (kind == SPIN && workers == 1) continue;
        for (int round = 0; round < 50; ++round) {
            wait_kind = (wait_t)kind;
            attempt = waiting = spins_stopped = drops = jobs_freed = job_gate = 0;
            old_ticket = 0;
            begin(FR_RESTART_PROCESS, 1, init, NULL);
            finish(1, init);
            CHECK(attempt == 2 && !fr_scheduler_failed(sched));
            fr_scheduler_destroy(sched);
            CHECK(spins_stopped == (kind == SPIN));
            CHECK(drops == (kind == EXTERNAL && old_ticket != 0));
            CHECK(kind != OFFLOAD || jobs_freed <= 1);
        }
    }
}

/* Siblings that trap together cost one restart. */
static atomic_int arrived;
static fr_coro_status_t together(fr_coro_t *c, void *state) {
    (void)c; (void)state;
    if (attempt == 2) return FR_CORO_DONE;
    atomic_fetch_add(&arrived, 1);
    while (atomic_load(&arrived) < workers) fr_thread_yield();
    fr_trap("expected");
}
static void init_together(fr_process_t *p) {
    atomic_fetch_add(&attempt, 1);
    for (int i = 0; i < workers; ++i) CHECK(fr_coro_spawn(p, together, NULL, 0));
}
static void test_simultaneous(void) {
    const fr_init_fn init[] = {init_together};
    for (int round = 0; round < 100; ++round) {
        attempt = arrived = 0;
        begin(FR_RESTART_PROCESS, 1, init, NULL);
        finish(1, init);
        CHECK(attempt == 2 && !fr_scheduler_failed(sched));
        fr_scheduler_destroy(sched);
    }
}

/* A trap that meets a sender holding the mailbox lock waits for it, without deadlock. */
static _Thread_local int is_sender, is_trapper;
static atomic_int sender_holds, trap_waits, received;
void __real_fr_mutex_lock(fr_mutex_t *);
void __wrap_fr_mutex_lock(fr_mutex_t *m) {
    if (is_trapper) atomic_store(&trap_waits, 1);
    __real_fr_mutex_lock(m);
}
void __real_fr_mutex_unlock(fr_mutex_t *);
void __wrap_fr_mutex_unlock(fr_mutex_t *m) {
    if (is_sender) {
        is_sender = 0; /* The first unlock of a send releases the mailbox. */
        atomic_store(&sender_holds, 1);
        while (!atomic_load(&trap_waits)) fr_thread_yield();
    }
    __real_fr_mutex_unlock(m);
}
static fr_coro_status_t locked_out(fr_coro_t *c, void *state) {
    (void)state;
    if (attempt == 1) {
        while (!atomic_load(&sender_holds)) fr_thread_yield();
        is_trapper = 1;
        fr_trap("expected");
    }
    is_trapper = 0;
    fr_msg_t msg;
    if (!fr_try_recv(fr_coro_process(c), &msg)) return FR_CORO_WAITING_RECV;
    CHECK(msg.value == 9);
    fr_msg_free_payload(&msg);
    atomic_fetch_add(&received, 1);
    return FR_CORO_DONE;
}
static void init_locked(fr_process_t *p) {
    is_trapper = 0;
    atomic_fetch_add(&attempt, 1);
    CHECK(fr_coro_spawn(p, locked_out, NULL, 0));
}
static void *send_one(void *arg) {
    is_sender = 1;
    CHECK(fr_send_handle(*(int64_t *)arg, 1, 9, malloc(8), 8));
    return NULL;
}
static void test_mailbox_lock(void) {
    const fr_init_fn init[] = {init_locked};
    for (int round = 0; round < 50; ++round) {
        attempt = sender_holds = trap_waits = received = 0;
        begin(FR_RESTART_PROCESS, 1, init, NULL);
        int64_t handle = fr_process_handle(child[0]);
        fr_thread_t *sender;
        fr_process_init(child[0], init[0]);
        CHECK(fr_thread_start(&sender, send_one, &handle) == 0);
        fr_scheduler_run(sched);
        CHECK(fr_thread_join(sender) == 0 && attempt == 2 && received == 1);
        fr_scheduler_destroy(sched);
    }
}

int main(void) {
    for (workers = 1; workers <= 4; workers *= 2) {
        test_policies();
        test_limit();
        test_send_after_failure();
        test_window();
        test_descriptor();
        test_waits();
        test_simultaneous();
        test_mailbox_lock();
    }
    puts("supervisor tests passed");
    return 0;
}
