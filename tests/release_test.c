/* A process that keeps running gives back every coroutine it has finished. */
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

#define CHECK(c) do { if (!(c)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #c); exit(1); } } while (0)

/* A frame counts as released when the runtime frees it. */
typedef struct { int kind, round; char text[32]; } frame_t;
enum { FRAMES = 4096 };
static _Atomic(void *) frames[FRAMES];
static atomic_int made, freed, arenas_freed;

void __real_free(void *);
void __wrap_free(void *p) {
    for (int i = 0; p && i < made; ++i) {
        void *expected = p;
        if (atomic_compare_exchange_strong(&frames[i], &expected, NULL)) {
            atomic_fetch_add(&freed, 1);
            break;
        }
    }
    __real_free(p);
}
void __real_fr_arena_destroy(fr_arena_t *);
void __wrap_fr_arena_destroy(fr_arena_t *a) {
    if (a) atomic_fetch_add(&arenas_freed, 1);
    __real_fr_arena_destroy(a);
}

static frame_t *frame(int kind, int round) {
    frame_t *f = malloc(sizeof(*f));
    int slot = atomic_load(&made);
    CHECK(f && slot < FRAMES);
    *f = (frame_t){kind, round, "frame text"};
    atomic_store(&frames[slot], f);
    atomic_store(&made, slot + 1);
    return f;
}
static fr_scheduler_t *sched;
static fr_process_t *proc;
static int workers;
static void begin(void) {
    made = freed = arenas_freed = 0;
    sched = fr_scheduler_create(workers);
    proc = fr_process_create("long-lived");
    CHECK(sched && proc);
    fr_scheduler_add_process(sched, proc);
}

/* One coroutine for each way to wait and to end. */
enum { PLAIN, FAILS, YIELDS, SLEEPS, RECEIVES, READS, OFFLOADS, EXTERNAL, KINDS };
static int pipe_fd[2];
static atomic_int drops, jobs, completed;
static _Atomic(fr_coro_t *) ext_coro;
static _Atomic uint64_t ext_ticket;
static void count_drop(void *arg, int taken, int ready, int64_t value) {
    (void)arg;
    CHECK(taken && ready && value == 5);
    atomic_fetch_add(&drops, 1);
}
static void job(void *arg) { *(int *)arg = 7; atomic_fetch_add(&jobs, 1); }

static fr_coro_status_t task(fr_coro_t *c, void *state) {
    frame_t *f = state;
    CHECK(!strcmp(f->text, "frame text"));
    if (!fr_coro_step(c)) CHECK(fr_arena_strdup(fr_coro_get_arena(c), "scratch"));
    fr_msg_t msg;
    switch (f->kind) {
    case FAILS: return FR_CORO_ERROR;
    case YIELDS:
        if (fr_coro_step(c) == 3) break;
        fr_coro_set_step(c, fr_coro_step(c) + 1);
        return fr_yield(c);
    case SLEEPS:
        fr_coro_set_step(c, 1);
        if (!fr_coro_sleep_ms(c, 1)) return FR_CORO_WAITING_SLEEP;
        break;
    case RECEIVES:
        fr_coro_set_step(c, 1);
        if (!fr_coro_recv_tag(c, 9, -1, &msg)) return FR_CORO_WAITING_RECV;
        CHECK(!strcmp(msg.payload, "sent"));
        fr_msg_free_payload(&msg);
        break;
    case READS: {
        fr_coro_set_step(c, 1);
        int64_t ready = fr_await_fd(c, pipe_fd[0], FR_EVENT_READ);
        CHECK(ready >= 0);
        if (!ready) return FR_CORO_WAITING_IO;
        char byte;
        CHECK(read(pipe_fd[0], &byte, 1) == 1);
        break;
    }
    case OFFLOADS: {
        void *arg = NULL;
        int pending = 0;
        fr_coro_set_step(c, 1);
        if (!fr_coro_offload_poll(c, &arg, &pending)) {
            if (!pending) {
                CHECK(fr_coro_offload_reserve(c) == 1);
                CHECK(!fr_coro_offload_submit(c, job, calloc(1, sizeof(int)), free));
            }
            return FR_CORO_WAITING_OFFLOAD;
        }
        CHECK(*(int *)arg == 7);
        free(arg);
        break;
    }
    case EXTERNAL: {
        int64_t value = 0;
        int pending = 0;
        fr_coro_set_step(c, 1);
        if (!fr_coro_ext_poll(c, &value, &pending)) {
            if (!pending) {
                atomic_store(&ext_ticket, fr_coro_ext_begin(c, count_drop, NULL));
                atomic_store(&ext_coro, c);
            }
            return FR_CORO_WAITING_EXT;
        }
        CHECK(value == 5);
        break;
    }
    default: break;
    }
    atomic_fetch_add(&completed, 1);
    return FR_CORO_DONE;
}

/* Stays alive and starts the next coroutine once the last one has been freed. */
static fr_coro_status_t driver(fr_coro_t *c, void *state) {
    static int kind, rounds, signalled;
    (void)state;
    if (!fr_coro_step(c)) { kind = rounds = signalled = 0; }
    if (fr_coro_step(c)) {
        if (!signalled && kind == RECEIVES) {
            char *text = malloc(5);
            CHECK(text && fr_send(proc, 9, 0, memcpy(text, "sent", 5), 5));
            signalled = 1;
        } else if (!signalled && kind == READS) {
            CHECK(write(pipe_fd[1], "x", 1) == 1);
            signalled = 1;
        } else if (!signalled && kind == EXTERNAL && atomic_load(&ext_coro)) {
            CHECK(fr_coro_ext_complete(fr_process_handle(proc), ext_coro, ext_ticket, 5));
            signalled = 1;
        }
        int expected = rounds * KINDS + kind + 1;
        if (atomic_load(&freed) != expected || atomic_load(&arenas_freed) < expected) {
            fr_thread_yield();
            return fr_yield(c);
        }
        /* A late second completion names a freed coroutine. */
        if (kind == EXTERNAL) CHECK(!fr_coro_ext_complete(fr_process_handle(proc), ext_coro, ext_ticket, 6));
        if (++kind == KINDS) {
            kind = 0;
            if (++rounds == 20) return FR_CORO_DONE;
        }
    }
    signalled = 0;
    atomic_store(&ext_coro, NULL);
    fr_coro_set_step(c, 1);
    CHECK(!fr_coro_start(proc, task, frame(kind, rounds), sizeof(frame_t)));
    return fr_yield(c);
}
static void test_release_after_every_wait(void) {
    CHECK(!pipe(pipe_fd));
    drops = jobs = completed = 0;
    begin();
    CHECK(fr_coro_spawn(proc, driver, NULL, 0));
    fr_scheduler_run(sched);
    CHECK(freed == 20 * KINDS && drops == 20 && jobs == 20 && completed == 20 * (KINDS - 1));
    fr_scheduler_destroy(sched);
    CHECK(freed == 20 * KINDS);
    close(pipe_fd[0]);
    close(pipe_fd[1]);
}

/* A poll that has fetched an event still names the coroutine: keep it until the poll ends. */
static atomic_int hold, held, let_go;
int __real_epoll_wait(int, struct epoll_event *, int, int);
int __wrap_epoll_wait(int fd, struct epoll_event *events, int limit, int timeout) {
    int n = __real_epoll_wait(fd, events, limit, timeout);
    if (atomic_load(&hold)) {
        atomic_store(&held, 1);
        while (!atomic_load(&let_go)) fr_thread_yield();
    }
    return n;
}
static fr_coro_status_t pipe_reader(fr_coro_t *c, void *state) {
    (void)state;
    int64_t ready = fr_await_fd(c, pipe_fd[0], FR_EVENT_READ);
    CHECK(ready >= 0);
    return ready ? FR_CORO_DONE : FR_CORO_WAITING_IO;
}
static fr_coro_status_t holder(fr_coro_t *c, void *state) {
    (void)state;
    switch (fr_coro_step(c)) {
    case 0:
        if (!atomic_load(&held)) break;
        CHECK(!fr_coro_start(proc, task, frame(PLAIN, 0), sizeof(frame_t)));
        fr_coro_set_step(c, 1);
        break;
    case 1:
        if (completed != 1) break;
        CHECK(!freed);
        /* A second completion passes through the same release point. */
        CHECK(!fr_coro_start(proc, task, frame(PLAIN, 1), sizeof(frame_t)));
        fr_coro_set_step(c, 2);
        break;
    case 2:
        if (completed != 2) break;
        CHECK(!freed);
        atomic_store(&hold, 0);
        atomic_store(&let_go, 1);
        CHECK(write(pipe_fd[1], "x", 1) == 1);
        fr_coro_set_step(c, 3);
        break;
    default:
        if (freed == 2) return FR_CORO_DONE;
    }
    fr_thread_yield();
    return fr_yield(c);
}
static void test_release_waits_for_poll(void) {
    completed = held = let_go = 0;
    CHECK(!pipe(pipe_fd));
    begin();
    hold = 1;
    CHECK(fr_coro_spawn(proc, pipe_reader, NULL, 0) && fr_coro_spawn(proc, holder, NULL, 0));
    fr_scheduler_run(sched);
    fr_scheduler_destroy(sched);
    close(pipe_fd[0]);
    close(pipe_fd[1]);
}

/* A child can hold what its parent allocated while spawning it, so the parent's arena
 * stays until the child ends. A chain keeps one link, not every ancestor. */
enum { LINKS = 500 };
static atomic_int links_done;
static fr_coro_status_t chain(fr_coro_t *c, void *state) {
    char **from_parent = state;
    int link = links_done;
    CHECK(!strcmp(*from_parent, "from the parent"));
    /* Every ancestor but the direct parent may be gone. */
    CHECK((!link || arenas_freed < link) && arenas_freed >= link - 2);
    if (link < LINKS) {
        char **next = malloc(sizeof(*next));
        CHECK(next && (*next = fr_arena_strdup(fr_coro_get_arena(c), "from the parent")));
        links_done = link + 1;
        CHECK(!fr_coro_start(proc, chain, next, sizeof(*next)));
    }
    return FR_CORO_DONE;
}
static void test_child_keeps_parent_arena(void) {
    links_done = 0;
    begin();
    char **first = malloc(sizeof(*first));
    static char text[] = "from the parent";
    CHECK(first);
    *first = text;
    CHECK(!fr_coro_start(proc, chain, first, sizeof(*first)));
    fr_scheduler_run(sched);
    CHECK(links_done == LINKS);
    fr_scheduler_destroy(sched);
    CHECK(arenas_freed >= LINKS);
}

/* Finished coroutines may leave from any position while senders walk the list. */
static atomic_int churned;
static fr_coro_status_t churn(fr_coro_t *c, void *state) {
    int *left = state;
    if (*left && fr_coro_id(c) % 3) { --*left; return fr_yield(c); }
    fr_msg_t msg;
    if (fr_coro_id(c) % 3 == 0 && !fr_coro_recv_tag(c, 1, -1, &msg)) return FR_CORO_WAITING_RECV;
    atomic_fetch_add(&churned, 1);
    return FR_CORO_DONE;
}
static fr_coro_status_t feed(fr_coro_t *c, void *state) {
    (void)state;
    int step = fr_coro_step(c);
    if (step == 1000) return FR_CORO_DONE;
    if (fr_send(proc, 1, step, NULL, 0)) fr_coro_set_step(c, step + 1);
    return fr_yield(c);
}
static void test_churn(void) {
    churned = 0;
    begin();
    CHECK(fr_coro_spawn(proc, feed, NULL, 0)); /* Takes id 1, so ids 3, 6 ... 3000 receive. */
    for (int i = 0; i < 2999; ++i) {
        int *left = malloc(sizeof(*left));
        CHECK(left);
        *left = i % 5;
        CHECK(!fr_coro_start(proc, churn, left, sizeof(*left)));
    }
    fr_scheduler_run(sched);
    CHECK(churned == 2999);
    fr_scheduler_destroy(sched);
}

/* A coroutine restart keeps the release, for the copy of the arguments as well. */
static atomic_int tries;
static fr_coro_status_t retry(fr_coro_t *c, void *state) {
    frame_t *f = state;
    CHECK(!strcmp(f->text, "frame text") && fr_arena_strdup(fr_coro_get_arena(c), "scratch"));
    f->text[0] = 'x';
    if (atomic_fetch_add(&tries, 1) < 2) fr_trap("expected");
    return FR_CORO_DONE;
}
static fr_coro_status_t wait_released(fr_coro_t *c, void *state) {
    (void)state;
    if (freed == 1 && arenas_freed == 3) return FR_CORO_DONE;
    fr_thread_yield();
    return fr_yield(c);
}
static void test_release_after_restart(void) {
    tries = 0;
    begin();
    fr_process_t *supervisor = fr_supervisor_create("sup", FR_RESTART_CORO);
    CHECK(supervisor);
    fr_supervisor_add_child(supervisor, proc);
    fr_process_set_restart(proc, NULL);
    fr_scheduler_add_process(sched, supervisor);
    CHECK(!fr_coro_start(proc, retry, frame(PLAIN, 0), sizeof(frame_t)));
    CHECK(fr_coro_spawn(proc, wait_released, NULL, 0));
    fr_scheduler_run(sched);
    CHECK(tries == 3 && !fr_scheduler_failed(sched));
    fr_scheduler_destroy(sched);
}

/* fr_coro_spawn keeps the state for its C caller until the process is destroyed. */
static void test_spawn_keeps_state(void) {
    completed = 0;
    begin();
    frame_t *kept = frame(PLAIN, 0);
    CHECK(fr_coro_spawn(proc, task, kept, sizeof(*kept)));
    CHECK(!fr_coro_start(proc, task, frame(PLAIN, 0), sizeof(frame_t)));
    fr_scheduler_run(sched);
    CHECK(completed == 2 && freed == 1 && !strcmp(kept->text, "frame text"));
    fr_scheduler_destroy(sched);
    CHECK(freed == 2);
}

int main(void) {
    for (workers = 1; workers <= 4; workers *= 2) {
        test_spawn_keeps_state();
        test_release_after_every_wait();
        test_release_waits_for_poll();
        if (workers == 1) test_child_keeps_parent_arena(); /* One worker finishes a parent before its child runs. */
        test_churn();
        test_release_after_restart();
    }
    puts("release tests passed");
    return 0;
}
