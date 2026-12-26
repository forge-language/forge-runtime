#include "forge_runtime.h"
#include "forge/thread.h"
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>

#define CHECK(c) do { if (!(c)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #c); exit(1); } } while (0)

enum { SENDERS = 8, ITERATIONS = 10000 };

/* A retired token never reaches the freed process and still consumes the
 * payload (checked by LeakSanitizer). */
static void test_destroyed_token(void) {
    fr_process_t *p = fr_process_create("retired");
    CHECK(p);
    int64_t h = fr_process_handle(p);
    CHECK(h && fr_process_pin(h) == p);
    fr_process_unpin(h);
    fr_process_destroy(p);
    CHECK(!fr_process_pin(h));
    char *payload = malloc(16);
    CHECK(payload);
    CHECK(fr_send_handle(h, 1, 2, payload, 16) == 0);
    CHECK(fr_send_handle(0, 1, 2, malloc(1), 1) == 0);
}

static void ignore(fr_process_t *proc, const fr_msg_t *msg) { (void)proc; (void)msg; }

static _Atomic int64_t target;
static atomic_int done;
static _Atomic int64_t delivered[SENDERS];

static void *sender(void *arg) {
    _Atomic int64_t *ack = arg;
    int64_t last = 0;
    while (!atomic_load(&done)) {
        int64_t h = atomic_load(&target);
        if (last == h) { fr_thread_yield(); continue; }
        CHECK(fr_send_handle(h, 3, h, NULL, 0));
        last = h;
        void *payload = malloc(8);
        CHECK(payload);
        atomic_store(ack, h);
        fr_send_handle(h, 3, h, payload, 8);
    }
    return NULL;
}

/* One destroyer races eight senders. Odd iterations attach the process to a
 * scheduler so sends also run its scheduler section; that process is then
 * destroyed through scheduler teardown, the only owner after attachment. */
static void test_send_destroy_stress(void) {
    fr_thread_t *threads[SENDERS];
    for (int i = 0; i < SENDERS; i++) CHECK(fr_thread_start(&threads[i], sender, &delivered[i]) == 0);
    for (int i = 0; i < ITERATIONS; i++) {
        fr_process_t *p = fr_process_create("target");
        CHECK(p);
        fr_scheduler_t *sched = NULL;
        if (i & 1) {
            sched = fr_scheduler_create(1);
            CHECK(sched);
            fr_process_set_message_handler(p, ignore);
            fr_scheduler_add_process(sched, p);
        }
        int64_t h = fr_process_handle(p);
        atomic_store(&target, h);
        /* Every sender has delivered to this live process; its next send
         * races the destroy below. */
        for (int j = 0; j < SENDERS; j++)
            while (atomic_load(&delivered[j]) != h) fr_thread_yield();
        if (sched) fr_scheduler_destroy(sched);
        else fr_process_destroy(p);
    }
    atomic_store(&done, 1);
    for (int i = 0; i < SENDERS; i++) CHECK(fr_thread_join(threads[i]) == 0);
}

#ifdef __linux__
#include "forge/event.h"
#include <unistd.h>

static long rss(void) {
    FILE *f = fopen("/proc/self/statm", "r");
    long pages;
    CHECK(f && fscanf(f, "%*d %ld", &pages) == 1);
    fclose(f);
    return pages * sysconf(_SC_PAGESIZE);
}

static int64_t parent_handle, first_handle;
static long warm;
static int finished;
static void short_init(fr_process_t *p) {
    CHECK(fr_send_handle(parent_handle, 1, fr_process_handle(p), NULL, 0));
}

static void next_child(fr_process_t *p, const fr_msg_t *msg) {
    (void)p;
    if (msg->value) {
        CHECK(fr_send_status_handle(msg->value, 1, 0, NULL, 0) == FR_SEND_DEAD);
        if (++finished == 10000) warm = rss();
        if (finished == 100000) return;
    }
    int64_t h = fr_process_spawn("short", short_init, NULL, NULL, 0);
    CHECK(h && h != msg->value);
    if (!finished) first_handle = h;
    else CHECK(!fr_process_pin(first_handle));
}

static void test_reuse(void) {
    fr_scheduler_t *s = fr_scheduler_create(1);
    fr_process_t *p = fr_process_create("parent");
    CHECK(s && p);
    parent_handle = fr_process_handle(p);
    fr_process_set_message_handler(p, next_child);
    fr_scheduler_add_process(s, p);
    CHECK(fr_send_handle(parent_handle, 1, 0, NULL, 0));
    fr_scheduler_run(s);
    long end = rss();
    printf("instances=%d warm=%ld end=%ld bytes\n", finished, warm, end);
    CHECK(finished == 100000);
#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
    CHECK(end <= warm + 8 * 1024 * 1024);
#endif
    fr_scheduler_destroy(s);
}

enum { N = 1000 };
static int64_t actors[N];
static atomic_int replies;
static void empty(fr_process_t *p) { (void)p; }
static void ring(fr_process_t *p, const fr_msg_t *msg) {
    int i = *(const int *)fr_process_args(p);
    CHECK(msg->value == i);
    if (msg->tag == 1) {
        int next = (i + 1) % N;
        CHECK(fr_send_handle(actors[next], 2, next, NULL, 0));
    } else {
        CHECK(msg->tag == 2);
        replies++;
    }
}
static void make_ring(fr_process_t *p) {
    (void)p;
    for (int i = 0; i < N; i++) {
        int *id = malloc(sizeof(*id));
        CHECK(id);
        *id = i;
        actors[i] = fr_process_spawn("ring", empty, ring, id, sizeof(*id));
        CHECK(actors[i]);
    }
    for (int i = 0; i < N; i++) CHECK(fr_send_handle(actors[i], 1, i, NULL, 0));
}
static void test_ring(void) {
    fr_scheduler_t *s = fr_scheduler_create(4);
    fr_process_t *p = fr_process_create("creator");
    CHECK(s && p);
    fr_scheduler_add_process(s, p);
    fr_process_init(p, make_ring);
    fr_scheduler_run(s);
    printf("workers=%d replies=%d\n", fr_scheduler_worker_count(s), (int)replies);
    CHECK(replies == N);
    for (int i = 0; i < N; i++) fr_process_stop_handle(actors[i]);
    fr_scheduler_destroy(s);
}

static int fds[2];
static atomic_int released, cleaned;
static void job(void *arg) { (void)arg; while (!released) fr_thread_yield(); }
static void cleanup(void *arg) { free(arg); cleaned++; }
static fr_coro_status_t park(fr_coro_t *c, void *state) {
    (void)state;
    int mode = *(const int *)fr_process_args(fr_coro_process(c));
    fr_msg_t msg;
    switch (mode) {
    case 0: CHECK(!fr_coro_recv_tag(c, 1, -1, &msg)); break;
    case 1: CHECK(!fr_await_fd(c, fds[0], FR_EVENT_READ)); break;
    case 2: CHECK(!fr_coro_sleep_ms(c, 60000)); break;
    case 3:
        CHECK(fr_coro_offload_reserve(c) == 1);
        CHECK(!fr_coro_offload_submit(c, job, malloc(1), cleanup));
        break;
    }
    CHECK(fr_send_handle(parent_handle, 1, fr_process_handle(fr_coro_process(c)), NULL, 0));
    const fr_coro_status_t waits[] = {FR_CORO_WAITING_RECV, FR_CORO_WAITING_IO,
                                     FR_CORO_WAITING_SLEEP, FR_CORO_WAITING_OFFLOAD};
    return waits[mode];
}
static void parking(fr_process_t *p) { CHECK(fr_coro_spawn(p, park, NULL, 0)); }
static void start_waits(fr_process_t *p) {
    parent_handle = fr_process_handle(p);
    for (int i = 0; i < 4; ++i) {
        int *mode = malloc(sizeof(*mode));
        CHECK(mode);
        *mode = i;
        CHECK(fr_process_spawn("wait", parking, NULL, mode, sizeof(*mode)));
    }
}
static int stops;
static void cancel_wait(fr_process_t *p, const fr_msg_t *msg) {
    (void)p;
    int64_t h = msg->value;
    fr_process_t *held = fr_process_pin(h);
    CHECK(held);
    fr_process_stop_handle(h);
    CHECK(fr_send_status_handle(h, 1, 0, malloc(1), 1) == FR_SEND_DEAD);
    CHECK(fr_process_args(held));
    fr_process_unpin(h);
    fr_process_stop_handle(h);
    if (++stops == 4) released = 1;
}
static void stopped(fr_process_t *p) {
    (void)p;
    CHECK(!fr_process_spawn("late", empty, NULL, malloc(8), 8));
}
static void test_stop(void) {
    CHECK(!pipe(fds));
    fr_scheduler_t *s = fr_scheduler_create(1);
    fr_process_t *p = fr_process_create("owner");
    CHECK(s && p);
    fr_process_set_message_handler(p, cancel_wait);
    fr_scheduler_add_process(s, p);
    fr_process_init(p, start_waits);
    fr_scheduler_run(s);
    CHECK(stops == 4);
    fr_process_init(p, stopped);
    fr_process_stop_handle(0);
    fr_process_stop_handle(-1);
    fr_process_stop_handle(parent_handle);
    CHECK(!fr_process_pin(parent_handle));
    fr_scheduler_destroy(s);
    CHECK(cleaned == 1);
    close(fds[0]); close(fds[1]);
}
#endif

int main(void) {
#ifdef __linux__
    test_reuse();
    test_ring();
    test_stop();
#endif
    test_destroyed_token();
    test_send_destroy_stress();
    return 0;
}
