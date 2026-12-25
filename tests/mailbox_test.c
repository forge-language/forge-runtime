#include "forge_runtime.h"
#include "forge/thread.h"
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>

#define CHECK(c) do { if (!(c)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #c); exit(1); } } while (0)

/* The mailbox is bounded. Every accepted message retains FIFO order, and
 * rejected sends consume their transferred heap payloads (also checked by
 * LeakSanitizer). Never retry using the pointer after either send outcome. */
static void test_mailbox_overflow(void) {
    fr_process_t *proc = fr_process_create("mailbox-capacity");
    CHECK(proc);
    for (int i = 0; i < 300; i++) {
        int *payload = malloc(sizeof(*payload));
        CHECK(payload);
        *payload = i;
        CHECK(fr_send(proc, i, i, payload, sizeof(*payload)) == (i < 256));
    }
    fr_msg_t message;
    for (int i = 0; i < 256; i++) {
        CHECK(fr_try_recv(proc, &message));
        CHECK(message.tag == i && message.value == i);
        CHECK(message.owns_payload && message.payload_size == sizeof(int));
        CHECK(*(int *)message.payload == i);
        fr_msg_free_payload(&message);
        CHECK(!message.owns_payload && !message.payload);
    }
    CHECK(!fr_try_recv(proc, &message));
    CHECK(fr_send(proc, 301, 301, NULL, 0) == 1);
    CHECK(fr_try_recv(proc, &message) && message.tag == 301);
    fr_process_destroy(proc);
    int *undeliverable = malloc(sizeof(*undeliverable));
    CHECK(undeliverable);
    *undeliverable = 42;
    CHECK(fr_send(NULL, 1, 42, undeliverable, sizeof(*undeliverable)) == 0);
    CHECK(fr_send(NULL, 1, 42, NULL, 0) == 0);
}

static int waits, delivered;

static fr_coro_status_t receive_one(fr_coro_t *coro, void *unused) {
    (void)unused;
    fr_msg_t msg;
    if (!fr_try_recv(fr_coro_process(coro), &msg)) {
        waits++;
        return FR_CORO_WAITING_RECV;
    }
    CHECK(msg.value == delivered++);
    return FR_CORO_DONE;
}

static void send_when_parked(void *proc) {
    /* One worker runs every ready coroutine before claiming the next native job. */
    CHECK(waits == 2 + delivered);
    CHECK(fr_send(proc, 0, delivered, NULL, 0));
}

static void test_receive_wake(void) {
    fr_scheduler_t *sched = fr_scheduler_create(1);
    fr_process_t *proc = fr_process_create("park");
    CHECK(sched && proc);
    fr_scheduler_add_process(sched, proc);
    for (int i = 0; i < 2; i++) {
        CHECK(fr_coro_spawn(proc, receive_one, NULL, 0));
        CHECK(fr_sched_pool_submit(sched, send_when_parked, proc) == 0);
    }
    fr_scheduler_run(sched);
    CHECK(waits == 3 && delivered == 2);
    fr_scheduler_destroy(sched);
}

static _Atomic int attempts;
static _Atomic int64_t tick;
static int64_t clock_ms(void) { return atomic_load(&tick); }

static fr_coro_status_t filtered(fr_coro_t *c, void *unused) {
    (void)unused;
    fr_msg_t msg;
    atomic_fetch_add(&attempts, 1);
    int result = fr_coro_recv_tag(c, 7, 20, &msg);
    if (!result) return FR_CORO_WAITING_RECV;
    CHECK(result == 1 && msg.value == 42);
    CHECK(fr_try_recv(fr_coro_process(c), &msg) && msg.tag == 3);
    CHECK(fr_try_recv(fr_coro_process(c), &msg) && msg.tag == 4);
    CHECK(!fr_try_recv(fr_coro_process(c), &msg));
    return FR_CORO_DONE;
}

static void noise(void *proc) {
    fr_msg_t msg;
    for (int i = 0; i < 1000; ++i) {
        CHECK(fr_send(proc, 2, i, NULL, 0));
        CHECK(fr_try_recv(proc, &msg) && msg.value == i);
    }
    CHECK(fr_send(proc, 3, 0, NULL, 0));
    CHECK(fr_send(proc, 4, 0, NULL, 0));
}

static void at_deadline(void *proc) {
    CHECK(atomic_load(&attempts) == 1);
    atomic_store(&tick, 20);
    CHECK(fr_send(proc, 7, 42, NULL, 0));
}

static void test_filter(void) {
    atomic_store(&attempts, 0);
    atomic_store(&tick, 0);
    fr_scheduler_t *sched = fr_scheduler_create(1);
    fr_process_t *proc = fr_process_create("filter");
    CHECK(sched && proc);
    fr_scheduler_set_clock(sched, clock_ms);
    fr_scheduler_add_process(sched, proc);
    CHECK(fr_coro_spawn(proc, filtered, NULL, 0));
    CHECK(fr_sched_pool_submit(sched, noise, proc) == 0);
    CHECK(fr_sched_pool_submit(sched, at_deadline, proc) == 0);
    fr_scheduler_run(sched);
    CHECK(atomic_load(&attempts) == 2);
    fr_scheduler_destroy(sched);
}

static _Atomic int timeout_result;

static void advance_clock_to_25(void *unused);

static fr_coro_status_t wait_timeout_only(fr_coro_t *c, void *unused) {
    (void)unused;
    fr_msg_t msg = {0};
    atomic_fetch_add(&attempts, 1);
    int result = fr_coro_recv_tag(c, 9, 25, &msg);
    if (!result) {
        /* Publish the clock step only after the receive has captured its deadline. */
        CHECK(fr_sched_pool_submit(fr_scheduler_global(), advance_clock_to_25, NULL) == 0);
        return FR_CORO_WAITING_RECV;
    }
    atomic_store(&timeout_result, result);
    CHECK(msg.tag == 0);
    return FR_CORO_DONE;
}

static void advance_clock_to_25(void *unused) {
    (void)unused;
    atomic_store(&tick, 25);
}

static void test_timeout_without_message(void) {
    const int counts[] = {1, 2, 4};
    for (size_t i = 0; i < sizeof(counts) / sizeof(counts[0]); ++i) {
        atomic_store(&attempts, 0);
        atomic_store(&timeout_result, 0);
        atomic_store(&tick, 0);
        fr_scheduler_t *sched = fr_scheduler_create(counts[i]);
        fr_process_t *proc = fr_process_create("timeout");
        CHECK(sched && proc);
        fr_scheduler_set_clock(sched, clock_ms);
        fr_scheduler_add_process(sched, proc);
        CHECK(fr_coro_spawn(proc, wait_timeout_only, NULL, 0));
        fr_scheduler_run(sched);
        CHECK(atomic_load(&timeout_result) == -1);
        CHECK(atomic_load(&attempts) >= 1);
        fr_scheduler_destroy(sched);
    }
}

static _Atomic int deadline_got;

static fr_coro_status_t deadline_reader(fr_coro_t *c, void *unused) {
    (void)unused;
    fr_msg_t msg = {0};
    int result = fr_coro_recv_tag(c, 7, 20, &msg);
    if (!result) return FR_CORO_WAITING_RECV;
    if (result == 1) {
        CHECK(msg.tag == 7 && msg.value == 99);
        atomic_store(&deadline_got, 1);
    } else {
        CHECK(result == -1 && msg.tag == 0);
        atomic_store(&deadline_got, -1);
    }
    return FR_CORO_DONE;
}

static void advance_clock_to_20(void *unused) {
    (void)unused;
    atomic_store(&tick, 20);
}

static void send_deadline_msg(void *proc) {
    CHECK(fr_send(proc, 7, 99, NULL, 0));
}

static void test_deadline_never_lost(void) {
    const int counts[] = {1, 2, 4};
    for (size_t i = 0; i < sizeof(counts) / sizeof(counts[0]); ++i) {
        for (int iter = 0; iter < 10; ++iter) {
            atomic_store(&tick, 0);
            atomic_store(&deadline_got, 0);
            fr_scheduler_t *sched = fr_scheduler_create(counts[i]);
            fr_process_t *proc = fr_process_create("deadline");
            CHECK(sched && proc);
            fr_scheduler_set_clock(sched, clock_ms);
            fr_scheduler_add_process(sched, proc);
            CHECK(fr_coro_spawn(proc, deadline_reader, NULL, 0));
            CHECK(fr_sched_pool_submit(sched, advance_clock_to_20, NULL) == 0);
            CHECK(fr_sched_pool_submit(sched, send_deadline_msg, proc) == 0);
            fr_scheduler_run(sched);
            int got = atomic_load(&deadline_got);
            CHECK(got == 1 || got == -1);
            fr_msg_t leftover = {0};
            int queued = fr_try_recv(proc, &leftover);
            if (got == 1) {
                CHECK(!queued);
            } else {
                CHECK(queued && leftover.tag == 7 && leftover.value == 99);
            }
            fr_scheduler_destroy(sched);
        }
    }
}

typedef struct {
    fr_mutex_t *lock;
    fr_cond_t *cond;
    int parked;
} park_sync_t;

static fr_coro_status_t wait_long_timer(fr_coro_t *c, void *unused) {
    (void)unused;
    fr_msg_t msg = {0};
    int result = fr_coro_recv_tag(c, 11, 60000, &msg);
    if (!result) return FR_CORO_WAITING_RECV;
    return FR_CORO_DONE;
}

static void signal_after_park(void *arg) {
    park_sync_t *sync = (park_sync_t *)arg;
    fr_mutex_lock(sync->lock);
    sync->parked = 1;
    fr_cond_signal(sync->cond);
    fr_mutex_unlock(sync->lock);
}

static void test_destroy_with_pending_timer(void) {
    atomic_store(&tick, 0);
    fr_scheduler_t *sched = fr_scheduler_create(1);
    fr_process_t *proc = fr_process_create("pending-timer");
    park_sync_t sync = {fr_mutex_create(), fr_cond_create(), 0};
    CHECK(sched && proc && sync.lock && sync.cond);
    fr_scheduler_set_clock(sched, clock_ms);
    fr_scheduler_add_process(sched, proc);
    CHECK(fr_coro_spawn(proc, wait_long_timer, NULL, 0));
    /* Single worker runs the ready coroutine and parks its timer before claiming this job. */
    CHECK(fr_sched_pool_submit(sched, signal_after_park, &sync) == 0);
    fr_scheduler_start(sched);
    fr_mutex_lock(sync.lock);
    while (!sync.parked) fr_cond_wait(sync.cond, sync.lock);
    fr_mutex_unlock(sync.lock);
    fr_scheduler_destroy(sched);
    fr_mutex_destroy(sync.lock);
    fr_cond_destroy(sync.cond);
}

int main(void) {
    test_filter();
    test_timeout_without_message();
    test_deadline_never_lost();
    test_destroy_with_pending_timer();
    test_mailbox_overflow();
    test_receive_wake();
    fr_process_t *dst = fr_process_create("status");
    CHECK(dst);
    int64_t handle = fr_process_handle(dst);
    for (int i = 0; i < 1000; ++i) {
        void *payload = malloc(1);
        CHECK(payload);
        int status = fr_send_status_handle(handle, 0, i, payload, 1);
        CHECK(status == (i < 256 ? FR_SEND_DELIVERED : FR_SEND_FULL));
    }
    CHECK(fr_send_status(dst, 0, 0, NULL, 0) == FR_SEND_FULL);
    CHECK(fr_send_handle(handle, 0, 0, NULL, 0) == 0);
    fr_process_destroy(dst);
    CHECK(fr_send_status(NULL, 0, 0, NULL, 0) == FR_SEND_DEAD);
    CHECK(fr_send_status_handle(0, 0, 0, NULL, 0) == FR_SEND_DEAD);
    CHECK(fr_send_status_handle(handle, 0, 0, NULL, 0) == FR_SEND_DEAD);
    fr_process_t *p = fr_process_create("wrap");
    CHECK(p);
    for (int cycle = 0; cycle < 3; cycle++) {
        for (int i = 0; i < 129; i++) {
            CHECK(fr_send(p, -i, INT64_MIN + i, NULL, SIZE_MAX));
        }
        fr_msg_t msg;
        for (int i = 0; i < 129; i++) {
            CHECK(fr_recv(p, &msg));
            CHECK(msg.tag == -i && msg.value == INT64_MIN + i);
            CHECK(!msg.owns_payload && !msg.payload && msg.payload_size == SIZE_MAX && !msg.from);
        }
    }
    /* Leave owned payloads on both sides of the ring boundary for destruction. */
    for (int i = 0; i < 256; i++) {
        void *payload = malloc(1);
        CHECK(payload && fr_send(p, i, 0, payload, 0));
    }
    fr_process_destroy(p);
    return 0;
}
