#include "forge_runtime.h"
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

int main(void) {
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
