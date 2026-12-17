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

int main(void) {
    test_destroyed_token();
    test_send_destroy_stress();
    return 0;
}
