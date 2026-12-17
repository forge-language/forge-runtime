#include "forge_runtime.h"
#include "forge/thread.h"
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>

#define CHECK(c) do { if (!(c)) { fprintf(stderr,"%s:%d: %s\n",__FILE__,__LINE__,#c); exit(1); } } while (0)

static int delivered, native_ran;
static void *first_scratch;
static void fifo(fr_process_t *p, const fr_msg_t *msg) {
    CHECK(msg->tag == 9 && msg->value == delivered && !msg->payload);
    CHECK(fr_coro_current() == NULL);
    void *scratch = fr_arena_alloc(fr_arena_tls(), 32, 1);
    CHECK(scratch);
    if (delivered == 0) {
        first_scratch = scratch;
        CHECK(fr_send(p, 9, 256, NULL, 0));
    } else {
        CHECK(first_scratch == scratch); /* Callback scratch reset on this one worker. */
        CHECK(native_ran);
    }
    delivered++;
}
static void native_control(void *arg) { (void)arg; native_ran = 1; }
static void test_preattach_fifo(void) {
    fr_scheduler_t *s = fr_scheduler_create(1);
    fr_process_t *p = fr_process_create("fifo");
    CHECK(s && p);
    for (int i = 0; i < 256; i++) CHECK(fr_send(p, 9, i, NULL, 0));
    CHECK(!fr_send(p, 9, 256, NULL, 0));
    fr_process_set_message_handler(p, fifo);
    fr_scheduler_add_process(s, p);
    CHECK(fr_sched_pool_submit(s, native_control, NULL) == 0);
    fr_scheduler_run(s);
    CHECK(delivered == 257 && native_ran);
    /* An explicit receiver can claim the only message from a ready actor. */
    fr_msg_t msg;
    CHECK(fr_send(p, 9, 500, NULL, 0) && fr_try_recv(p, &msg) && msg.value == 500);
    fr_scheduler_run(s);
    CHECK(delivered == 257);
    fr_scheduler_destroy(s);
}

enum { PRODUCERS = 4, PER_PRODUCER = 1000 };
static int next_seq[PRODUCERS];
static atomic_int in_handler;
static void sequence(fr_process_t *p, const fr_msg_t *msg) {
    (void)p;
    CHECK(!atomic_exchange(&in_handler, 1));
    CHECK(msg->tag >= 0 && msg->tag < PRODUCERS && next_seq[msg->tag]++ == msg->value);
    fr_thread_yield();
    atomic_store(&in_handler, 0);
}
typedef struct { fr_process_t *p; int id; } sender_t;
static void *publish(void *arg) {
    sender_t *sender = arg;
    for (int i = 0; i < PER_PRODUCER; i++)
        while (!fr_send(sender->p, sender->id, i, NULL, 0)) fr_thread_yield();
    return NULL;
}
static void test_concurrent_senders(void) {
    fr_scheduler_t *s = fr_scheduler_create(4);
    fr_process_t *p = fr_process_create("serial");
    CHECK(s && p);
    fr_process_set_message_handler(p, sequence);
    fr_scheduler_add_process(s, p);
    fr_scheduler_start(s);
    fr_thread_t *threads[PRODUCERS];
    sender_t senders[PRODUCERS];
    for (int i = 0; i < PRODUCERS; i++) {
        senders[i] = (sender_t){p, i};
        CHECK(fr_thread_start(&threads[i], publish, &senders[i]) == 0);
    }
    for (int i = 0; i < PRODUCERS; i++) CHECK(fr_thread_join(threads[i]) == 0);
    fr_scheduler_run(s);
    for (int i = 0; i < PRODUCERS; i++) CHECK(next_seq[i] == PER_PRODUCER);
    fr_scheduler_destroy(s);
}

static atomic_int entered, released, finished;
static void barrier(fr_process_t *p, const fr_msg_t *msg) {
    (void)p;
    if (msg->tag == 0) {
        atomic_fetch_add(&entered, 1);
        while (!atomic_load(&released)) fr_thread_yield();
    }
    atomic_fetch_add(&finished, 1);
}
static void *stop(void *arg) { fr_scheduler_stop(arg); return NULL; }
static void test_independent_actors_restart(void) {
    fr_scheduler_t *s = fr_scheduler_create(2);
    CHECK(s);
    fr_process_t *actors[2];
    for (int i = 0; i < 2; i++) {
        actors[i] = fr_process_create("parallel");
        CHECK(actors[i]);
        fr_process_set_message_handler(actors[i], barrier);
        fr_scheduler_add_process(s, actors[i]);
        CHECK(fr_send(actors[i], 0, 0, NULL, 0));
    }
    fr_scheduler_start(s);
    while (atomic_load(&entered) != 2) fr_thread_yield();
    fr_thread_t *stopper;
    CHECK(fr_thread_start(&stopper, stop, s) == 0);
    while (fr_sched_pool_available()) fr_thread_yield();
    for (int i = 0; i < 2; i++) CHECK(fr_send(actors[i], 1, 0, NULL, 0));
    atomic_store(&released, 1);
    CHECK(fr_thread_join(stopper) == 0 && atomic_load(&finished) == 2);
    fr_scheduler_run(s);
    CHECK(atomic_load(&finished) == 4);
    fr_scheduler_destroy(s);
}

#ifdef FR_TEST_ALLOC_FAILURE
void *__real_malloc(size_t);
void *__real_calloc(size_t, size_t);
void *__real_realloc(void *, size_t);
void __real_free(void *);
static atomic_int deny, denied, freed;
static atomic_uintptr_t watched;
static int fail_alloc(void) {
    if (!atomic_load(&deny)) return 0;
    atomic_fetch_add(&denied, 1);
    return 1;
}
void *__wrap_malloc(size_t n) { return fail_alloc() ? NULL : __real_malloc(n); }
void *__wrap_calloc(size_t n, size_t size) { return fail_alloc() ? NULL : __real_calloc(n, size); }
void *__wrap_realloc(void *p, size_t n) { return fail_alloc() ? NULL : __real_realloc(p, n); }
void __wrap_free(void *p) {
    if (p && (uintptr_t)p == watched) atomic_fetch_add(&freed, 1);
    __real_free(p);
}
static int calls;
static void observe_payload(fr_process_t *p, const fr_msg_t *msg) {
    (void)p;
    CHECK(msg->owns_payload && msg->payload_size == 1 && *(char *)msg->payload == 'x');
    CHECK(!atomic_load(&freed));
    calls++;
}
static void test_failed_start_and_allocation_free_delivery(void) {
    fr_scheduler_t *s = fr_scheduler_create(1);
    fr_process_t *p = fr_process_create("faults");
    CHECK(s && p);
    atomic_store(&deny, 1);
    fr_process_set_message_handler(p, observe_payload);
    fr_scheduler_add_process(s, p);
    atomic_store(&deny, 0);
    CHECK(!atomic_load(&denied));
    fr_scheduler_run(s); /* Registered, empty handlers do not keep the pool alive. */
    CHECK(!calls);
    char *byte = malloc(1);
    CHECK(byte);
    *byte = 'x';
    watched = (uintptr_t)byte;
    CHECK(fr_send(p, 0, 0, byte, 1));
    atomic_store(&deny, 1);
    fr_scheduler_run(s); /* No worker could start. Leave the owned message queued. */
    CHECK(atomic_load(&denied) && !calls && !atomic_load(&freed));
    atomic_store(&deny, 0);
    fr_scheduler_run(s);
    CHECK(calls == 1 && atomic_load(&freed) == 1);
    watched = 0;
    fr_scheduler_start(s);
    byte = malloc(1);
    CHECK(byte);
    *byte = 'x';
    watched = (uintptr_t)byte;
    atomic_store(&freed, 0);
    atomic_store(&denied, 0);
    atomic_store(&deny, 1);
    CHECK(fr_send(p, 0, 0, byte, 1));
    fr_scheduler_run(s);
    atomic_store(&deny, 0);
    CHECK(!atomic_load(&denied) && atomic_load(&freed) == 1 && calls == 2);
    watched = 0;
    byte = malloc(1);
    CHECK(byte);
    watched = (uintptr_t)byte;
    atomic_store(&freed, 0);
    CHECK(fr_send(p, 0, 0, byte, 1));
    fr_scheduler_destroy(s);
    CHECK(calls == 2 && atomic_load(&freed) == 1);
    watched = 0;
}
#endif

int main(void) {
    test_preattach_fifo();
    test_concurrent_senders();
    test_independent_actors_restart();
#ifdef FR_TEST_ALLOC_FAILURE
    test_failed_start_and_allocation_free_delivery();
#endif
    return 0;
}
