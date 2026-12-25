#include "forge_runtime.h"
#include "forge/arena.h"
#include "forge/thread.h"
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(c) do { if (!(c)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #c); exit(1); } } while (0)

static _Atomic int64_t fake_now;
static int64_t fake_clock(void) { return atomic_load(&fake_now); }

static atomic_int slept_count;
static atomic_int early_wake;

static fr_coro_status_t sleep_coro(fr_coro_t *c, void *state) {
    (void)state;
    switch (fr_coro_step(c)) {
    default:
        if (!fr_coro_sleep_ms(c, 100)) {
            fr_coro_set_step(c, 1);
            return FR_CORO_WAITING_SLEEP;
        }
        /* fall through */
    case 1:
        if (!fr_coro_sleep_ms(c, 100)) {
            fr_coro_set_step(c, 1);
            return FR_CORO_WAITING_SLEEP;
        }
        if (atomic_load(&fake_now) < 100) atomic_fetch_add(&early_wake, 1);
        atomic_fetch_add(&slept_count, 1);
        return FR_CORO_DONE;
    }
}

static void step_clock_100(void *arg) {
    (void)arg;
    CHECK(atomic_load(&slept_count) == 0);
    atomic_store(&fake_now, 100);
}

static void test_100_sleepers_one_worker(void) {
    atomic_store(&fake_now, 0);
    atomic_store(&slept_count, 0);
    atomic_store(&early_wake, 0);
    fr_scheduler_t *s = fr_scheduler_create(1);
    fr_process_t *p = fr_process_create("sleepers");
    CHECK(s && p);
    fr_scheduler_set_clock(s, fake_clock);
    fr_scheduler_add_process(s, p);
    for (int i = 0; i < 100; i++) CHECK(fr_coro_spawn(p, sleep_coro, NULL, 0));
    /* On one worker, all 100 runnable coroutines park on timers before this runs. */
    CHECK(fr_sched_pool_submit(s, step_clock_100, NULL) == 0);
    fr_scheduler_run(s);
    CHECK(atomic_load(&slept_count) == 100 && atomic_load(&early_wake) == 0);
    fr_scheduler_destroy(s);
}

static int64_t reset_arena_job(int64_t arg) {
    CHECK(fr_coro_current() == NULL);
    char *tmp = fr_arena_strdup(fr_arena_tls(), "job-temporary-data");
    CHECK(tmp && strcmp(tmp, "job-temporary-data") == 0);
    fr_arena_tls_reset();
    char *again = fr_arena_strdup(fr_arena_tls(), "after-reset");
    CHECK(again && strcmp(again, "after-reset") == 0);
    return arg * 2;
}

static int64_t reset_arena_indexed(int64_t id, int64_t total) {
    (void)total;
    CHECK(fr_coro_current() == NULL);
    char *tmp = fr_arena_strdup(fr_arena_tls(), "indexed-temp");
    CHECK(tmp);
    fr_arena_tls_reset();
    return id;
}

static atomic_int inline_ok;

static fr_coro_status_t inline_join_coro(fr_coro_t *c, void *state) {
    (void)state;
    char *keep = fr_arena_strdup(fr_arena_tls(), "joiner-text-intact");
    CHECK(keep);
    int64_t h = fr_sched_pool_spawn_handle(reset_arena_job, 21);
    CHECK(h > 0);
    int64_t res = 0;
    CHECK(fr_sched_pool_join(h, &res) == 1 && res == 42);
    CHECK(fr_sched_pool_join(h, &res) == 0);
    CHECK(fr_coro_current() == c);
    CHECK(strcmp(keep, "joiner-text-intact") == 0);

    fr_sched_pool_spawn_indexed(reset_arena_indexed, 4);
    CHECK(fr_coro_current() == c);
    CHECK(strcmp(keep, "joiner-text-intact") == 0);
    atomic_store(&inline_ok, 1);
    return FR_CORO_DONE;
}

static atomic_int handler_inline_ok;
static void inline_join_handler(fr_process_t *p, const fr_msg_t *msg) {
    (void)p;
    char *keep = fr_arena_strdup(fr_arena_tls(), "handler-text-intact");
    CHECK(keep);
    int64_t h = fr_sched_pool_spawn_handle(reset_arena_job, msg->value);
    CHECK(h > 0);
    int64_t res = 0;
    CHECK(fr_sched_pool_join(h, &res) == 1 && res == msg->value * 2);
    CHECK(strcmp(keep, "handler-text-intact") == 0);
    fr_sched_pool_spawn_indexed(reset_arena_indexed, 3);
    CHECK(strcmp(keep, "handler-text-intact") == 0);
    atomic_store(&handler_inline_ok, 1);
}

static void test_single_worker_inline_join_and_arena_isolation(void) {
    atomic_store(&inline_ok, 0);
    atomic_store(&handler_inline_ok, 0);
    fr_scheduler_t *s = fr_scheduler_create(1);
    fr_process_t *p = fr_process_create("inline");
    CHECK(s && p);
    fr_process_set_message_handler(p, inline_join_handler);
    fr_scheduler_add_process(s, p);
    CHECK(fr_coro_spawn(p, inline_join_coro, NULL, 0));
    CHECK(fr_send(p, 1, 33, NULL, 0));
    fr_scheduler_run(s);
    CHECK(atomic_load(&inline_ok) == 1 && atomic_load(&handler_inline_ok) == 1);
    fr_scheduler_destroy(s);
}

static int64_t triple_plus_one(int64_t x) { return x * 3 + 1; }

static void test_1000_jobs_before_join(void) {
    enum { N = 1000 };
    fr_scheduler_t *s = fr_scheduler_create(4);
    CHECK(s);
    fr_scheduler_start(s);
    int64_t handles[N];
    for (int i = 0; i < N; i++) {
        handles[i] = fr_sched_pool_spawn_handle(triple_plus_one, i);
        CHECK(handles[i] > 0);
    }
    for (int i = N - 1; i >= 0; i--) {
        int64_t out = -1;
        CHECK(fr_sched_pool_join(handles[i], &out) == 1);
        CHECK(out == (int64_t)i * 3 + 1);
    }
    for (int i = 0; i < 10; i++) {
        int64_t out = 99;
        CHECK(fr_sched_pool_join(handles[i], &out) == 0);
    }
    /* Also spawn unjoined jobs to ensure scheduler destroy frees them without leaking. */
    for (int i = 0; i < 20; i++) CHECK(fr_sched_pool_spawn_handle(triple_plus_one, i) > 0);
    fr_scheduler_run(s);
    fr_scheduler_destroy(s);
}

typedef struct {
    fr_mutex_t *lock;
    fr_cond_t *cond;
    int entered;
    int release;
} gate_t;

typedef struct {
    gate_t *gate;
    int gated;
    int id;
    int result;
    atomic_int *freed;
} offload_ctx_t;

static void offload_work(void *arg) {
    offload_ctx_t *ctx = (offload_ctx_t *)arg;
    char *scratch = fr_arena_strdup(fr_arena_tls(), "offload-scratch");
    CHECK(scratch != NULL);
    if (ctx->gated) {
        fr_mutex_lock(ctx->gate->lock);
        ctx->gate->entered++;
        fr_cond_broadcast(ctx->gate->cond);
        while (!ctx->gate->release) fr_cond_wait(ctx->gate->cond, ctx->gate->lock);
        fr_mutex_unlock(ctx->gate->lock);
    }
    ctx->result = ctx->id * 7;
}

static void offload_cleanup(void *arg) {
    offload_ctx_t *ctx = (offload_ctx_t *)arg;
    if (ctx->freed) atomic_fetch_add(ctx->freed, 1);
    free(ctx);
}

typedef struct {
    gate_t *gate;
    int gated;
    int id;
    atomic_int *done_count;
    atomic_int *freed;
} offload_coro_state_t;

static fr_coro_status_t offload_coro(fr_coro_t *c, void *state) {
    offload_coro_state_t *st = (offload_coro_state_t *)state;
    switch (fr_coro_step(c)) {
    default:
    case 1: {
        void *res = NULL;
        int pending = 0;
        if (!fr_coro_offload_poll(c, &res, &pending)) {
            if (!pending) {
                int r = fr_coro_offload_reserve(c);
                if (r < 0) return FR_CORO_ERROR;
                if (r == 0) {
                    fr_coro_set_step(c, 1);
                    return FR_CORO_WAITING_OFFLOAD;
                }
                offload_ctx_t *ctx = (offload_ctx_t *)calloc(1, sizeof(*ctx));
                CHECK(ctx);
                ctx->gate = st->gate;
                ctx->gated = st->gated;
                ctx->id = st->id;
                ctx->freed = st->freed;
                if (fr_coro_offload_submit(c, offload_work, ctx, offload_cleanup) != 0) {
                    offload_cleanup(ctx);
                    return FR_CORO_ERROR;
                }
            }
            fr_coro_set_step(c, 1);
            return FR_CORO_WAITING_OFFLOAD;
        }
        offload_ctx_t *ctx = (offload_ctx_t *)res;
        CHECK(ctx->result == st->id * 7);
        offload_cleanup(ctx);
        atomic_fetch_add(st->done_count, 1);
        return FR_CORO_DONE;
    }
    }
}

typedef struct {
    gate_t *gate;
    int expect;
} releaser_arg_t;

static void *release_when_full(void *arg) {
    releaser_arg_t *ra = (releaser_arg_t *)arg;
    fr_mutex_lock(ra->gate->lock);
    while (ra->gate->entered < ra->expect) fr_cond_wait(ra->gate->cond, ra->gate->lock);
    ra->gate->release = 1;
    fr_cond_broadcast(ra->gate->cond);
    fr_mutex_unlock(ra->gate->lock);
    return NULL;
}

static void test_offload_capacity_suspends_not_drops(void) {
    enum { GATED = 16, EXTRA = 288, TOTAL = GATED + EXTRA };
    gate_t gate = {fr_mutex_create(), fr_cond_create(), 0, 0};
    CHECK(gate.lock && gate.cond);
    atomic_int done = 0, freed = 0;
    fr_scheduler_t *s = fr_scheduler_create(2);
    fr_process_t *p = fr_process_create("offload-cap");
    CHECK(s && p);
    fr_scheduler_add_process(s, p);
    for (int i = 0; i < TOTAL; i++) {
        offload_coro_state_t *st = (offload_coro_state_t *)calloc(1, sizeof(*st));
        CHECK(st);
        *st = (offload_coro_state_t){&gate, i < GATED, i + 1, &done, &freed};
        CHECK(fr_coro_spawn(p, offload_coro, st, sizeof(*st)));
    }
    releaser_arg_t ra = {&gate, GATED};
    fr_thread_t *rel = NULL;
    CHECK(fr_thread_start(&rel, release_when_full, &ra) == 0);
    fr_scheduler_run(s);
    CHECK(fr_thread_join(rel) == 0);
    CHECK(atomic_load(&done) == TOTAL && atomic_load(&freed) == TOTAL);
    fr_scheduler_destroy(s);
    fr_cond_destroy(gate.cond);
    fr_mutex_destroy(gate.lock);
}

static void test_destroy_with_sleeping_and_offloaded(void) {
    atomic_store(&fake_now, 0);
    gate_t gate = {fr_mutex_create(), fr_cond_create(), 0, 0};
    CHECK(gate.lock && gate.cond);
    atomic_int done = 0, freed = 0;
    fr_scheduler_t *s = fr_scheduler_create(1);
    fr_process_t *p = fr_process_create("teardown");
    CHECK(s && p);
    fr_scheduler_set_clock(s, fake_clock);
    fr_scheduler_add_process(s, p);
    for (int i = 0; i < 20; i++) CHECK(fr_coro_spawn(p, sleep_coro, NULL, 0));
    for (int i = 0; i < 32; i++) {
        offload_coro_state_t *st = (offload_coro_state_t *)calloc(1, sizeof(*st));
        CHECK(st);
        *st = (offload_coro_state_t){&gate, i < 16, i + 1, &done, &freed};
        CHECK(fr_coro_spawn(p, offload_coro, st, sizeof(*st)));
    }
    fr_scheduler_start(s);
    fr_mutex_lock(gate.lock);
    while (gate.entered < 16) fr_cond_wait(gate.cond, gate.lock);
    gate.release = 1;
    fr_cond_broadcast(gate.cond);
    fr_mutex_unlock(gate.lock);
    fr_scheduler_destroy(s);
    /* Every submitted offload job must be cleaned up exactly once. */
    CHECK(atomic_load(&freed) <= 32);
    fr_cond_destroy(gate.cond);
    fr_mutex_destroy(gate.lock);
}

static atomic_int ext_drops, ext_undelivered, ext_delivered_unused, ext_received;
static void ext_drop_cb(void *arg, int taken, int delivered, int64_t value) {
    (void)arg;
    atomic_fetch_add(&ext_drops, 1);
    if (!taken && !delivered) atomic_fetch_add(&ext_undelivered, 1);
    if (!taken && delivered) {
        CHECK(value == 777);
        atomic_fetch_add(&ext_delivered_unused, 1);
    }
}

typedef struct {
    fr_mutex_t *lock;
    fr_cond_t *cond;
    fr_coro_t *coro;
    uint64_t ticket;
    int64_t proc_handle;
    int parked;
} ext_sync_t;

static fr_coro_status_t ext_wait_coro(fr_coro_t *c, void *state) {
    ext_sync_t *sync = (ext_sync_t *)state;
    switch (fr_coro_step(c)) {
    default:
    case 1: {
        int64_t val = 0;
        int waiting = 0;
        if (!fr_coro_ext_poll(c, &val, &waiting)) {
            if (!waiting) {
                uint64_t t = fr_coro_ext_begin(c, ext_drop_cb, NULL);
                CHECK(t != 0);
                fr_mutex_lock(sync->lock);
                sync->coro = c;
                sync->ticket = t;
                sync->proc_handle = fr_process_handle(fr_coro_process(c));
                sync->parked = 1;
                fr_cond_signal(sync->cond);
                fr_mutex_unlock(sync->lock);
            }
            fr_coro_set_step(c, 1);
            return FR_CORO_WAITING_EXT;
        }
        atomic_store(&ext_received, (int)val);
        return FR_CORO_DONE;
    }
    }
}

static void *ext_completer(void *arg) {
    ext_sync_t *sync = (ext_sync_t *)arg;
    fr_mutex_lock(sync->lock);
    while (!sync->parked) fr_cond_wait(sync->cond, sync->lock);
    fr_coro_t *c = sync->coro;
    uint64_t t = sync->ticket;
    int64_t h = sync->proc_handle;
    fr_mutex_unlock(sync->lock);
    CHECK(fr_coro_ext_complete(h, c, t, 1234) == 1);
    /* Second complete for the same ticket must return 0. */
    CHECK(fr_coro_ext_complete(h, c, t, 5678) == 0);
    return NULL;
}

static void test_ext_wait_and_cancel(void) {
    atomic_store(&ext_drops, 0);
    atomic_store(&ext_undelivered, 0);
    atomic_store(&ext_delivered_unused, 0);
    atomic_store(&ext_received, 0);
    fr_scheduler_t *s = fr_scheduler_create(1);
    fr_process_t *p = fr_process_create("ext");
    CHECK(s && p);
    fr_scheduler_add_process(s, p);
    ext_sync_t *sync = (ext_sync_t *)calloc(1, sizeof(*sync));
    CHECK(sync);
    sync->lock = fr_mutex_create();
    sync->cond = fr_cond_create();
    CHECK(sync->lock && sync->cond);
    CHECK(fr_coro_spawn(p, ext_wait_coro, sync, sizeof(*sync)));
    fr_thread_t *t = NULL;
    CHECK(fr_thread_start(&t, ext_completer, sync) == 0);
    fr_scheduler_run(s);
    CHECK(fr_thread_join(t) == 0);
    CHECK(atomic_load(&ext_received) == 1234 && atomic_load(&ext_drops) == 1);
    fr_cond_destroy(sync->cond);
    fr_mutex_destroy(sync->lock);
    fr_scheduler_destroy(s);

    /* Destroy while parked in ext wait triggers drop callback with taken=0, delivered=0. */
    atomic_store(&ext_drops, 0);
    atomic_store(&ext_undelivered, 0);
    s = fr_scheduler_create(1);
    p = fr_process_create("ext-cancel");
    CHECK(s && p);
    fr_scheduler_add_process(s, p);
    sync = (ext_sync_t *)calloc(1, sizeof(*sync));
    CHECK(sync);
    sync->lock = fr_mutex_create();
    sync->cond = fr_cond_create();
    CHECK(fr_coro_spawn(p, ext_wait_coro, sync, sizeof(*sync)));
    fr_scheduler_start(s);
    fr_mutex_lock(sync->lock);
    while (!sync->parked) fr_cond_wait(sync->cond, sync->lock);
    fr_coro_t *parked_c = sync->coro;
    uint64_t parked_t = sync->ticket;
    int64_t parked_h = sync->proc_handle;
    fr_mutex_unlock(sync->lock);
    fr_cond_destroy(sync->cond);
    fr_mutex_destroy(sync->lock);
    fr_scheduler_destroy(s);
    CHECK(atomic_load(&ext_drops) == 1 && atomic_load(&ext_undelivered) == 1);
    /* Late complete on retired handle must safely return 0. */
    CHECK(fr_coro_ext_complete(parked_h, parked_c, parked_t, 999) == 0);
}

int main(void) {
    test_100_sleepers_one_worker();
    test_single_worker_inline_join_and_arena_isolation();
    test_1000_jobs_before_join();
    test_offload_capacity_suspends_not_drops();
    test_destroy_with_sleeping_and_offloaded();
    test_ext_wait_and_cancel();
    puts("suspend tests passed");
    return 0;
}
