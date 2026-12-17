#include "forge_runtime.h"
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

#define CHECK(c) do { if (!(c)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #c); exit(1); } } while (0)

static void *empty_state_address[2];
static int empty_state_resumed[2];
static int *supplied_state;
static int supplied_state_resumed;

static fr_coro_status_t use_supplied_state(fr_coro_t *coro, void *state) {
    CHECK(state == supplied_state);
    if (!fr_coro_step(coro)) {
        CHECK(*supplied_state == 41);
        ++*supplied_state;
        fr_coro_set_step(coro, 1);
        return fr_yield(coro);
    }
    CHECK(*supplied_state == 42);
    ++supplied_state_resumed;
    return FR_CORO_DONE;
}

static fr_coro_status_t use_empty_state(fr_coro_t *coro, void *state) {
    int i = fr_coro_id(coro) - 1;
    CHECK(i >= 0 && i < 2);
    CHECK(state && state != (void *)coro && (uintptr_t)state % _Alignof(max_align_t) == 0);
    unsigned char *byte = state;
    if (!fr_coro_step(coro)) {
        empty_state_address[i] = state;
        *byte = (unsigned char)(100 + i);
        fr_coro_set_step(coro, 1);
        return fr_yield(coro);
    }
    CHECK(state == empty_state_address[i] && *byte == 100 + i);
    ++empty_state_resumed[i];
    return FR_CORO_DONE;
}

int main(void) {
    fr_scheduler_t *sched = fr_scheduler_create(1);
    fr_process_t *p = fr_process_create("empty-state");
    void *input = malloc(1);
    supplied_state = malloc(sizeof(*supplied_state));
    CHECK(sched && p && input && supplied_state);
    *supplied_state = 41;
    CHECK(fr_coro_spawn(NULL, use_empty_state, input, 0) == NULL);
    CHECK(fr_coro_spawn(p, NULL, input, 0) == NULL);
    CHECK(fr_coro_spawn(p, use_supplied_state, NULL, sizeof(*supplied_state)) == NULL);
    CHECK(fr_coro_spawn(p, use_empty_state, NULL, 0));
    CHECK(fr_coro_spawn(p, use_empty_state, input, 0));
    CHECK(fr_process_scheduler(p) == NULL);
    fr_scheduler_add_process(sched, p);
    fr_scheduler_t *other = fr_scheduler_create(1);
    CHECK(other);
    fr_scheduler_add_process(sched, p);
    fr_scheduler_add_process(other, p);
    CHECK(fr_process_scheduler(p) == sched);
    fr_scheduler_destroy(other);
    CHECK(fr_coro_spawn(p, use_supplied_state, supplied_state, sizeof(*supplied_state)));
    fr_scheduler_run(sched);
    CHECK(empty_state_address[0] != empty_state_address[1]);
    CHECK(empty_state_resumed[0] == 1 && empty_state_resumed[1] == 1);
    CHECK(supplied_state_resumed == 1);
    fr_scheduler_destroy(sched);
    return 0;
}
