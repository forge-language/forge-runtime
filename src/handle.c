#include "handle_internal.h"
#include "forge/thread.h"
#include <stdatomic.h>
#include <stdlib.h>

enum { FREE, LIVE, RETIRING };
typedef struct {
    _Atomic(void *) ptr;
    _Atomic uint32_t generation, pins;
    uint16_t kind, state;
    uint32_t next;
    void (*final_fn)(void *);
} slot_t;

enum { CHUNK = 256 };
static slot_t **chunks;
static uint32_t count, free_head;
/* ponytail: serialize lookup and transitions, shard if pin contention matters. */
static atomic_flag guard = ATOMIC_FLAG_INIT;
static void lock(void) {
    while (atomic_flag_test_and_set(&guard)) fr_thread_yield();
}
static void unlock(void) { atomic_flag_clear(&guard); }

typedef struct pin {
    int64_t token;
    slot_t *slot;
    struct pin *next;
    uint64_t sequence;
} pin_t;
static _Thread_local pin_t local[8], *held;
static _Thread_local uint64_t sequence;

uint64_t fr_pin_checkpoint(void) { return sequence; }

int fr_mutex_pinned_since(uint64_t checkpoint) {
    for (pin_t *p = held; p && p->sequence > checkpoint; p = p->next)
        if (p->slot->kind == FR_HANDLE_MUTEX) return 1;
    return 0;
}

void fr_unwind_pins(uint64_t checkpoint) {
    while (held && held->sequence > checkpoint) {
        if (held->slot->kind == FR_HANDLE_MUTEX) fr_mutex_unlock(held->slot->ptr);
        fr_handle_unpin(held->token);
    }
}

static slot_t *lookup(int64_t h) {
    uint32_t i = (uint32_t)h;
    if (!i || i / CHUNK >= count) return NULL;
    slot_t *s = &chunks[i / CHUNK][i % CHUNK];
    return s->state != FREE && s->generation == (uint64_t)h >> 32 ? s : NULL;
}

static int grow(void) {
    if (count >= UINT32_MAX / CHUNK) return 0;
    slot_t *block = calloc(CHUNK, sizeof(*block));
    if (!block) return 0;
    slot_t **table = realloc(chunks, (count + 1) * sizeof(*table));
    if (!table) { free(block); return 0; }
    chunks = table;
    chunks[count] = block;
    for (unsigned i = CHUNK; i-- > 0;) {
        if (!count && !i) break;
        block[i].generation = 1;
        block[i].next = free_head;
        free_head = count * CHUNK + i;
    }
    count++;
    return 1;
}

int64_t fr_handle_new(uint16_t kind, void *ptr, void (*final_fn)(void *)) {
    if (!kind || !ptr) return 0;
    lock();
    if (!free_head && !grow()) { unlock(); return 0; }
    uint32_t index = free_head;
    slot_t *s = &chunks[index / CHUNK][index % CHUNK];
    free_head = s->next;
    s->ptr = ptr;
    s->kind = kind;
    s->final_fn = final_fn;
    s->state = LIVE;
    int64_t h = (int64_t)((uint64_t)s->generation << 32 | index);
    unlock();
    return h;
}

void *fr_handle_held(int64_t h, uint16_t kind) {
    for (pin_t *p = held; p; p = p->next)
        if (p->token == h && (!kind || p->slot->kind == kind)) return p->slot->ptr;
    return NULL;
}

void *fr_handle_pin(int64_t h, uint16_t kind) {
    lock();
    slot_t *s = lookup(h);
    if (!s || s->state != LIVE || s->kind != kind || s->pins == UINT32_MAX) {
        unlock();
        return NULL;
    }
    unsigned i = 0;
    while (i < 8 && local[i].token) i++;
    pin_t *p = i < 8 ? &local[i] : malloc(sizeof(*p));
    if (!p) { unlock(); return NULL; }
    uint32_t n = s->pins;
    while (!atomic_compare_exchange_weak(&s->pins, &n, n + 1)) {}
    *p = (pin_t){h, s, held, ++sequence};
    held = p;
    unlock();
    return s->ptr;
}

/* Only the LIVE transition or last unpin claims cleanup. Keep RETIRING
 * visible until cleanup returns so concurrent waiters see its effects. */
static void finalize(slot_t *s, int64_t h) {
    unlock();
    if (s->final_fn) s->final_fn(s->ptr);
    lock();
    s->ptr = NULL;
    s->state = FREE;
    if (++s->generation <= INT32_MAX) {
        s->next = free_head;
        free_head = (uint32_t)h;
    }
}

void fr_handle_unpin(int64_t h) {
    pin_t **link = &held;
    while (*link && (*link)->token != h) link = &(*link)->next;
    if (!*link) return;
    pin_t *p = *link;
    *link = p->next;
    slot_t *s = p->slot;
    unsigned i = 0;
    while (i < 8 && p != &local[i]) i++;
    if (i == 8) free(p);
    else p->token = 0;
    lock();
    if (--s->pins == 0 && s->state == RETIRING) finalize(s, h);
    unlock();
}

void *fr_handle_acquire(int64_t h, uint16_t kind) {
    lock();
    slot_t *s = lookup(h);
    void *ptr = NULL;
    if (s && s->state == LIVE && s->kind == kind && s->pins != UINT32_MAX) {
        s->pins++;
        ptr = s->ptr;
    }
    unlock();
    return ptr;
}

void fr_handle_release(int64_t h) {
    lock();
    slot_t *s = lookup(h);
    if (s && --s->pins == 0 && s->state == RETIRING) finalize(s, h);
    unlock();
}

void fr_handle_retire_deferred(int64_t h) {
    lock();
    slot_t *s = lookup(h);
    if (s && s->state == LIVE) {
        s->state = RETIRING;
        if (!s->pins) finalize(s, h);
    }
    unlock();
}

int fr_handle_retire_wait(int64_t h) {
    if (fr_handle_held(h, 0)) return FR_HANDLE_SELF_PIN;
    fr_handle_retire_deferred(h);
    lock();
    while (lookup(h)) {
        unlock();
        fr_thread_yield();
        lock();
    }
    unlock();
    return 0;
}
