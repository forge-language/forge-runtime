#ifndef FORGE_HANDLE_H
#define FORGE_HANDLE_H
#include "forge/arena.h"
#ifdef __cplusplus
extern "C" {
#endif

/* SDK internal: opaque int64 tokens encode generation:32 | index:32.
 * Index zero is invalid. Never cast to pointers; rebuild older SDK clients.
 * Pair successful pins on the same thread. Cleanup callbacks are internal,
 * run outside the table lock, and must not wait on their own token. */
enum { FR_HANDLE_VIEW = 1, FR_HANDLE_BUILDER, FR_HANDLE_MUTEX,
       FR_HANDLE_THREAD, FR_HANDLE_COMMAND };
enum { FR_HANDLE_SELF_PIN = -2 };
int64_t fr_handle_new(uint16_t kind, void *ptr, void (*final_fn)(void *));
void *fr_handle_pin(int64_t h, uint16_t kind);
void *fr_handle_held(int64_t h, uint16_t kind);
void fr_handle_unpin(int64_t h);
void fr_handle_retire_deferred(int64_t h);
int fr_handle_retire_wait(int64_t h);

int fr_arena_try_reset(fr_arena_t *arena);
int fr_arena_enter_construct(fr_arena_t *arena);
int fr_arena_enter_source(const void *data, fr_arena_t **source);
void fr_arena_leave_construct(fr_arena_t *arena);
int64_t fr_arena_publish(fr_arena_t *arena, fr_arena_t *source, uint16_t kind, void *ptr);
#ifdef __cplusplus
}
#endif
#endif
