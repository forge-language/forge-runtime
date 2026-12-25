#ifndef FR_ARENA_INTERNAL_H
#define FR_ARENA_INTERNAL_H
#include "forge/arena.h"

void fr_arena_bind_handler(fr_arena_t **worker_arena);
fr_arena_t **fr_arena_swap_handler(fr_arena_t **next);
#if defined(_WIN32) && defined(__MINGW32__) && defined(__GNUC__) && !defined(__clang__)
#define FR_MINGW_HANDLER_TLS 1
void fr_arena_retire_handler(void);
#endif
#endif
