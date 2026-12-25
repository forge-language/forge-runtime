#include "arena_internal.h"
#include "forge/handle.h"
#include "forge/thread.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdatomic.h>
#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#else
#include <pthread.h>
#endif

/* Blocks never move: every allocation remains valid until reset or destroy. */
typedef struct fr_arena_block {
    struct fr_arena_block *next;
    size_t cap;
    size_t pos;
    unsigned char data[];
} fr_arena_block_t;

struct fr_arena {
    /* NULL while a fallback consists solely of its small seed in current. */
    fr_arena_block_t *first;
    fr_arena_block_t *current;
    fr_arena_block_t *fresh;
    fr_arena_t *next;
    struct token *tokens;
    atomic_uint constructors;
    int closing;
};

typedef struct token {
    int64_t h;
    struct token *next;
} token_t;

/* One lock makes source discovery and dual-list publication indivisible.
 * Never hold it across a constructor drain or handle retirement. */
static fr_arena_t *arenas;
static atomic_flag arena_guard = ATOMIC_FLAG_INIT;
static void arena_lock(void) {
    while (atomic_flag_test_and_set(&arena_guard)) fr_thread_yield();
}
static void arena_unlock(void) { atomic_flag_clear(&arena_guard); }

int fr_arena_enter_construct(fr_arena_t *a) {
    arena_lock();
    int ok = a && !a->closing;
    if (ok) a->constructors++;
    arena_unlock();
    return ok;
}

int fr_arena_enter_source(const void *data, fr_arena_t **source) {
    *source = NULL;
    if (!data) return 1;
    arena_lock();
    for (fr_arena_t *a = arenas; a; a = a->next) {
        for (fr_arena_block_t *b = a->first ? a->first : a->current; b; b = b->next) {
            if ((uintptr_t)data - (uintptr_t)b->data >= b->cap) continue;
            if (a->closing) { arena_unlock(); return 0; }
            *source = a;
            a->constructors++;
            arena_unlock();
            return 1;
        }
    }
    arena_unlock();
    return 1;
}

void fr_arena_leave_construct(fr_arena_t *a) {
    if (a) a->constructors--;
}

int64_t fr_arena_publish(fr_arena_t *a, fr_arena_t *source, uint16_t kind, void *ptr) {
    token_t *one = malloc(sizeof(*one));
    int dual = source && source != a;
    token_t *two = dual ? malloc(sizeof(*two)) : NULL;
    int64_t h = 0;
    arena_lock();
    if (one && (!dual || two) && !a->closing && (!dual || !source->closing))
        h = fr_handle_new(kind, ptr, NULL);
    if (h) {
        *one = (token_t){h, a->tokens};
        a->tokens = one;
        if (dual) {
            *two = (token_t){h, source->tokens};
            source->tokens = two;
        }
    }
    arena_unlock();
    if (!h) { free(one); free(two); }
    return h;
}

static _Atomic(fr_arena_coro_provider_fn) g_coro_provider = NULL;
static _Thread_local fr_arena_t **handler_arena;
#ifdef FR_MINGW_HANDLER_TLS
/* An OS thread owns its callback binding across embedding fiber switches.
 * Register the address once per worker; its value is NULL outside a callback.
 * FLS independently owns the fallback arena and its cleanup. */
static INIT_ONCE handler_once = INIT_ONCE_STATIC_INIT;
static DWORD handler_key;
enum { HANDLER_UNUSED, HANDLER_NATIVE, HANDLER_C_TLS };
static atomic_int handler_mode;
static BOOL CALLBACK allocate_handler_key(PINIT_ONCE once, PVOID arg, PVOID *context) {
    (void)once; (void)arg; (void)context;
    handler_key = TlsAlloc();
    if (handler_key != TLS_OUT_OF_INDEXES) {
        int expected = HANDLER_UNUSED;
        if (!atomic_compare_exchange_strong(&handler_mode, &expected, HANDLER_NATIVE))
            TlsFree(handler_key);
        return TRUE;
    }
    atomic_store(&handler_mode, HANDLER_C_TLS);
    return TRUE;
}
#endif
void fr_arena_bind_handler(fr_arena_t **worker_arena) {
#ifdef FR_MINGW_HANDLER_TLS
    int mode = atomic_load(&handler_mode);
    if (mode == HANDLER_UNUSED && worker_arena) {
        if (!InitOnceExecuteOnce(&handler_once, allocate_handler_key, NULL, NULL))
            atomic_store(&handler_mode, HANDLER_C_TLS);
        mode = atomic_load(&handler_mode);
    }
    if (mode == HANDLER_NATIVE) {
        fr_arena_t ***binding = TlsGetValue(handler_key);
        if (binding) {
            *binding = worker_arena;
            return;
        }
        if (worker_arena && !TlsSetValue(handler_key, &handler_arena))
            atomic_store(&handler_mode, HANDLER_C_TLS);
    }
#endif
    handler_arena = worker_arena;
}
#ifdef FR_MINGW_HANDLER_TLS
void fr_arena_retire_handler(void) {
    if (atomic_load(&handler_mode) == HANDLER_NATIVE && TlsGetValue(handler_key) &&
        !TlsSetValue(handler_key, NULL))
        atomic_store(&handler_mode, HANDLER_C_TLS);
}
#endif
static fr_arena_t **current_handler(void) {
#ifdef FR_MINGW_HANDLER_TLS
    switch (atomic_load(&handler_mode)) {
        case HANDLER_UNUSED: return NULL;
        case HANDLER_NATIVE: {
            fr_arena_t ***binding = TlsGetValue(handler_key);
            return binding ? *binding : NULL;
        }
    }
#endif
    return handler_arena;
}
fr_arena_t **fr_arena_swap_handler(fr_arena_t **next) {
    fr_arena_t **previous = current_handler();
    fr_arena_bind_handler(next);
    return previous;
}
void fr_arena_set_coro_provider(fr_arena_coro_provider_fn fn) { atomic_store(&g_coro_provider, fn); }
#ifdef _WIN32
static INIT_ONCE tls_arena_once = INIT_ONCE_STATIC_INIT;
static _Atomic(DWORD) tls_arena_key = FLS_OUT_OF_INDEXES;
static VOID CALLBACK tls_arena_cleanup(PVOID arena) { fr_arena_destroy(arena); }
static BOOL CALLBACK tls_arena_init_key(PINIT_ONCE once, PVOID param, PVOID *context) {
    (void)once; (void)param; (void)context;
    DWORD key = FlsAlloc(tls_arena_cleanup);
    if (key == FLS_OUT_OF_INDEXES) return FALSE;
    atomic_store_explicit(&tls_arena_key, key, memory_order_release);
    return TRUE;
}
#else
static _Thread_local fr_arena_t *tls_arena;
static pthread_key_t tls_arena_key;
static pthread_once_t tls_arena_once = PTHREAD_ONCE_INIT;
static int tls_arena_key_ready;
static void tls_arena_cleanup(void *arena) { fr_arena_destroy(arena); }
static void tls_arena_init_key(void) {
    tls_arena_key_ready = pthread_key_create(&tls_arena_key, tls_arena_cleanup) == 0;
}
#endif

static fr_arena_block_t *block_create(size_t cap) {
    if (cap > SIZE_MAX - sizeof(fr_arena_block_t)) return NULL;
    fr_arena_block_t *b = malloc(sizeof(*b) + cap);
    if (!b) return NULL;
    b->next = NULL;
    b->cap = cap;
    b->pos = 0;
    return b;
}

fr_arena_t *fr_arena_create(size_t initial_cap) {
    fr_arena_t *a = calloc(1, sizeof(*a));
    if (!a) return NULL;
    if (initial_cap < 4096) initial_cap = 4096;
    a->first = block_create(initial_cap);
    if (!a->first) { free(a); return NULL; }
    a->current = a->first;
    arena_lock();
    a->next = arenas;
    arenas = a;
    arena_unlock();
    return a;
}

static fr_arena_t *create_fallback(void) {
    fr_arena_t *arena = fr_arena_create(64 * 1024);
    arena_lock();
    if (arena) arena->first = NULL;
    arena_unlock();
    return arena;
}

static void *alloc_locked(fr_arena_t *a, size_t size, size_t align) {
    if (!a || size == 0) return NULL;
    if (align == 0) align = sizeof(void *);
    if ((align & (align - 1)) != 0) return NULL;
    if (align < sizeof(void *)) align = sizeof(void *);
    if (size > SIZE_MAX - (align - 1)) return NULL;
    fr_arena_block_t *b = a->current;
    for (;;) {
        size_t padding = (0 - ((uintptr_t)b->data + b->pos)) & (align - 1);
        /* The size check above leaves room for up to align - 1 padding bytes. */
        size_t consumed = padding + size;
        if (consumed <= b->cap - b->pos) {
            unsigned char *out = b->data + b->pos + padding;
            b->pos += consumed;
            a->current = b;
            return out;
        }
        if (!b->next) {
            size_t cap = b->cap <= SIZE_MAX / 2 ? b->cap * 2 : b->cap;
            if (!a->first) {
                /* Resume the old fallback's 4 MiB class. A request larger
                 * than that would have started in its 8 MiB second block. */
                const size_t normal = 4 * 1024 * 1024;
                cap = size > normal ? 2 * normal : normal;
            }
            size_t need = size + align - 1;
            if (cap < need) cap = need;
            b->next = block_create(cap);
            if (!b->next) return NULL;
            if (!a->first) a->first = b;
        }
        b = b->next;
    }
}

void *fr_arena_alloc(fr_arena_t *a, size_t size, size_t align) {
    if (!a) return NULL;
    arena_lock();
    if (a->closing && !a->fresh) {
        a->fresh = block_create(4096);
        if (!a->fresh) { arena_unlock(); return NULL; }
        fr_arena_block_t *tail = a->current;
        while (tail->next) tail = tail->next;
        tail->next = a->fresh;
        if (!a->first) a->first = a->current;
        a->current = a->fresh;
    }
    void *out = alloc_locked(a, size, align);
    arena_unlock();
    return out;
}

char *fr_arena_strdup(fr_arena_t *a, const char *s) {
    if (!a || !s) return NULL;
    size_t n = strlen(s) + 1;
    char *out = fr_arena_alloc(a, n, 1);
    if (!out) return NULL;
    memcpy(out, s, n);
    return out;
}

static int self_pinned(fr_arena_t *a) {
    for (token_t *t = a->tokens; t; t = t->next)
        if (fr_handle_held(t->h, 0)) return 1;
    return 0;
}

static int drain(fr_arena_t *a, int destroy) {
    if (!a) return 0;
    arena_lock();
    while (a->closing) {
        if (self_pinned(a)) { arena_unlock(); return FR_HANDLE_SELF_PIN; }
        arena_unlock();
        fr_thread_yield();
        arena_lock();
    }
    if (self_pinned(a)) { arena_unlock(); return FR_HANDLE_SELF_PIN; }
    a->closing = 1;
    arena_unlock();
    while (a->constructors) fr_thread_yield();
    arena_lock();
    token_t *tokens = a->tokens;
    arena_unlock();
    for (token_t *t = tokens; t; t = t->next) fr_handle_retire_wait(t->h);
    arena_lock();
    a->tokens = NULL;
    fr_arena_block_t *first = a->first ? a->first : a->current;
    if (destroy) {
        fr_arena_t **link = &arenas;
        while (*link != a) link = &(*link)->next;
        *link = a->next;
        while (first) {
            fr_arena_block_t *next = first->next;
            free(first);
            first = next;
        }
        free(a);
    } else {
        for (fr_arena_block_t *b = first; b && b != a->fresh; b = b->next) b->pos = 0;
        a->current = first;
        a->fresh = NULL;
        a->closing = 0;
    }
    arena_unlock();
    while (tokens) {
        token_t *next = tokens->next;
        free(tokens);
        tokens = next;
    }
    return 0;
}

static void checked_drain(fr_arena_t *a, int destroy) {
    if (drain(a, destroy) == FR_HANDLE_SELF_PIN) {
        fputs("forge: fatal: arena reset while this thread holds a pinned view\n", stderr);
        abort();
    }
}
int fr_arena_try_reset(fr_arena_t *a) { return drain(a, 0); }
void fr_arena_reset(fr_arena_t *a) { checked_drain(a, 0); }
void fr_arena_destroy(fr_arena_t *a) { checked_drain(a, 1); }

static fr_arena_t *current_arena(int create) {
    fr_arena_t **handler = current_handler();
    if (handler) {
        if (create && !*handler) *handler = fr_arena_create(0);
        return *handler;
    }
    fr_arena_coro_provider_fn provider = atomic_load(&g_coro_provider);
    if (provider) {
        fr_arena_t *arena = provider();
        if (arena) return arena;
    }
#ifdef _WIN32
    DWORD key = atomic_load_explicit(&tls_arena_key, memory_order_acquire);
    if (key == FLS_OUT_OF_INDEXES) {
        if (!create || !InitOnceExecuteOnce(&tls_arena_once, tls_arena_init_key, NULL, NULL))
            return NULL;
        key = atomic_load_explicit(&tls_arena_key, memory_order_acquire);
    }
    fr_arena_t *arena = FlsGetValue(key);
    if (!arena && create) {
        arena = create_fallback();
        if (arena && !FlsSetValue(key, arena)) {
            fr_arena_destroy(arena);
            return NULL;
        }
    }
    return arena;
#else
    if (!tls_arena && create) {
        pthread_once(&tls_arena_once, tls_arena_init_key);
        if (!tls_arena_key_ready) return NULL;
        tls_arena = create_fallback();
        if (tls_arena && pthread_setspecific(tls_arena_key, tls_arena) != 0) {
            fr_arena_destroy(tls_arena);
            tls_arena = NULL;
        }
    }
    return tls_arena;
#endif
}

fr_arena_t *fr_arena_tls(void) {
    return current_arena(1);
}

void fr_arena_tls_reset(void) {
    fr_arena_reset(current_arena(0));
}
