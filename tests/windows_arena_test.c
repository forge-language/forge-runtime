#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#include <assert.h>
#include <stdatomic.h>
#include <stdlib.h>
#include "../src/arena_internal.h"

static atomic_int live;
static int reject_key, reject_set;
static int reject_handler_key, reject_handler_set;
#ifdef FR_MINGW_HANDLER_TLS
static atomic_int handler_key_failures, handler_set_failures;
static atomic_int handler_init_failures, released_handler_keys;
static _Thread_local int reject_handler_init;
static HANDLE allocating_key, resume_allocator;
#endif

static void *count_malloc(size_t size) {
    void *p = malloc(size);
    if (p) atomic_fetch_add(&live, 1);
    return p;
}
static void *count_calloc(size_t count, size_t size) {
    void *p = calloc(count, size);
    if (p) atomic_fetch_add(&live, 1);
    return p;
}
static void count_free(void *p) {
    if (p) atomic_fetch_sub(&live, 1);
    free(p);
}
static BOOL set_arena(DWORD key, void *p) {
    return !reject_set && FlsSetValue(key, p);
}
static DWORD allocate_key(PFLS_CALLBACK_FUNCTION cleanup) {
    return reject_key ? FLS_OUT_OF_INDEXES : FlsAlloc(cleanup);
}
#ifdef FR_MINGW_HANDLER_TLS
static BOOL initialize_handler(PINIT_ONCE once, PINIT_ONCE_FN fn, PVOID param, LPVOID *ctx) {
    if (!reject_handler_init) return InitOnceExecuteOnce(once, fn, param, ctx);
    atomic_fetch_add(&handler_init_failures, 1);
    return FALSE;
}
static DWORD allocate_handler_tls(void) {
    if (allocating_key) {
        assert(SetEvent(allocating_key));
        assert(WaitForSingleObject(resume_allocator, 5000) == WAIT_OBJECT_0);
    }
    if (!reject_handler_key) return TlsAlloc();
    atomic_fetch_add(&handler_key_failures, 1);
    return TLS_OUT_OF_INDEXES;
}
static BOOL set_handler_tls(DWORD key, void *p) {
    if (!reject_handler_set) return TlsSetValue(key, p);
    atomic_fetch_add(&handler_set_failures, 1);
    return FALSE;
}
static BOOL release_handler_key(DWORD key) {
    atomic_fetch_add(&released_handler_keys, 1);
    return TlsFree(key);
}
#define InitOnceExecuteOnce initialize_handler
#define TlsAlloc allocate_handler_tls
#define TlsFree release_handler_key
#define TlsSetValue set_handler_tls
#endif

#define malloc count_malloc
#define calloc count_calloc
#define free count_free
#define FlsAlloc allocate_key
#define FlsSetValue set_arena
#include "../src/arena.c"
#undef malloc
#undef calloc
#undef free
#undef FlsAlloc
#undef FlsSetValue
#undef TlsAlloc
#undef TlsSetValue
#undef TlsFree
#undef InitOnceExecuteOnce

typedef struct { void *parent; fr_arena_t *parent_arena; } fiber_context;

static VOID CALLBACK use_fiber(void *arg) {
    fiber_context *ctx = arg;
    fr_arena_t *a = fr_arena_tls();
    assert(a && a != ctx->parent_arena && fr_arena_tls() == a);
    assert(fr_arena_alloc(a, 17, 8));
    SwitchToFiber(ctx->parent);
    abort();
}

static DWORD WINAPI use_thread(void *test_fiber) {
    fr_arena_tls_reset();
    assert(atomic_load(&live) == 0);
    if (!test_fiber) {
        assert(fr_arena_strdup(fr_arena_tls(), "plain thread"));
        return 0;
    }
    reject_set = 1;
    assert(!fr_arena_tls() && atomic_load(&live) == 0);
    reject_set = 0;
    fr_arena_t *a = fr_arena_tls();
    assert(a && fr_arena_tls() == a);
    char *marker = fr_arena_strdup(a, "owner");
    assert(marker);
    int before = atomic_load(&live);
    fiber_context ctx = {ConvertThreadToFiber(NULL), a};
    assert(ctx.parent);
    void *child = CreateFiber(0, use_fiber, &ctx);
    assert(child);
    SwitchToFiber(child);
    assert(atomic_load(&live) > before);
    DeleteFiber(child);
    assert(atomic_load(&live) == before);
    assert(fr_arena_tls() == a && !strcmp(marker, "owner"));
    /* Exit directly from the main fiber to exercise the OS cleanup hook. */
    return 0;
}

static fr_arena_t *custom_arena;
static fr_arena_t *provide_custom(void) { return custom_arena; }
typedef struct { void *parent; fr_arena_t *scratch; } handler_fiber_t;
static VOID CALLBACK switch_in_handler(void *arg) {
    handler_fiber_t *ctx = arg;
    assert(fr_arena_tls() == ctx->scratch);
    SwitchToFiber(ctx->parent);
    fr_arena_t *fallback = fr_arena_tls();
    char *marker = fr_arena_strdup(fallback, "fiber");
    assert(fallback && fallback != ctx->scratch && marker);
    SwitchToFiber(ctx->parent);
    assert(fr_arena_tls() == ctx->scratch);
    SwitchToFiber(ctx->parent);
    assert(fr_arena_tls() == fallback && !strcmp(marker, "fiber"));
    SwitchToFiber(ctx->parent);
    abort();
}
static DWORD WINAPI try_other_binding(void *arg) {
    (void)arg;
    fr_arena_t *scratch = NULL;
    fr_arena_bind_handler(&scratch);
    assert(fr_arena_tls() && fr_arena_tls() == scratch && scratch != custom_arena);
    fr_arena_bind_handler(NULL);
    assert(fr_arena_tls() == custom_arena);
    fr_arena_destroy(scratch);
#ifdef FR_MINGW_HANDLER_TLS
    fr_arena_retire_handler();
#endif
    return 0;
}
static DWORD WINAPI handler_context(void *arg) {
    const char *mode = arg;
    fr_arena_t *fallback = fr_arena_tls();
    char *marker = fr_arena_strdup(fallback, "worker");
    assert(fallback && marker);
    fr_arena_t *scratch = NULL;
    custom_arena = fr_arena_create(0);
    assert(custom_arena);
    fr_arena_set_coro_provider(provide_custom);
    assert(fr_arena_tls() == custom_arena);
    reject_handler_key = !strcmp(mode, "key-failure");
    HANDLE another = NULL;
#ifdef FR_MINGW_HANDLER_TLS
    if (!strcmp(mode, "init-race")) {
        allocating_key = CreateEventW(NULL, TRUE, FALSE, NULL);
        resume_allocator = CreateEventW(NULL, TRUE, FALSE, NULL);
        assert(allocating_key && resume_allocator);
        another = CreateThread(NULL, 0, try_other_binding, NULL, 0, NULL);
        assert(another && WaitForSingleObject(allocating_key, 5000) == WAIT_OBJECT_0);
    }
    reject_handler_init = another || !strcmp(mode, "init-failure");
#endif
    fr_arena_bind_handler(&scratch);
#ifdef FR_MINGW_HANDLER_TLS
    reject_handler_init = 0;
    if (another) assert(SetEvent(resume_allocator));
#endif
    fr_arena_tls_reset();
    assert(!scratch && fr_arena_tls() && fr_arena_tls() == scratch && scratch != custom_arena);
    if (!strcmp(mode, "set-failure")) reject_handler_set = 1;
    if (!another) another = CreateThread(NULL, 0, try_other_binding, NULL, 0, NULL);
    assert(another && WaitForSingleObject(another, 5000) == WAIT_OBJECT_0 && CloseHandle(another));
    reject_handler_set = 0;
#ifdef FR_MINGW_HANDLER_TLS
    if (allocating_key) assert(CloseHandle(allocating_key) && CloseHandle(resume_allocator));
#endif
    assert(fr_arena_tls() == scratch);
    handler_fiber_t ctx = {ConvertThreadToFiber(NULL), scratch};
    assert(ctx.parent);
    void *child = CreateFiber(0, switch_in_handler, &ctx);
    assert(child);
    SwitchToFiber(child);
    fr_arena_bind_handler(NULL);
    assert(fr_arena_tls() == custom_arena);
    fr_arena_set_coro_provider(NULL);
    SwitchToFiber(child);
    fr_arena_bind_handler(&scratch);
    SwitchToFiber(child);
    fr_arena_bind_handler(NULL);
    SwitchToFiber(child);
    DeleteFiber(child);
    assert(fr_arena_tls() == fallback && !strcmp(marker, "worker"));
    fr_arena_destroy(scratch);
    fr_arena_destroy(custom_arena);
    custom_arena = NULL;
#ifdef FR_MINGW_HANDLER_TLS
    if (!strcmp(mode, "clear-failure")) reject_handler_set = 1;
    fr_arena_retire_handler();
    assert(fr_arena_tls() == fallback);
    reject_handler_set = 0;
#endif
    return 0;
}

int main(int argc, char **argv) {
    if (argc == 2) {
        HANDLE worker = CreateThread(NULL, 0, handler_context, argv[1], 0, NULL);
        assert(worker && WaitForSingleObject(worker, 10000) == WAIT_OBJECT_0 && CloseHandle(worker));
        assert(atomic_load(&live) == 0);
#ifdef FR_MINGW_HANDLER_TLS
        assert(atomic_load(&handler_key_failures) == !strcmp(argv[1], "key-failure"));
        assert(atomic_load(&handler_init_failures) == (!strcmp(argv[1], "init-failure") ||
                                                       !strcmp(argv[1], "init-race")));
        assert(atomic_load(&released_handler_keys) == !strcmp(argv[1], "init-race"));
        assert(atomic_load(&handler_set_failures) == (!strcmp(argv[1], "set-failure") ||
                                                      !strcmp(argv[1], "clear-failure")));
#endif
        return 0;
    }
    assert(argc == 1);
    reject_key = 1;
    assert(!fr_arena_tls() && atomic_load(&live) == 0);
    reject_key = 0;
    for (int i = 0; i < 16; ++i) {
        HANDLE thread = CreateThread(NULL, 0, use_thread, i % 2 ? &i : NULL, 0, NULL);
        assert(thread && WaitForSingleObject(thread, 5000) == WAIT_OBJECT_0);
        assert(CloseHandle(thread));
        assert(atomic_load(&live) == 0);
    }
    return 0;
}
