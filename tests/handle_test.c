#undef NDEBUG
#include <assert.h>
#include <stdatomic.h>
#include "forge/handle.h"
#include "forge/thread.h"

static atomic_int finals, ready;
static _Atomic int64_t current;
static int value = 42;
static void finish(void *p) {
    assert(p == &value);
    finals++;
}
static void *reader(void *arg) {
    (void)arg;
    ready++;
    for (int i = 0; i < 100000; i++) {
        int64_t h = current;
        int *p = fr_handle_pin(h, FR_HANDLE_VIEW);
        if (p) {
            assert(*p == 42);
            fr_handle_unpin(h);
        }
    }
    return NULL;
}
int main(void) {
    int64_t old = fr_handle_new(FR_HANDLE_VIEW, &value, finish);
    assert(old && fr_handle_pin(old, FR_HANDLE_VIEW));
    assert(fr_handle_retire_wait(old) == FR_HANDLE_SELF_PIN);
    fr_handle_retire_deferred(old);
    assert(!finals && !fr_handle_pin(old, FR_HANDLE_VIEW));
    fr_handle_unpin(old);
    assert(finals == 1);
    current = fr_handle_new(FR_HANDLE_VIEW, &value, finish);
    assert(current != old && (uint32_t)current == (uint32_t)old);
    assert(!fr_handle_pin(old, FR_HANDLE_VIEW));
    assert(fr_handle_pin(current, FR_HANDLE_VIEW));
    fr_handle_unpin(old);
    assert(fr_handle_retire_wait(current) == FR_HANDLE_SELF_PIN);
    fr_handle_unpin(current);
    fr_thread_t *threads[4];
    for (int i = 0; i < 4; i++) assert(!fr_thread_start(&threads[i], reader, NULL));
    while (ready != 4) fr_thread_yield();
    for (int i = 0; i < 100000; i++) {
        fr_handle_retire_deferred(current);
        current = fr_handle_new(FR_HANDLE_VIEW, &value, finish);
        assert(current);
    }
    for (int i = 0; i < 4; i++) assert(!fr_thread_join(threads[i]));
    fr_handle_retire_wait(current);
    assert(finals == 100002);
}
