/* Windows sockets are polled from a snapshot. Workers can register or rearm
 * while WSAPoll blocks, and callbacks can modify registrations recursively. */
#include <limits.h>

typedef struct {
    int fd;
    uint32_t events;
    void *userdata;
    uint64_t generation;
} fr_win_registration;

struct fr_event_loop {
    SRWLOCK lock;
    CONDITION_VARIABLE changed;
    fr_win_registration *entries;
    size_t count, capacity, active;
    uint64_t generation;
    fr_event_cb_t cb;
};

fr_event_loop_t *fr_event_loop_create(void) {
    fr_event_loop_t *loop = calloc(1, sizeof(*loop));
    if (loop) {
        InitializeSRWLock(&loop->lock);
        InitializeConditionVariable(&loop->changed);
    }
    return loop;
}

void fr_event_loop_destroy(fr_event_loop_t *loop) {
    if (loop) free(loop->entries);
    free(loop);
}

void fr_event_loop_set_cb(fr_event_loop_t *loop, fr_event_cb_t cb) {
    if (!loop) return;
    AcquireSRWLockExclusive(&loop->lock);
    loop->cb = cb;
    ReleaseSRWLockExclusive(&loop->lock);
}

int fr_event_loop_add(fr_event_loop_t *loop, int fd, uint32_t events, void *userdata) {
    if (!loop || fd < 0 || !(events & (FR_EVENT_READ | FR_EVENT_WRITE))) return -1;
    AcquireSRWLockExclusive(&loop->lock);
    size_t slot = loop->count;
    for (size_t i = 0; i < loop->count; ++i) {
        if (loop->entries[i].generation) {
            if (loop->entries[i].fd == fd) { slot = i; break; }
        } else if (slot == loop->count) {
            slot = i;
        }
    }
    if (loop->generation == UINT64_MAX) goto fail;
    if (slot == loop->capacity) {
        size_t capacity = loop->capacity ? loop->capacity * 2 : 8;
        if (capacity < loop->capacity || capacity > INT_MAX ||
            capacity > SIZE_MAX / sizeof(*loop->entries)) goto fail;
        fr_win_registration *entries = realloc(loop->entries, capacity * sizeof(*entries));
        if (!entries) goto fail;
        loop->entries = entries;
        loop->capacity = capacity;
    }
    if (slot == loop->count || !loop->entries[slot].generation) loop->active++;
    if (slot == loop->count) loop->count++;
    loop->entries[slot] = (fr_win_registration){fd, events, userdata, ++loop->generation};
    WakeAllConditionVariable(&loop->changed);
    ReleaseSRWLockExclusive(&loop->lock);
    return 0;
fail:
    ReleaseSRWLockExclusive(&loop->lock);
    return -1;
}

int fr_event_loop_mod(fr_event_loop_t *loop, int fd, uint32_t events, void *userdata) {
    return fr_event_loop_add(loop, fd, events, userdata);
}

static void win_remove(fr_event_loop_t *loop, size_t slot) {
    loop->entries[slot].generation = 0;
    loop->active--;
    while (loop->count && !loop->entries[loop->count - 1].generation) loop->count--;
}

int fr_event_loop_del(fr_event_loop_t *loop, int fd) {
    if (!loop || fd < 0) return -1;
    AcquireSRWLockExclusive(&loop->lock);
    for (size_t i = 0; i < loop->count; ++i) {
        if (loop->entries[i].generation && loop->entries[i].fd == fd) {
            win_remove(loop, i);
            break;
        }
    }
    ReleaseSRWLockExclusive(&loop->lock);
    return 0;
}

typedef struct { size_t slot; uint64_t generation; } fr_win_poll_key;

static int win_poll_once(fr_event_loop_t *loop, int timeout_ms) {
    WSAPOLLFD small_fds[16], *fds = small_fds;
    fr_win_poll_key small_keys[16], *keys = small_keys;
    AcquireSRWLockShared(&loop->lock);
    size_t count = loop->active;
    if (!count) {
        if (timeout_ms) SleepConditionVariableSRW(&loop->changed, &loop->lock,
                                                   timeout_ms < 0 ? INFINITE : (DWORD)timeout_ms,
                                                   CONDITION_VARIABLE_LOCKMODE_SHARED);
        ReleaseSRWLockShared(&loop->lock);
        return 0;
    }
    if (count > sizeof(small_fds) / sizeof(*small_fds)) {
        /* The larger registration array already fits count elements. */
        _Static_assert(sizeof(fr_win_registration) >= sizeof(*fds) &&
                       sizeof(fr_win_registration) >= sizeof(*keys), "poll array size");
        fds = malloc(count * sizeof(*fds));
        keys = malloc(count * sizeof(*keys));
        if (!fds || !keys) {
            ReleaseSRWLockShared(&loop->lock);
            free(fds);
            free(keys);
            return -1;
        }
    }
    size_t n = 0;
    for (size_t i = 0; i < loop->count; ++i) {
        fr_win_registration *entry = &loop->entries[i];
        if (!entry->generation) continue;
        short mask = 0;
        if (entry->events & FR_EVENT_READ) mask |= POLLRDNORM;
        if (entry->events & FR_EVENT_WRITE) mask |= POLLWRNORM;
        fds[n] = (WSAPOLLFD){(SOCKET)entry->fd, mask, 0};
        keys[n++] = (fr_win_poll_key){i, entry->generation};
    }
    ReleaseSRWLockShared(&loop->lock);

    /* WSAPoll cannot amend a blocked snapshot. Refresh long waits so a
     * socket added by another thread can also wake an infinite wait. */
    int wait = timeout_ms < 0 || timeout_ms > 50 ? 50 : timeout_ms;
    int ready = WSAPoll(fds, (ULONG)count, wait);
    int fired = 0;
    for (size_t i = 0; ready > 0 && i < count; ++i) {
        if (!fds[i].revents) continue;
        ready--;
        size_t slot = keys[i].slot;
        AcquireSRWLockExclusive(&loop->lock);
        if (slot >= loop->count || loop->entries[slot].generation != keys[i].generation) {
            ReleaseSRWLockExclusive(&loop->lock);
            continue;
        }
        fr_win_registration entry = loop->entries[slot];
        fr_event_cb_t cb = loop->cb;
        if (entry.events & FR_EVENT_ONESHOT) win_remove(loop, slot);
        ReleaseSRWLockExclusive(&loop->lock);
        uint32_t ev = 0;
        if (fds[i].revents & POLLRDNORM) ev |= FR_EVENT_READ;
        if (fds[i].revents & POLLWRNORM) ev |= FR_EVENT_WRITE;
        if (fds[i].revents & (POLLERR | POLLHUP | POLLNVAL))
            ev |= entry.events & (FR_EVENT_READ | FR_EVENT_WRITE);
        if (cb) cb(loop, entry.fd, ev, entry.userdata);
        fired++;
    }
    if (fds != small_fds) {
        free(fds);
        free(keys);
    }
    return ready < 0 ? -1 : fired;
}

int fr_event_loop_poll(fr_event_loop_t *loop, int timeout_ms) {
    if (!loop) return -1;
    ULONGLONG start = GetTickCount64();
    int remaining = timeout_ms;
    for (;;) {
        int fired = win_poll_once(loop, remaining);
        if (fired) return fired;
        if (timeout_ms >= 0) {
            ULONGLONG elapsed = GetTickCount64() - start;
            if (elapsed >= (unsigned)timeout_ms) return 0;
            remaining = timeout_ms - (int)elapsed;
        }
    }
}
