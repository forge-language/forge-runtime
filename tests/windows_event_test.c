#include "forge/event.h"
#include "forge/platform.h"
#include "forge/thread.h"
#include "forge_runtime.h"
#include <assert.h>
#include <limits.h>
#include <stdatomic.h>

enum { SOCKETS = 192 };
static int hits[SOCKETS];
static int rearms_left;
static int replace_fd = -1, replacement_hits;
static atomic_int poll_started;

static struct sockaddr_in bind_socket(int *fd) {
    SOCKET sock = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    assert(sock != INVALID_SOCKET && sock <= INT_MAX);
    *fd = (int)sock;
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    int size = sizeof(addr);
    assert(bind(sock, (struct sockaddr *)&addr, size) == 0);
    assert(getsockname(sock, (struct sockaddr *)&addr, &size) == 0);
    return addr;
}

static void mark(fr_event_loop_t *loop, int fd, uint32_t events, void *data) {
    assert(events & FR_EVENT_READ);
    int *hit = data;
    (*hit)++;
    if (replace_fd != -1) {
        assert(fr_event_loop_del(loop, replace_fd) == 0);
        assert(fr_event_loop_add(loop, replace_fd, FR_EVENT_READ | FR_EVENT_ONESHOT,
                                 &replacement_hits) == 0);
        replace_fd = -1;
    }
    if (rearms_left > 0) {
        --rearms_left;
        assert(fr_event_loop_mod(loop, fd, FR_EVENT_ONESHOT | FR_EVENT_READ, data) == 0);
    }
}

static void *poll_forever(void *arg) {
    atomic_store(&poll_started, 1);
    assert(fr_event_loop_poll(arg, -1) == 1);
    return NULL;
}

int main(void) {
    fr_platform_init();
    fr_event_loop_t *loop = fr_event_loop_create();
    assert(loop);
    fr_event_loop_set_cb(loop, mark);
    int sockets[SOCKETS];
    for (int i = 0; i < SOCKETS; ++i) {
        struct sockaddr_in addr = bind_socket(&sockets[i]);
        assert(fr_event_loop_add(loop, sockets[i], FR_EVENT_READ | FR_EVENT_ONESHOT, &hits[i]) == 0);
        assert(sendto((SOCKET)sockets[i], "x", 1, 0, (struct sockaddr *)&addr, sizeof(addr)) == 1);
    }
    int total = 0;
    while (total < SOCKETS) {
        int ready = fr_event_loop_poll(loop, 1000);
        assert(ready > 0);
        total += ready;
    }
    for (int i = 0; i < SOCKETS; ++i) assert(hits[i] == 1);
    /* The readable socket remains readable. Each one-shot can rearm itself
     * in its own callback, even beyond the former lifetime registration cap. */
    rearms_left = 300;
    assert(fr_event_loop_add(loop, sockets[0], FR_EVENT_READ | FR_EVENT_ONESHOT, hits) == 0);
    for (int i = 0; i <= 300; ++i) assert(fr_event_loop_poll(loop, 1000) == 1);
    assert(fr_event_loop_poll(loop, 0) == 0);

    /* Replace the next registration while delivering the first result in the
     * same ready snapshot. The replacement must observe a fresh poll. */
    assert(fr_event_loop_add(loop, sockets[0], FR_EVENT_READ | FR_EVENT_ONESHOT, hits) == 0);
    assert(fr_event_loop_add(loop, sockets[1], FR_EVENT_READ | FR_EVENT_ONESHOT, hits + 1) == 0);
    replace_fd = sockets[1];
    assert(fr_event_loop_poll(loop, 1000) == 1);
    assert(hits[1] == 1 && replacement_hits == 0);
    assert(fr_event_loop_poll(loop, 1000) == 1);
    assert(replacement_hits == 1);

    /* Add a ready socket while a different, empty socket is being polled. */
    char byte;
    assert(recv((SOCKET)sockets[0], &byte, 1, 0) == 1);
    assert(fr_event_loop_add(loop, sockets[0], FR_EVENT_READ, hits) == 0);
    fr_thread_t *thread;
    assert(fr_thread_start(&thread, poll_forever, loop) == 0);
    while (!atomic_load(&poll_started)) fr_thread_yield();
    Sleep(20);
    assert(fr_event_loop_add(loop, sockets[1], FR_EVENT_READ | FR_EVENT_ONESHOT, hits + 1) == 0);
    assert(fr_thread_join(thread) == 0);
    assert(hits[1] == 2);
    assert(fr_event_loop_del(loop, sockets[0]) == 0);
    for (int i = 0; i < SOCKETS; ++i) closesocket((SOCKET)sockets[i]);
    fr_event_loop_destroy(loop);
    fr_scheduler_t *scheduler = fr_scheduler_create(1);
    assert(scheduler && fr_event_add_read(scheduler, (int64_t)INT_MAX + 1) == -1);
    fr_scheduler_destroy(scheduler);
    fr_platform_shutdown();
    return 0;
}
