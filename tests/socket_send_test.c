#include "forge/platform.h"
#include <assert.h>
#include <errno.h>
#include <sys/socket.h>

static const char payload[] = "hello";
static const int *outcomes;
static size_t count, next, offset;

ssize_t __wrap_send(int fd, const void *buf, size_t len, int flags) {
    assert(fd == 42 && flags == MSG_NOSIGNAL);
    assert(buf == payload + offset && len == sizeof(payload) - 1 - offset);
    assert(next < count);
    int n = outcomes[next++];
    if (n < 0) { errno = -n; return -1; }
    assert((size_t)n <= len);
    offset += (size_t)n;
    return n;
}

static void expect(const int *steps, size_t n, ssize_t result) {
    outcomes = steps;
    count = n;
    next = offset = 0;
    assert(fr_sock_send(42, payload, sizeof(payload) - 1) == result);
    assert(next == count);
    assert(offset == (result < 0 ? 0 : (size_t)result));
}

int main(void) {
    const int interrupted[] = {-EINTR, 2, -EINTR, 3};
    expect(interrupted, 4, 5);
    const int partial[] = {2, -EAGAIN};
    expect(partial, 2, 2);
    const int failed[] = {-EPIPE};
    expect(failed, 1, -1);
    assert(errno == EPIPE);
    const int stopped[] = {2, 0};
    expect(stopped, 2, 2);
    next = count = 0;
    assert(fr_sock_send(42, payload, 0) == 0 && next == 0);
    return 0;
}
