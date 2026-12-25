#include "forge_runtime.h"
#include "forge/handle.h"
#include "forge/thread.h"
#include <assert.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

static int64_t mutex;
static int drops, messages, finished, initialized;
static fr_arena_t *first_arena;

static void release(int64_t token) {
    assert(fr_handle_held(mutex, FR_HANDLE_MUTEX));
    assert(token == 2 - drops);
    drops++;
    if (token == 2) fr_trap("nested cleanup");
}

static void lock_mutex(void) {
    fr_mutex_t *m = fr_handle_pin(mutex, FR_HANDLE_MUTEX);
    assert(m);
    fr_mutex_lock(m);
}

static fr_coro_status_t crash(fr_coro_t *c, void *state) {
    (void)c; (void)state;
    fr_cleanup_t a, b, removed;
    fr_cleanup_push(&a, release, 1);
    fr_cleanup_push(&removed, release, 3);
    fr_cleanup_push(&b, release, 2);
    fr_cleanup_remove(&removed);
    lock_mutex();
    fr_trap("worker");
}

static fr_coro_status_t suspend(fr_coro_t *c, void *state) {
    (void)state;
    lock_mutex();
    fr_coro_inline_yield(c, 1);
    abort();
}

static fr_coro_status_t finish(fr_coro_t *c, void *state) {
    (void)c; (void)state;
    finished++;
    return FR_CORO_DONE;
}

static void handler(fr_process_t *p, const fr_msg_t *msg) {
    (void)p;
    assert(msg->value == 1 && fr_arena_tls());
    messages++;
    fr_trap("handler");
}

static void initial(fr_process_t *p) {
    assert(!fr_coro_current());
    first_arena = fr_arena_tls();
    assert(first_arena && fr_coro_spawn(p, finish, NULL, 0));
    fr_trap("initial");
}

static void dynamic(fr_process_t *p) {
    assert(fr_coro_process(fr_coro_current()) == p);
    assert(fr_arena_tls() && fr_arena_tls() != first_arena);
    initialized++;
    fr_trap("dynamic");
}

static void exercise(int workers) {
    drops = messages = finished = initialized = 0;
    fr_mutex_t *m = fr_mutex_create();
    mutex = fr_handle_new(FR_HANDLE_MUTEX, m, NULL);
    fr_scheduler_t *s = fr_scheduler_create(workers);
    fr_process_t *sup = fr_supervisor_create("parent", FR_RESTART_PROCESS);
    fr_process_t *children[5];
    assert(mutex && s && sup);
    fr_scheduler_add_process(s, sup);
    for (int i = 0; i < 5; ++i) {
        children[i] = fr_process_create("child");
        assert(children[i]);
        fr_supervisor_add_child(sup, children[i]);
        if (i == 2) fr_process_set_message_handler(children[i], handler);
        fr_scheduler_add_process(s, children[i]);
    }
    assert(fr_coro_spawn(children[0], crash, NULL, 0));
    assert(fr_coro_spawn(children[1], suspend, NULL, 0));
    assert(fr_send(children[2], 0, 1, malloc(1), 1));
    assert(fr_send(children[2], 0, 2, NULL, 0));
    int64_t held = fr_process_handle(sup);
    assert(fr_process_pin(held) == sup);
    fr_process_init(children[3], initial);
    assert(fr_handle_held(held, 0) == sup);
    fr_process_unpin(held);
    assert(fr_process_schedule_init(children[4], dynamic) == 0);
    fr_process_t *sibling = fr_process_create("sibling");
    assert(sibling && fr_coro_spawn(sibling, finish, NULL, 0));
    fr_scheduler_add_process(s, sibling);
    fr_scheduler_run(s);
    for (int i = 0; i < 5; ++i) assert(fr_process_failed(children[i]));
    assert(!fr_process_failed(sibling));
    assert(drops == 2 && messages == 1 && finished == 1 && initialized == 1);
    fr_mutex_lock(m);
    fr_mutex_unlock(m);
    assert(fr_handle_retire_wait(mutex) == 0);
    fr_mutex_destroy(m);
    fr_scheduler_destroy(s);
}

static void job(void *arg) { (void)arg; fr_trap("unmanaged"); }
static void *thread_job(void *arg) { job(arg); return NULL; }
static int64_t indexed(int64_t i, int64_t n) { (void)i; (void)n; fr_trap("unmanaged"); }

static fr_coro_status_t launch(fr_coro_t *c, void *state) {
    (void)state;
    switch (fr_process_name(fr_coro_process(c))[0]) {
    case 'p': assert(!fr_sched_pool_submit(fr_scheduler_global(), job, NULL)); break;
    case 'i': fr_sched_pool_spawn_indexed(indexed, 1); break;
    case 't': {
        fr_thread_t *t;
        assert(!fr_thread_start(&t, thread_job, NULL));
        fr_thread_join(t);
        break;
    }
    default: fr_trap("unmanaged");
    }
    return FR_CORO_DONE;
}

int main(int argc, char **argv) {
    if (argc == 2) {
        fr_scheduler_t *s = fr_scheduler_create(1);
        fr_process_t *p = fr_process_create(argv[1]);
        fr_process_t *sup = fr_supervisor_create("parent", FR_RESTART_PROCESS);
        assert(s && p && sup);
        if (argv[1][0] != 'u') fr_supervisor_add_child(sup, p);
        fr_scheduler_add_process(s, sup);
        fr_scheduler_add_process(s, p);
        assert(fr_coro_spawn(p, launch, NULL, 0));
        fr_scheduler_run(s);
        fr_scheduler_destroy(s);
        return 0;
    }
    const char *cases[] = {"pool", "indexed", "thread", "unsupervised"};
    for (int i = 0; i < 4; ++i) {
        int fd[2], status;
        assert(pipe(fd) == 0);
        pid_t pid = fork();
        assert(pid >= 0);
        if (!pid) {
            close(fd[0]);
            assert(dup2(fd[1], STDERR_FILENO) >= 0);
            close(fd[1]);
            execl(argv[0], argv[0], cases[i], (char *)NULL);
            _exit(127);
        }
        close(fd[1]);
        char output[128] = {0};
        ssize_t bytes = read(fd[0], output, sizeof(output));
        assert(bytes == 10 && !memcmp(output, "unmanaged\n", 10));
        assert(read(fd[0], output, sizeof(output)) == 0);
        close(fd[0]);
        assert(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 1);
    }
    for (int workers = 1; workers <= 4; workers *= 2) exercise(workers);
    return 0;
}
