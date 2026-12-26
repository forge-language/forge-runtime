#ifndef FORGE_RUNTIME_H
#define FORGE_RUNTIME_H

#include "forge/arena.h"
#include <stddef.h>
#include <stdint.h>

typedef struct fr_msg fr_msg_t;
typedef struct fr_process fr_process_t;
typedef struct fr_coro fr_coro_t;
typedef struct fr_scheduler fr_scheduler_t;
typedef struct fr_event_loop fr_event_loop_t;

typedef enum {
    FR_CORO_RUNNING = 0,
    FR_CORO_YIELDED,
    FR_CORO_WAITING_RECV,
    FR_CORO_WAITING_IO,
    FR_CORO_DONE,
    FR_CORO_ERROR,
    FR_CORO_WAITING_SLEEP,
    FR_CORO_WAITING_OFFLOAD,
    FR_CORO_WAITING_EXT
} fr_coro_status_t;

#define FR_HAS_CORO_SUSPEND 1

typedef enum {
    FR_RESTART_CORO = 0,
    FR_RESTART_PROCESS,
    FR_RESTART_ALL
} fr_restart_policy_t;

typedef fr_coro_status_t (*fr_coro_fn)(fr_coro_t *coro, void *state);

/* Stack records are valid until normal removal or pre-jump cleanup. */
typedef struct fr_cleanup {
    struct fr_cleanup *previous;
    void (*release)(int64_t);
    int64_t token;
} fr_cleanup_t;
void fr_cleanup_push(fr_cleanup_t *entry, void (*release)(int64_t), int64_t token);
void fr_cleanup_remove(fr_cleanup_t *entry);
#ifdef __cplusplus
[[noreturn]]
#else
_Noreturn
#endif
void fr_trap(const char *message);
/* Ends the running execution, through the same cleanup as a trap, once its
 * process has been told to stop. Generated loops and functions call it in
 * programs with a supervisor. Does nothing outside a supervised process. */
void fr_stop_point(void);

typedef void (*fr_init_fn)(fr_process_t *);
/* Initial declarations run synchronously; dynamic initializers use a worker. */
void fr_process_init(fr_process_t *proc, fr_init_fn init);
int fr_process_schedule_init(fr_process_t *proc, fr_init_fn init);
/* Nonzero after a trap and while a supervisor stops the process. A completed
 * restart clears it. */
int fr_process_failed(fr_process_t *proc);

struct fr_msg {
    int tag;
    int64_t value;
    void *payload;
    size_t payload_size;
    int owns_payload;
    fr_process_t *from;
};

/* worker_count: 0 = auto (Linux caller-affinity CPU count, online fallback),
 * 1 = single-threaded cooperative. Positive counts remain explicit; workers
 * inherit the starting thread's affinity rather than imposing CPU placement. */
/* Construction returns NULL without publishing a partially initialized owner
 * if any required allocation, native primitive or event loop fails. */
fr_scheduler_t *fr_scheduler_create(int worker_count);
/* External-owner lifecycle operations. Keep the scheduler alive through all
 * start/stop/run calls; callbacks must not wait on their own pool's lifecycle.
 * Before destroy, quiesce publication and other lifecycle callers. Destroy
 * discards unclaimed internal spawn wrappers without running user functions;
 * already-published indexed waiters are released when those jobs are discarded.
 * Direct-submit arguments remain caller-owned if their callback never ran. */
void fr_scheduler_destroy(fr_scheduler_t *sched);
/* The first attachment transfers process ownership to the scheduler, which
 * destroys it with its coroutines and queued messages. Later attachments are
 * ignored. An unattached process remains owned by its creator. */
void fr_scheduler_add_process(fr_scheduler_t *sched, fr_process_t *proc);
void fr_scheduler_start(fr_scheduler_t *sched);
void fr_scheduler_stop(fr_scheduler_t *sched);
void fr_scheduler_run(fr_scheduler_t *sched);
/* Nonzero once a supervisor has used up its restarts. */
int fr_scheduler_failed(fr_scheduler_t *sched);
/* Poll through fr_event_poll: polling this loop directly can return a
 * coroutine that has finished or restarted and is already freed. */
fr_event_loop_t *fr_scheduler_event_loop(fr_scheduler_t *sched);
int fr_scheduler_worker_count(fr_scheduler_t *sched);
fr_scheduler_t *fr_scheduler_global(void);
void fr_scheduler_set_global(fr_scheduler_t *sched);

/* Native OS-thread work on the scheduler worker pool (hybrid mode). */
typedef int64_t (*fr_sched_native_fn1_t)(int64_t);
typedef int64_t (*fr_sched_native_fn2_t)(int64_t, int64_t);
int64_t fr_sched_pool_spawn(fr_sched_native_fn1_t fn, int64_t arg);
/* Handle-tracked scheduler pool jobs. Each returns a unique positive handle
 * (> 0), or -1 on failure. Results stay until joined or scheduler teardown.
 * A worker joining a still-queued job runs it inline with isolated contexts. */
int64_t fr_sched_pool_spawn_handle(fr_sched_native_fn1_t fn, int64_t arg);
int fr_sched_pool_join(int64_t handle, int64_t *result_out);
void fr_sched_pool_join_all(void);
void fr_sched_pool_spawn_indexed(fr_sched_native_fn2_t fn, int64_t count);
int fr_sched_pool_available(void);
int fr_sched_pool_submit(fr_scheduler_t *sched, void (*fn)(void *), void *arg);
/* Exact queued-only snapshot at the scheduler lock; excludes running callbacks.
 * Multi-worker accounting initializes on the first query with one queue scan.
 * A depth check followed by submit does not reserve capacity across callers. */
size_t fr_sched_pool_queued(fr_scheduler_t *sched);

/* NULL on incomplete construction; a successful process owns its name, mutex
 * and condition variable. Callers must check before attaching or spawning. */
fr_process_t *fr_process_create(const char *name);
/* Retires the process token, waits for every pin, then frees the process.
 * An attached process belongs to its scheduler: only teardown destroys it. */
void fr_process_destroy(fr_process_t *proc);
/* Opaque generation-checked token (never a pointer). A pinned process stays
 * alive until the same thread unpins it; pin returns NULL once destroyed. */
int64_t fr_process_handle(fr_process_t *proc);
fr_process_t *fr_process_pin(int64_t handle);
void fr_process_unpin(int64_t handle);
fr_scheduler_t *fr_process_scheduler(fr_process_t *proc);
const char *fr_process_name(fr_process_t *proc);
/* Legacy coroutine-handler metadata. Message dispatch uses the API below. */
void fr_process_set_receive_handler(fr_process_t *proc, fr_coro_fn handler, size_t state_size);

#define FR_HAS_MESSAGE_HANDLERS 1
typedef void (*fr_message_handler_fn)(fr_process_t *proc, const fr_msg_t *message);
/* Configure before scheduler attachment. NULL clears the handler. An attached
 * process dispatches queued messages serially in FIFO order, including messages
 * accepted before attachment. Explicit receives compete for the same messages.
 * The callback borrows the message and payload until it returns. Arena scratch
 * also expires on return. The runtime frees the transferred payload exactly once.
 * Callbacks may spawn and send, including to themselves. */
void fr_process_set_message_handler(fr_process_t *proc, fr_message_handler_fn handler);
/* Consumes the flat heap payload even on failure. Called in an actor execution.
 * The immutable argument snapshot belongs to the instance across restarts. */
int64_t fr_process_spawn(const char *name, fr_init_fn init, fr_message_handler_fn handler,
                         void *args, size_t args_size);
const void *fr_process_args(fr_process_t *proc);
void fr_process_stop_handle(int64_t handle);

/* A non-NULL return consumes heap-allocated init_state: positive-sized state
 * is retained until process destruction, and zero-sized input is freed
 * immediately (NULL is allowed). A NULL return leaves ownership with the caller.
 * A non-NULL coroutine may already have a terminal queue-publication error;
 * ownership transfer does not guarantee execution.
 * A restart frees the coroutine and its state. Under FR_RESTART_CORO the state
 * bytes are also copied here and restored in place, so pointers inside the
 * state may refer to the state itself, but must not own other allocations. */
fr_coro_t *fr_coro_spawn(fr_process_t *proc, fr_coro_fn fn, void *init_state, size_t state_size);
/* Like fr_coro_spawn, but the runtime frees the coroutine, its state and its
 * arena once it finishes, so a long-lived process does not collect them. A
 * coroutine that starts another one in its process is kept until that one
 * finishes too, so init_state may refer to the arena of the caller. Returns 0,
 * or -1 with init_state left to the caller. There is no pointer to return: the
 * coroutine can be gone before this call ends. */
int fr_coro_start(fr_process_t *proc, fr_coro_fn fn, void *init_state, size_t state_size);
fr_coro_status_t fr_yield(fr_coro_t *coro);
/* Generated coroutine code may continue through a logical yield in the same
 * worker invocation while its reduction budget remains. Returns nonzero when
 * the coroutine must return to the scheduler. Outside an active worker call,
 * it always requests a return so direct callers retain ordinary yield behavior. */
int fr_coro_inline_yield(fr_coro_t *coro, int next_step);
int fr_coro_id(fr_coro_t *coro);
fr_process_t *fr_coro_process(fr_coro_t *coro);
int fr_coro_step(fr_coro_t *coro);
void fr_coro_set_step(fr_coro_t *coro, int step);
fr_coro_t *fr_coro_current(void);

/* Per-coroutine scratch arena, lazily created on first use and freed with the
 * coroutine: see fr_coro_spawn and fr_coro_start. Unlike fr_arena_tls(), this
 * stays bound to the coroutine across work-stealing moves between worker threads, so a
 * pointer allocated before a yield remains valid (and un-aliased by an
 * unrelated coroutine's fr_str_arena_reset()) after the coroutine resumes
 * on a different OS thread. */
fr_arena_t *fr_coro_get_arena(fr_coro_t *coro);

/* Codes match Forge SendStatus discriminants. All sends consume payload.
 * Keep raw destinations alive; handle sends report DEAD for stale or zero tokens.
 * Both report DEAD for a process that never runs again: it was stopped, its
 * supervisor used up its restarts, or it trapped without fr_process_set_restart.
 * A process that is being restarted accepts messages. */
enum { FR_SEND_DELIVERED = 0, FR_SEND_FULL = 1, FR_SEND_DEAD = 2 };
int fr_send_status(fr_process_t *dst, int tag, int64_t value, void *payload, size_t payload_size);
int fr_send_status_handle(int64_t dst, int tag, int64_t value, void *payload, size_t payload_size);

/* Returns 1 if enqueued, 0 if the mailbox is full or the destination is dead.
 * A heap payload is consumed in either case: the receiver owns an accepted
 * payload; a rejected payload is freed here. The caller must not reuse the
 * payload after sending, including when delivery fails. */
/* The caller guarantees dst is not destroyed concurrently. */
int fr_send(fr_process_t *dst, int tag, int64_t value, void *payload, size_t payload_size);
/* Safe against concurrent destroy: a stale or zero token returns 0. Both
 * forms consume the payload whatever the outcome. */
int fr_send_handle(int64_t dst, int tag, int64_t value, void *payload, size_t payload_size);
int fr_try_recv(fr_process_t *self, fr_msg_t *out);
/* Configure before starting workers. NULL restores monotonic milliseconds. */
void fr_scheduler_set_clock(fr_scheduler_t *sched, int64_t (*clock_ms)(void));
/* Positive tag. Negative timeout waits indefinitely. Returns 1 for delivery,
 * 0 to suspend with FR_CORO_WAITING_RECV, -1 for timeout. */
int fr_coro_recv_tag(fr_coro_t *coro, int tag, int64_t timeout_ms, fr_msg_t *out);
/* Coroutine sleep on the scheduler timer list (uses the configured clock).
 * Returns 1 when elapsed (or ms <= 0), 0 to suspend with FR_CORO_WAITING_SLEEP. */
int fr_coro_sleep_ms(fr_coro_t *coro, int64_t ms);

/* Bounded 16-thread offload pool for blocking calls from coroutines.
 * Queue-at-capacity suspends the coroutine rather than dropping the job. */
typedef void (*fr_offload_fn)(void *arg);
typedef void (*fr_offload_cleanup_fn)(void *arg);
int fr_coro_offload_poll(fr_coro_t *coro, void **arg_out, int *pending_out);
/* Returns 1 if a slot is reserved, 0 if full (coro parked), -1 on failure. */
int fr_coro_offload_reserve(fr_coro_t *coro);
void fr_coro_offload_cancel_reserve(fr_coro_t *coro);
int fr_coro_offload_submit(fr_coro_t *coro, fr_offload_fn fn, void *arg,
                           fr_offload_cleanup_fn cleanup);

/* External wakeup suspension (used by per-server accept threads).
 * drop_fn runs outside scheduler locks on take (taken=1) or teardown/cancel
 * (taken=0; delivered=1 if value had already arrived before teardown). */
typedef void (*fr_coro_ext_drop_fn)(void *arg, int taken, int delivered, int64_t value);
uint64_t fr_coro_ext_begin(fr_coro_t *coro, fr_coro_ext_drop_fn drop_fn, void *drop_arg);
int fr_coro_ext_complete(int64_t proc_handle, fr_coro_t *coro, uint64_t ticket, int64_t value);
int fr_coro_ext_poll(fr_coro_t *coro, int64_t *out, int *waiting_out);
int fr_recv(fr_process_t *self, fr_msg_t *out);
void fr_msg_free_payload(fr_msg_t *msg);

/* await I/O in coroutine — returns 0 until ready, then 1 */
int64_t fr_await_fd(fr_coro_t *coro, int64_t fd, uint32_t events);

fr_process_t *fr_supervisor_create(const char *name, fr_restart_policy_t policy);
/* Best-effort borrowed child registration. Growth failure leaves the previous
 * list unchanged; child ownership is not transferred. A child keeps its first
 * supervisor. Configuration requires caller-exclusive access. Registration alone
 * contains a trap to the child, which then stays stopped. */
void fr_supervisor_add_child(fr_process_t *supervisor, fr_process_t *child);
/* Lets the child's supervisor recover it. Call after fr_supervisor_add_child
 * and before the first fr_process_init or fr_coro_spawn. A restart waits until
 * nothing of the stopped processes runs, frees their coroutines and arenas, then
 * calls init (which may be NULL) on a worker. The process, its handle and its
 * queued messages survive; the message being handled does not.
 * FR_RESTART_CORO restarts a trapped coroutine alone, and acts as
 * FR_RESTART_PROCESS for a trap in init or a message handler. FR_RESTART_ALL
 * restarts all registered children in registration order. A supervisor performs
 * up to 5 restarts in 10 seconds; the next trap stops its children for good and
 * sets fr_scheduler_failed. Every trap and every restart prints a line on stderr. */
void fr_process_set_restart(fr_process_t *proc, fr_init_fn init);

int fr_event_poll(fr_scheduler_t *sched, int timeout_ms);
int64_t fr_event_add_read(fr_scheduler_t *sched, int64_t fd);

#endif
