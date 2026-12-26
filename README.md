# Forge runtime

Independent native C library extracted from [Forge](https://github.com/forge-language/forge)
commit `725aefb`. Apache-2.0; bundled third-party files keep their original notices.

```sh
cmake -S . -B build
cmake --build build -j2
ctest --test-dir build --output-on-failure
cmake --install build --prefix "$PWD/build/install"
```

Consume an installed package with `find_package(ForgeRuntime CONFIG REQUIRED)` and
link `ForgeRuntime::runtime`. Headers install under `include/` and archives under `lib/`.

The runtime owns arenas, ownership, scheduler, work queues, event loops and platform
primitives. It has no dependency on the standard library. `src/work_queue.h` is
an internal header and is deliberately excluded from the public SDK.

The native fallback arena starts with a 64 KiB block per thread, or per fiber
on Windows. Its first overflow reserves a 4 MiB block, or an 8 MiB block for
a request larger than 4 MiB. Larger requests can grow the block to fit. Later
blocks use geometric growth. Reset retains the blocks and clears those used
since the last reset. Coroutine and callback scratch start at 4 KiB.

Windows socket waits use `WSAPoll`. The registration table grows on demand
and reuses removed slots. Polling takes a snapshot so workers can register,
delete and rearm sockets during a wait. One-shot delivery retires the matching
registration before invoking its callback. Pending waits refresh their snapshot
within 50 ms to observe newly registered sockets. The public event API uses
nonnegative `int` descriptors. The scheduler rejects wider socket values.

On Linux, an automatic scheduler (`worker_count == 0`) sizes its pool from the
creating thread's current CPU affinity. Workers inherit the starting thread's
mask, including sparse CPU IDs; the runtime imposes no implicit per-worker pin.
Explicit positive worker counts still permit oversubscription. Creation and
start may occur under different masks, and later mask/hotplug changes do not
resize an existing pool. CPU affinity is not a bandwidth quota or an exclusive
CPU reservation.

`fr_platform_cpu_count()` retains its online-CPU meaning.
`fr_platform_available_cpu_count()` is the separate sizing snapshot. Linux
probes larger masks on EINVAL, bounded at 1 MiB; allocation, probe, empty-mask or
size-limit failure falls back to the online count and may overprovision. Other
platforms retain their existing online-count fallback. The explicit
`fr_thread_pin_cpu()` helper now works on Linux for absolute IDs below
`CPU_SETSIZE`; invalid inputs, OS rejection and unsupported targets are no-ops.
It may replace an inherited taskset mask and returns no success status. Query
the OS when placement must be verified.

Native pool depth is an exact queued-only observation under the scheduler lock;
claimed callbacks remain in the separate pending-work completion count. A first
multi-worker depth query initializes an execution ledger from the protected queue
inventory, including already claimed work. Later queries use that ledger. Pools
that never query depth keep tracking disabled, and single-worker pools count
their one queue directly. Stop/restart retains queued work and the ledger.
A depth check followed by submission does not reserve capacity across callers.

Scheduler/process factories return NULL if a required allocation, native mutex
or condition initialization, or event-loop creation fails. Partial construction
is cleaned before return; failed scheduler creation preserves the existing arena
provider and global scheduler. A successful scheduler has valid private queue
locks. Callers must check factory results before use. Supervisor child registration
borrows children and requires exclusive configuration; failed list growth leaves
the old pointer and count intact. Its void API cannot report that failure.

A trap in a registered child stops that child only. `fr_process_set_restart` also
lets its supervisor recover it: once nothing of the stopped processes runs, their
coroutines and arenas are freed and the initializer runs again on a worker. The
process handle and queued messages survive. Running code stops at `fr_stop_point`,
a trap or a suspension, so a blocking C call delays the restart until it returns.
More than 5 restarts in 10 seconds stop the supervisor's children for good and set
`fr_scheduler_failed`. A child without `fr_process_set_restart` stays stopped. A
send to a process that stopped for good returns `FR_SEND_DEAD`.

`fr_coro_start` gives the coroutine to the runtime, which frees it with its state
and arena when it finishes. `fr_coro_spawn` keeps all three until the process is
destroyed or restarted, so a C caller can still read the state. In both cases
memory is freed only while no thread is inside the event loop, which returns raw
coroutine pointers; poll through `fr_event_poll` for that reason. A thread that
stays in a long poll delays the release until it returns.

The scheduler inspects its private queue heads/counts while holding the owner
mutex and skips empty pop/steal operations. All publication and claim paths share
that mutex; owned queue operations omit the redundant private queue lock.
Standalone queues retain their own locking API. A shared inline core takes a
literal lock policy, with owned entry points in a separate archive object.
Queue mutexes are still constructed, checked and destroyed. Selection order,
callback boundaries and reduction budgets are unchanged. A live
parked coroutine does not imply queued coroutine work. Debug builds independently
check queue inventory against runnable/live counts; Release adds no readiness
counter, scheduler field or per-job allocation.

Owned queue APIs are private, non-installed interfaces. Every access, including
count/cache reads, requires the same external owner guard or exclusive quiescent
ownership; mixing in standalone access outside that guard is invalid. Measured
dispatch gains are workload-specific, with adverse p99 latency in some blocked
multi-worker samples; see the sibling forge-benchmarks report
`docs/compiler/queue-owner-2026-10-16.md` for both paired batches and limits.

If coroutine queue publication fails and retires the last active task, completion
waiters are signaled under the same mutex even if no worker received the task.
Mailbox acceptance still denotes transfer to the mailbox, not successful callback
execution; pending mailbox payloads retain their existing owner and cleanup rules.

With `FR_HAS_MESSAGE_HANDLERS`, configure an actor's `fr_message_handler_fn`
with `fr_process_set_message_handler` before attaching it. The scheduler
dispatches one FIFO message at a time per actor, including messages queued
before attachment. An actor with more messages rejoins the tail of the ready
list. A worker alternates handler and ordinary runnable work when both are
available. Explicit receives can claim from the same FIFO. A callback can send
or spawn while it runs. Copy message data that must outlive the callback, as
the runtime releases the payload and resets callback scratch on return.

Registration and ready-list publication allocate no queue nodes. Handler arena
storage is lazy and reused per worker until the worker exits. Empty registered
actors let `fr_scheduler_run` finish. Queued and executing callbacks keep the
drain alive, including work they publish. Synchronize external producers before
requiring a final drain. Stop finishes running callbacks and preserves queued
messages for a subsequent run. If all worker starts fail, the pool retains
the backlog and returns so its owner can retry. Terminal destruction releases
undelivered payloads without dispatching user code.

External start/stop calls serialize on the scheduler lock. A start waits for an
ongoing stop, and stop clears the old global registration before allowing a new
start to publish it again. These blocking lifecycle operations belong to an
external owner; callbacks must not wait for their own workers to stop.

Before terminal destruction, quiesce publication and other lifecycle callers.
Destruction joins workers, then discards pending runtime-owned spawn wrappers
without running user functions. Indexed batches whose publication has finished
are released after their remaining jobs complete or are discarded. Direct-submit
arguments and resources referenced by opaque user handles remain caller-owned.
Cached queue nodes have already transferred their arguments and are never
discarded a second time. This is not automatic lifetime checking for raw pointers
or a general cancellation-result API.
