# Ending the runtime

A thread's runtime ends when its root future returns. Tasks it spawned may still be running then: `shutdown_grace` says how long they may take to finish.

```rust
use std::time::Duration;
use slopio::{RuntimeOptions, Topology};

let options = RuntimeOptions {
    shutdown_grace: Duration::from_secs(10),
    ..Default::default()
};
topology.per_core::<Rings, _, _>(options, serve);
```

`main_thread_with_options` takes the same options. The default is zero: tasks are not waited for. An hour is the maximum.

## What happens, in order

1. **The root future returns.** Often because `SIGTERM` or `SIGINT` raised the shutdown flag, which ends its accept loop.
2. **The grace period.** The shutdown flag goes up if it was not already, so accept loops in other tasks end too. The remaining tasks run normally. The period is over as soon as none is left to wait for, or when `shutdown_grace` has passed.
3. **What is left is dropped.** Each remaining task's future is dropped, its destructors run, and its operations are [cancelled](cancellation.md). The runtime waits for the kernel to confirm, for a second at most: a zero-copy send to a peer that stopped reading can take minutes to let go of its buffer, which is then leaked.

## What is waited for

A task is waited for while it can run, or while it waits on an operation, a timer or a peer's reply. A task waiting for a signal or for the next peer message is not: such a handler has no end of its own.

- **An idle connection takes the whole period.** A task waiting for the next request on a keep-alive connection looks like any other read. Check `shutdown_requested()` between requests, and bound that wait with a `timeout`.
- **So does a long sleep.** `repeat` and `retry` see the flag at their next turn; the sleep in progress is not cut short.
- **A task waiting on a channel** is waited for only through the task it waits for.
- **Threads end separately.** Each has its own grace period, and one that is done no longer answers its peers' requests.

## What is not freed

A task waiting on something that no other task, timer or operation will ever wake, such as a channel whose sender it holds itself, cannot be reached. It is leaked, and its destructors do not run.
