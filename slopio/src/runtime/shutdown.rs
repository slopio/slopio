//! Letting the tasks still running finish once the root future is over.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::{Poll, Waker};
use std::time::Duration;

use crate::io_driver::IO_DRIVER;
use crate::runtime::time::Sleep;
use crate::runtime::{TASK_LIST, TIME_DRIVER};

/// Runs `root`, then gives the tasks still working up to `grace` to finish.
///
/// What [`RuntimeOptions::shutdown_grace`](super::RuntimeOptions) applies to a
/// thread's root future. Once `root` is over the shutdown flag goes up, which
/// ends accept loops, and the output is returned as soon as no task is left to
/// wait for, or when `grace` has passed. A zero `grace` changes nothing.
///
/// A task is waited for while it can run, or waits on an operation, a timer or
/// a peer's reply. One that waits for a signal or for the next peer message has
/// nothing to finish, and is not. Nor is one that waits on a channel, except
/// through whichever task it waits for.
pub async fn with_grace<F: Future>(grace: Duration, root: F) -> F::Output {
    let output = root.await;
    if grace.is_zero() {
        return output;
    }
    IO_DRIVER.with(|d| d.request_shutdown());
    let mut limit = pin!(Sleep::during(grace));
    // The scheduler polls the root on every pass: no waker to register.
    poll_fn(|cx| {
        if limit.as_mut().poll(cx).is_ready() || !work_left(cx.waker()) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    output
}

/// Whether a task can run, or waits on something that ends. `root` is this
/// future's own waker, which its limit leaves among the timers.
fn work_left(root: &Waker) -> bool {
    let counts = |waker: &Waker| !waker.will_wake(root) && !exports_telemetry(waker);
    TASK_LIST.with(|t| !t.is_empty())
        || IO_DRIVER.with(|d| d.op_wakers().any(counts))
        || TIME_DRIVER.with(|d| d.wakers().any(counts))
}

/// The span exporter runs until the root is over: waiting for it would never end.
#[cfg(feature = "tracing")]
fn exports_telemetry(waker: &Waker) -> bool {
    crate::tracing::is_exporter(waker)
}

#[cfg(not(feature = "tracing"))]
fn exports_telemetry(_: &Waker) -> bool {
    false
}
