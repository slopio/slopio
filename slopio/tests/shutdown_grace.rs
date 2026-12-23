//! What happens to the tasks still running once the root future is over: they
//! get a grace period, and those that outlast it are cancelled.

use std::cell::Cell;
use std::future::Future;
use std::rc::Rc;
use std::time::Duration;

use slopio::deterministic_testing::{FakeRing, FakeRingHandle, ReadEvent, simulated_socket};
use slopio::io_driver::operations::sockets::multi_accept::MultiAccept;
use slopio::io_driver::operations::sockets::recv::socket_recv;
use slopio::runtime::shutdown::with_grace;
use slopio::runtime::signals::signals;
use slopio::runtime::time::Sleep;
use slopio::runtime::{RuntimeInner, spawn, yield_now};
use slopio::streams::StreamExt;

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

/// Runs `root` with a grace period, and says how long the whole took.
fn run(
    (fake, handle): (FakeRing, FakeRingHandle),
    grace: Duration,
    root: impl Future<Output = ()>,
) -> Duration {
    let clock = handle.clock().unwrap();
    RuntimeInner::simulated(fake).block_on::<(), _>(with_grace(grace, root), |run| run());
    clock.elapsed()
}

fn ring() -> (FakeRing, FakeRingHandle) {
    FakeRing::builder().virtual_time().build()
}

/// Whether the elapsed time is `expected`, give or take the 10 ms of a tick.
fn about(elapsed: Duration, expected: Duration) -> bool {
    elapsed >= expected && elapsed <= expected + Duration::from_millis(20)
}

#[test]
fn a_request_in_flight_finishes_within_the_grace_period() {
    let (fake, handle) = ring();
    let socket = simulated_socket();
    handle.on_read(socket.fd(), ReadEvent::data(b"late").after(secs(2)));
    let served = Rc::new(Cell::new(0));
    let seen = served.clone();

    let elapsed = run((fake, handle), secs(10), async move {
        spawn(async move {
            let (n, _buf) = socket_recv(&socket, vec![0u8; 16]).await;
            // Still running after the read: another wait, then the end.
            Sleep::during(secs(1)).await;
            seen.set(n.unwrap());
        });
        yield_now().await;
    });

    assert_eq!(served.get(), 4);
    assert!(about(elapsed, secs(3)), "waited {elapsed:?}");
}

#[test]
fn a_task_that_outlasts_the_grace_period_is_cancelled() {
    let finished = Rc::new(Cell::new(false));
    let f = finished.clone();
    let elapsed = run(ring(), secs(2), async move {
        spawn(async move {
            Sleep::during(secs(60)).await;
            f.set(true);
        });
    });
    assert!(!finished.get());
    assert!(about(elapsed, secs(2)), "waited {elapsed:?}");
}

#[test]
fn a_task_that_never_sleeps_does_not_outlast_the_grace_period() {
    let (fake, handle) = ring();
    let clock = handle.clock().unwrap();
    let elapsed = run((fake, handle), secs(2), async move {
        spawn(async move {
            loop {
                clock.advance(Duration::from_millis(100));
                yield_now().await;
            }
        });
    });
    assert!(elapsed < secs(3), "waited {elapsed:?}");
}

#[test]
fn without_a_grace_period_nothing_is_waited_for() {
    let elapsed = run(ring(), Duration::ZERO, async {
        spawn(Sleep::during(secs(60)));
        yield_now().await;
    });
    assert_eq!(elapsed, Duration::ZERO);
}

#[test]
fn with_no_task_left_the_runtime_ends_at_once() {
    let elapsed = run(ring(), secs(10), async {
        spawn(async {}).await;
    });
    assert_eq!(elapsed, Duration::ZERO);
}

/// The end of the root raises the shutdown flag, which ends the accept loop;
/// the signal handler waits for work that may never come.
#[test]
fn an_accept_loop_and_a_signal_handler_do_not_hold_the_runtime() {
    let elapsed = run(ring(), secs(10), async {
        spawn(async {
            let mut listener = MultiAccept::new(0).expect("bind");
            while let Some(conn) = listener.next().await {
                drop(conn);
            }
        });
        spawn(async {
            let mut signals = signals();
            while signals.next().await.is_some() {}
        });
        Sleep::during(secs(1)).await;
    });
    assert!(about(elapsed, secs(1)), "waited {elapsed:?}");
}
