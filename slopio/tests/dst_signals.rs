//! Signals on a simulated ring, through the path production takes.
//!
//! In production the topology blocks its signal set in every thread, and the
//! signal thread takes each signal with `sigwait` and posts it to every
//! worker's ring as a MSG_RING completion carrying the signal number. The
//! simulator posts that same completion; from there on everything is the
//! runtime's real code: the signal inbox, the `Signals` stream, and the
//! default that turns `SIGTERM` and `SIGINT` into the shutdown flag.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use slopio::deterministic_testing::{Event, FakeRing, FakeRingHandle, ReadEvent, simulated_socket};
use slopio::io_driver::operations::sockets::multi_accept::MultiAccept;
use slopio::io_driver::operations::sockets::multi_recv::MultiRecv;
use slopio::runtime::repeat::repeat;
use slopio::runtime::select::{SelectResult, select};
use slopio::runtime::signals::{Signal, request_shutdown, signals};
use slopio::runtime::time::Sleep;
use slopio::runtime::{RuntimeInner, spawn};
use slopio::streams::StreamExt;

slopio::define_buf_ring!(SignalRing, bgid = 0, buffer_size = 64, ring_size = 4);

fn ring(seed: u64) -> (FakeRing, FakeRingHandle) {
    ring_taking(seed, &[])
}

/// A ring whose topology also takes `extra`.
fn ring_taking(seed: u64, extra: &[Signal]) -> (FakeRing, FakeRingHandle) {
    FakeRing::builder()
        .seed(seed)
        .virtual_time()
        .journal()
        .signals(extra)
        .build()
}

fn run<F: Future>(fake: FakeRing, f: F) -> F::Output {
    RuntimeInner::simulated(fake).block_on::<(), _>(f, |run| run())
}

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// `repeat` ticking once a second until it sees the shutdown flag; returns the
/// number of ticks and when it stopped.
async fn ticks_until_shutdown(
    clock: Rc<slopio::deterministic_testing::VirtualClock>,
) -> (u32, Duration) {
    let ticks = Rc::new(Cell::new(0));
    let t = ticks.clone();
    repeat(secs(1), move || {
        t.set(t.get() + 1);
        async {}
    })
    .await;
    (ticks.get(), clock.elapsed())
}

/// The signals the journal saw posted, with when.
fn posted(handle: &FakeRingHandle) -> Vec<(Duration, Signal)> {
    handle
        .journal()
        .unwrap()
        .into_iter()
        .filter_map(|e| match e.event {
            Event::Signal { signal } => Some((e.at, signal)),
            _ => None,
        })
        .collect()
}

// --- The default, with no `Signals` stream ---

#[test]
fn sigterm_stops_repeat_at_its_next_check() {
    let (fake, handle) = ring(0);
    let clock = handle.clock().unwrap();
    handle.signal_after(Signal::Term, ms(4500));

    let (ticks, stopped_at) = run(fake, ticks_until_shutdown(clock));

    // Ticks at 0..=4 s; the flag goes up at 4.5 s and the loop sees it at its
    // next check, at 5 s.
    assert_eq!((ticks, stopped_at), (5, secs(5)));
    assert_eq!(handle.scenario_remaining(), 0);
}

#[test]
fn sigint_is_the_same_as_sigterm() {
    let (fake, handle) = ring(0);
    let clock = handle.clock().unwrap();
    handle.signal_after(Signal::Int, ms(2500));

    let (ticks, stopped_at) = run(fake, ticks_until_shutdown(clock));

    assert_eq!((ticks, stopped_at), (3, secs(3)));
}

/// With nobody listening, a `SIGHUP` the topology takes is dropped: the
/// process neither dies nor stops.
#[test]
fn an_unhandled_sighup_changes_nothing() {
    let (fake, handle) = ring_taking(0, &[Signal::Hup]);
    let clock = handle.clock().unwrap();
    handle.signal_after(Signal::Hup, ms(1500));
    handle.signal_after(Signal::Term, ms(3500));

    let (ticks, stopped_at) = run(fake, ticks_until_shutdown(clock));

    assert_eq!((ticks, stopped_at), (4, secs(4)));
    assert_eq!(
        posted(&handle),
        [(ms(1500), Signal::Hup), (ms(3500), Signal::Term)]
    );
}

// --- A `Signals` stream ---

/// The signal thread loops: every signal reaches the stream, in order.
#[test]
fn the_stream_gets_every_signal_in_order() {
    let (fake, handle) = ring_taking(0, &[Signal::Hup, Signal::Usr1]);
    let clock = handle.clock().unwrap();
    handle.signal_after(Signal::Hup, secs(1));
    handle.signal_after(Signal::Usr1, secs(2));
    handle.signal_after(Signal::Hup, secs(3));
    handle.signal_after(Signal::Term, secs(4));

    let seen = run(fake, async move {
        let mut signals = signals();
        let mut seen = Vec::new();
        while let Some(signal) = signals.next().await {
            seen.push((clock.elapsed(), signal));
            if signal == Signal::Term {
                break;
            }
        }
        seen
    });

    assert_eq!(
        seen,
        [
            (secs(1), Signal::Hup),
            (secs(2), Signal::Usr1),
            (secs(3), Signal::Hup),
            (secs(4), Signal::Term),
        ]
    );
    assert_eq!(handle.scenario_remaining(), 0);
}

/// A signal that arrives again before the stream yielded it is yielded once,
/// as the kernel does with a signal already pending.
#[test]
fn a_burst_of_one_signal_is_yielded_once() {
    let (fake, handle) = ring_taking(0, &[Signal::Hup]);
    for _ in 0..3 {
        handle.signal_after(Signal::Hup, secs(1));
    }

    let seen = run(fake, async move {
        let mut signals = signals();
        // Busy past the burst, then read what queued up.
        Sleep::during(secs(2)).await;
        let mut seen = vec![signals.next().await.unwrap()];
        if let SelectResult::First(Some(s)) = select(signals.next(), Sleep::during(ms(1))).await {
            seen.push(s);
        }
        seen
    });

    assert_eq!(seen, [Signal::Hup]);
    assert_eq!(posted(&handle).len(), 3);
}

/// Once a worker listens, the runtime takes no action of its own on
/// `SIGTERM`: the handler decides, and `request_shutdown` is the default.
#[test]
fn a_stream_takes_sigterm_over_from_the_default() {
    let (fake, handle) = ring(0);
    let clock = handle.clock().unwrap();
    handle.signal_after(Signal::Term, ms(1500));

    let (ticks, stopped_at) = run(fake, async move {
        // Dropping the handle detaches the task.
        drop(spawn(async {
            let mut signals = signals();
            let first = signals.next().await;
            assert_eq!(first, Some(Signal::Term));
            // Finish something first, then stop.
            Sleep::during(secs(2)).await;
            request_shutdown();
        }));
        ticks_until_shutdown(clock).await
    });

    // The flag goes up at 3.5 s, not 1.5 s: ticks at 0..=3 s, seen at 4 s.
    assert_eq!((ticks, stopped_at), (4, secs(4)));
}

/// Dropping the stream gives the default back.
#[test]
fn dropping_the_stream_restores_the_default() {
    let (fake, handle) = ring_taking(0, &[Signal::Hup]);
    let clock = handle.clock().unwrap();
    handle.signal_after(Signal::Hup, ms(500));
    handle.signal_after(Signal::Term, ms(2700));

    let (ticks, stopped_at) = run(fake, async move {
        let mut signals = signals();
        assert_eq!(signals.next().await, Some(Signal::Hup));
        drop(signals);
        ticks_until_shutdown(clock).await
    });

    // Ticks at 0.5, 1.5 and 2.5 s; the flag goes up at 2.7 s and is seen at
    // 3.5 s.
    assert_eq!((ticks, stopped_at), (3, ms(3500)));
}

#[test]
#[should_panic(expected = "single consumer")]
fn a_second_stream_on_one_worker_panics() {
    let (fake, _handle) = ring(0);
    run(fake, async {
        let _first = signals();
        let _second = signals();
    });
}

/// The shape of a config reload: a task that reloads on every `SIGHUP` and
/// stops on `SIGTERM`.
#[test]
fn a_reload_task_bumps_its_generation_on_each_sighup() {
    let (fake, handle) = ring_taking(0, &[Signal::Hup]);
    let clock = handle.clock().unwrap();
    handle.signal_after(Signal::Hup, secs(1));
    handle.signal_after(Signal::Hup, secs(5));
    handle.signal_after(Signal::Term, secs(9));

    let reloads = run(fake, async move {
        let mut reloads = Vec::new();
        let mut generation = 0;
        let mut signals = signals();
        while let Some(signal) = signals.next().await {
            match signal {
                Signal::Hup => {
                    // Loading the new config takes a while.
                    Sleep::during(secs(2)).await;
                    generation += 1;
                    reloads.push((clock.elapsed(), generation));
                }
                _ => break,
            }
        }
        reloads
    });

    assert_eq!(reloads, [(secs(3), 1), (secs(7), 2)]);
}

// --- Loops that watch the shutdown flag ---

/// The accept loop in the root future: the root is polled on every pass, so
/// the stream sees the flag right after the signal, cancels its multishot and
/// ends.
#[test]
fn an_accept_loop_in_the_root_ends_on_sigterm() {
    let (fake, handle) = ring(0);
    let clock = handle.clock().unwrap();
    handle.signal_after(Signal::Term, secs(2));

    let ended_at = run(fake, async move {
        let mut listener = MultiAccept::new(0).expect("bind");
        while let Some(conn) = listener.next().await {
            drop(conn);
        }
        clock.elapsed()
    });

    assert_eq!(ended_at, secs(2));
}

/// An accept loop in a task of its own, and when it ended, if within 10 s.
async fn spawned_accept_loop_ends_at(
    clock: Rc<slopio::deterministic_testing::VirtualClock>,
) -> Option<Duration> {
    let server = spawn(async move {
        let mut listener = MultiAccept::new(0).expect("bind");
        while let Some(conn) = listener.next().await {
            drop(conn);
        }
        clock.elapsed()
    });
    match select(server, Sleep::during(secs(10))).await {
        SelectResult::First(ended_at) => Some(ended_at),
        SelectResult::Second(()) => None,
    }
}

/// The same loop in a spawned task, which nothing polls while it waits for a
/// connection: the flag has to wake it.
#[test]
fn an_accept_loop_in_a_spawned_task_ends_on_sigterm() {
    let (fake, handle) = ring(0);
    let clock = handle.clock().unwrap();
    handle.signal_after(Signal::Term, secs(2));

    let ended_at = run(fake, spawned_accept_loop_ends_at(clock));

    assert_eq!(ended_at, Some(secs(2)));
}

/// A handler that asks for the shutdown itself wakes the loop just the same.
#[test]
fn request_shutdown_ends_an_accept_loop_in_a_spawned_task() {
    let (fake, handle) = ring(0);
    let clock = handle.clock().unwrap();

    let ended_at = run(fake, async move {
        drop(spawn(async {
            Sleep::during(secs(3)).await;
            request_shutdown();
        }));
        spawned_accept_loop_ends_at(clock).await
    });

    assert_eq!(ended_at, Some(secs(3)));
}

/// The flag wakes the receives too, which do not watch it: one parked when it
/// goes up still gets what the peer sends later, so a connection can finish.
#[test]
fn a_parked_receive_outlives_sigterm() {
    let (fake, handle) = ring(0);
    let clock = handle.clock().unwrap();
    let socket = simulated_socket();
    handle.signal_after(Signal::Term, secs(1));
    handle.on_multishot_read(
        socket.fd(),
        [
            ReadEvent::data(b"late").after(secs(3)),
            ReadEvent::Eof.into(),
        ],
    );

    let (got, at, end) = RuntimeInner::simulated(fake).block_on::<SignalRing, _>(
        async move {
            spawn(async move {
                let mut recv = MultiRecv::<SignalRing>::new(socket);
                let got = recv.next().await.expect("a chunk").expect("no error");
                let at = clock.elapsed();
                let end = recv.next().await.is_none();
                (got.as_ref().to_vec(), at, end)
            })
            .await
        },
        |run| run(),
    );

    assert_eq!((got.as_slice(), at, end), (&b"late"[..], secs(3), true));
    assert_eq!(posted(&handle), [(secs(1), Signal::Term)]);
}

// --- The scenario ---

#[test]
fn a_signal_never_sent_is_still_owed() {
    let (fake, handle) = ring(0);
    handle.signal_after(Signal::Term, secs(10));

    run(fake, Sleep::during(secs(1)));

    assert_eq!(handle.scenario_remaining(), 1);
}

#[test]
fn a_drawn_signal_time_repeats_with_its_seed() {
    fn stopped(seed: u64) -> Duration {
        let (fake, handle) = ring(seed);
        let clock = handle.clock().unwrap();
        handle.signal_between(Signal::Term, secs(1), secs(60));
        run(fake, ticks_until_shutdown(clock)).1
    }

    let first = stopped(7);
    assert_eq!(first, stopped(7));
    assert!((secs(1)..=secs(61)).contains(&first));
    let others: Vec<_> = (0..8).map(stopped).collect();
    assert!(others.iter().any(|d| *d != first), "{others:?}");
}

/// A signal the topology does not take gets the kernel's default action and
/// ends the process; the simulator refuses to pretend otherwise.
#[test]
#[should_panic(expected = "Hup is not taken")]
fn a_signal_the_topology_does_not_take_is_refused() {
    let (_fake, handle) = ring(0);
    handle.signal(Signal::Hup);
}
