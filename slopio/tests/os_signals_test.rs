//! OS signals on a real kernel: `sigwait`, MSG_RING, and each worker's stream.
//!
//! No test harness: the topology blocks its signals in the thread that calls
//! `run`, and a signal sent to the process can go to any thread that does not
//! block it. The harness's own threads would not, and the kernel's default for
//! `SIGHUP` ends the process. Here `main` runs the topology, so every thread
//! of the process blocks the set.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

use slopio::runtime::select::{SelectResult, select};
use slopio::runtime::signals::{Signal, signals};
use slopio::runtime::time::Sleep;
use slopio::streams::StreamExt;
use slopio::{RuntimeOptions, Threads, Topology};

const WORKERS: usize = 2;
const TIMEOUT: Duration = Duration::from_secs(5);

fn main() {
    every_worker_gets_each_signal();
    println!("os_signals_test: ok");
}

/// Two `SIGHUP`s, one after the other, then a `SIGTERM`: every worker sees all
/// three, so the signal thread keeps calling `sigwait` and posts to each ring.
fn every_worker_gets_each_signal() {
    let seen: Arc<Mutex<Vec<(usize, Vec<Signal>)>>> = Arc::default();
    // Every worker listens before the first signal is sent.
    let listening = Arc::new(Barrier::new(WORKERS));
    // Each signal is sent once every worker has taken the previous one.
    let taken = Arc::new(AtomicUsize::new(0));

    let mut topology = Topology::new();
    topology.signals(&[Signal::Hup]);
    let s = seen.clone();
    topology.group::<(), _, _>(
        Threads::Auto(WORKERS),
        RuntimeOptions::default(),
        move |ctx| {
            let seen = s.clone();
            let listening = listening.clone();
            let taken = taken.clone();
            async move {
                let mut stream = signals();
                listening.wait();
                let mut got = Vec::new();
                for (round, signal) in [Signal::Hup, Signal::Hup, Signal::Term]
                    .into_iter()
                    .enumerate()
                {
                    if ctx.thread_id == 0 {
                        // Wait for every worker to have taken the previous signal,
                        // or the two `SIGHUP`s could merge into one.
                        while taken.load(Ordering::Acquire) < round * WORKERS {
                            Sleep::during(Duration::from_millis(1)).await;
                        }
                        let rc = unsafe { libc::kill(libc::getpid(), signal.number()) };
                        assert_eq!(rc, 0, "kill: {}", std::io::Error::last_os_error());
                    }
                    match select(stream.next(), Sleep::during(TIMEOUT)).await {
                        SelectResult::First(Some(s)) => got.push(s),
                        _ => break,
                    }
                    taken.fetch_add(1, Ordering::AcqRel);
                }
                seen.lock().unwrap().push((ctx.thread_id, got));
            }
        },
    );
    topology.run();

    let mut seen = seen.lock().unwrap().clone();
    seen.sort_by_key(|(id, _)| *id);
    let expected = vec![Signal::Hup, Signal::Hup, Signal::Term];
    assert_eq!(
        seen,
        (0..WORKERS)
            .map(|id| (id, expected.clone()))
            .collect::<Vec<_>>()
    );
}
