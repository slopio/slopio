//! `SIGTERM` on a real kernel, on workers that do not listen for signals: each
//! one's accept loop, in a task of its own, ends and the topology returns.
//!
//! No test harness, for the reason given in `os_signals_test.rs`, and a binary
//! apart from it: the process gets one topology and one `SIGTERM`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

use slopio::net::MultiAccept;
use slopio::runtime::select::{SelectResult, select};
use slopio::runtime::time::Sleep;
use slopio::streams::StreamExt;
use slopio::{RuntimeOptions, Threads, Topology, spawn};

const WORKERS: usize = 2;
const TIMEOUT: Duration = Duration::from_secs(5);

fn main() {
    let ended = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Barrier::new(WORKERS));

    let mut topology = Topology::new();
    let e = ended.clone();
    topology.group::<(), _, _>(
        Threads::Auto(WORKERS),
        RuntimeOptions::default(),
        move |ctx| {
            let ended = e.clone();
            let started = started.clone();
            async move {
                let server = spawn(async {
                    let mut listener = MultiAccept::new(0).expect("bind");
                    while let Some(conn) = listener.next().await {
                        drop(conn);
                    }
                });
                started.wait();
                if ctx.thread_id == 0 {
                    // Long enough for both loops to be parked on their accept.
                    Sleep::during(Duration::from_millis(100)).await;
                    let rc = unsafe { libc::kill(libc::getpid(), libc::SIGTERM) };
                    assert_eq!(rc, 0, "kill: {}", std::io::Error::last_os_error());
                }
                if let SelectResult::First(()) = select(server, Sleep::during(TIMEOUT)).await {
                    ended.fetch_add(1, Ordering::AcqRel);
                }
            }
        },
    );
    topology.run();

    assert_eq!(ended.load(Ordering::Acquire), WORKERS);
    println!("os_shutdown_test: ok");
}
