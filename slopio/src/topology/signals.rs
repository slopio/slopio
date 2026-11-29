//! Taking the process's signals and forwarding them to every worker.
//!
//! A signal sent to the process goes to any thread that does not block it, and
//! runs the kernel's default action if nobody handles it. So the topology
//! blocks its whole set in the thread that calls [`Topology::run`] before
//! starting any other thread: each thread inherits the mask, and the signals
//! stay pending on the process until the signal thread takes them with
//! `sigwait`. It posts each one to every worker's ring as a MSG_RING
//! completion, which the worker reads from its
//! [`Signals`](crate::runtime::signals::Signals) stream.
//!
//! [`Topology::run`]: super::Topology::run

use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use io_uring::{IoUring, opcode, types::Fd};

use crate::io_driver::UserData;
use crate::runtime::peers::PeerTable;
use crate::runtime::signals::Signal;

/// How long the workers get to stop after the first `SIGTERM` or `SIGINT`
/// before the process exits anyway.
const STOP_DEADLINE: Duration = Duration::from_secs(30);

/// Entries of the signal thread's ring: how many workers one round reaches
/// per submit.
const RING_ENTRIES: u32 = 64;

/// The kernel's signal set holding `signals`.
fn sigset(signals: &[Signal]) -> libc::sigset_t {
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        for signal in signals {
            libc::sigaddset(&mut set, signal.number());
        }
        set
    }
}

/// Block `signals` in the calling thread, and so in every thread it starts
/// from now on.
pub(super) fn block(signals: &[Signal]) {
    let set = sigset(signals);
    let result = unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut()) };
    if result != 0 {
        panic!("pthread_sigmask failed with error {result}");
    }
}

/// Start the thread that takes `signals` and posts each to every worker.
///
/// Its ring is built here, so a failure stops [`Topology::run`] before any
/// worker waits on the startup barrier the thread is part of. `stopped` is
/// raised once every worker has returned, which disarms the stop deadline.
///
/// [`Topology::run`]: super::Topology::run
pub(super) fn start(signals: Vec<Signal>, peers: Arc<PeerTable>, stopped: Arc<AtomicBool>) {
    let ring = IoUring::new(RING_ENTRIES)
        .unwrap_or_else(|e| panic!("cannot build the signal thread's ring: {e}"));
    std::thread::Builder::new()
        .name("slopio-signals".to_owned())
        .spawn(move || forward(ring, &signals, &peers, stopped))
        .expect("cannot start the signal thread");
}

fn forward(
    mut ring: IoUring,
    signals: &[Signal],
    peers: &PeerTable,
    stopped: Arc<AtomicBool>,
) -> ! {
    // Signals sent before this stay pending: they are blocked everywhere.
    peers.wait_ready();
    // Duplicated so that a worker closing its ring cannot hand its fd number
    // to something else while this thread still targets it. A worker that
    // has stopped keeps its ring alive here, and posting to it is harmless.
    let targets: Vec<OwnedFd> = (0..peers.len())
        .map(|i| {
            let fd = peers
                .slot(i)
                .ring_fd()
                .expect("published before the barrier");
            let dup = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
            assert!(
                dup >= 0,
                "cannot duplicate worker {i}'s ring fd: {}",
                std::io::Error::last_os_error()
            );
            unsafe { OwnedFd::from_raw_fd(dup) }
        })
        .collect();

    let set = sigset(signals);
    let mut stopping = false;
    loop {
        let mut signo: libc::c_int = 0;
        let result = unsafe { libc::sigwait(&set, &mut signo) };
        if result != 0 {
            panic!("sigwait failed with error {result}");
        }
        post(&mut ring, &targets, signo);

        let signal = Signal::from_number(signo).expect("sigwait returns a signal of its set");
        if signal.is_shutdown() && !stopping {
            stopping = true;
            let stopped = stopped.clone();
            std::thread::spawn(move || {
                std::thread::sleep(STOP_DEADLINE);
                // The workers made it; whatever `main` does now is its own.
                if stopped.load(Ordering::Acquire) {
                    return;
                }
                eprintln!(
                    "slopio: workers still running {STOP_DEADLINE:?} after the stop signal; exiting"
                );
                std::process::exit(1);
            });
        }
    }
}

/// Post `signo` to every target ring, `res` carrying the number.
fn post(ring: &mut IoUring, targets: &[OwnedFd], signo: i32) {
    let user_data = UserData::os_signal().into_bits();
    for batch in targets.chunks(RING_ENTRIES as usize) {
        {
            let mut sq = ring.submission();
            for target in batch {
                let entry =
                    opcode::MsgRingData::new(Fd(target.as_raw_fd()), signo, user_data, None)
                        .build()
                        .user_data(0);
                unsafe { sq.push(&entry) }.expect("the batch fits the ring");
            }
        }
        ring.submit_and_wait(batch.len())
            .unwrap_or_else(|e| panic!("cannot submit signal {signo} to the workers: {e}"));
        for cqe in ring.completion() {
            // The worker's thread has exited: nobody is left to tell.
            if cqe.result() < 0 && cqe.result() != -libc::EOWNERDEAD {
                eprintln!(
                    "slopio: signal {signo} not delivered to a worker: {}",
                    std::io::Error::from_raw_os_error(-cqe.result())
                );
            }
        }
    }
}
