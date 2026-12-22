//! OS signals, as a stream on each worker.
//!
//! Signals never interrupt a worker thread. The topology blocks its signal set
//! in every thread before starting any, and one thread takes them with
//! `sigwait` and posts each one to every worker's ring as a MSG_RING
//! completion. A worker reads them from its [`Signals`] stream like any other
//! event, so a handler is an ordinary task and its state is whatever it
//! captures.
//!
//! A worker with no `Signals` stream gets the default: `SIGTERM` and `SIGINT`
//! raise the shutdown flag that [`repeat`](super::repeat::repeat),
//! [`retry`](super::retry::retry) and
//! [`MultiAccept`](crate::net::MultiAccept) watch, and other signals are
//! dropped. The flag wakes the accepts, which end at once; the other two see it
//! at their next turn. Once a
//! worker subscribes, the runtime takes no action of its own: the handler
//! decides, and calls [`request_shutdown`] when it wants the default back.
//!
//! Under [`main_thread`](crate::main_thread) nothing blocks or takes signals:
//! the stream never yields, and every signal keeps the kernel's own action.

use std::pin::Pin;
use std::task::{Context, Poll};

use crate::io_driver::IO_DRIVER;
use crate::streams::Stream;

/// A signal the runtime can take over from the kernel.
///
/// `SIGTERM` and `SIGINT` are always taken; the others only when the topology
/// declares them with [`Topology::signals`](crate::topology::Topology::signals).
/// A signal the topology does not take keeps the kernel's default action,
/// which for each of these ends the process.
///
/// Faults (`SIGSEGV`, `SIGBUS`, …), `SIGABRT`, `SIGQUIT` and job control are
/// left out on purpose: they must stop the process where it is, or belong to
/// the shell.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Signal {
    /// Stop: what `kill` and service managers send.
    Term,
    /// Stop: Ctrl-C.
    Int,
    /// By convention, reload the configuration.
    Hup,
    /// Meaning chosen by the application.
    Usr1,
    /// Meaning chosen by the application.
    Usr2,
}

impl Signal {
    /// Every signal the runtime can take.
    pub const ALL: [Signal; 5] = [
        Signal::Term,
        Signal::Int,
        Signal::Hup,
        Signal::Usr1,
        Signal::Usr2,
    ];

    /// The signal's number (`libc::SIGHUP`, …).
    pub const fn number(self) -> i32 {
        match self {
            Signal::Term => libc::SIGTERM,
            Signal::Int => libc::SIGINT,
            Signal::Hup => libc::SIGHUP,
            Signal::Usr1 => libc::SIGUSR1,
            Signal::Usr2 => libc::SIGUSR2,
        }
    }

    /// The signal with this number, if the runtime can take it.
    pub fn from_number(signo: i32) -> Option<Signal> {
        Signal::ALL.into_iter().find(|s| s.number() == signo)
    }

    /// `SIGTERM` or `SIGINT`: what raises the shutdown flag by default.
    pub const fn is_shutdown(self) -> bool {
        matches!(self, Signal::Term | Signal::Int)
    }
}

/// This worker's signals, in the order they reached it.
///
/// One per worker at a time: creating a second while the first is alive
/// panics. Signals that arrive while none exists get the default, so create it
/// before anything that should not be interrupted starts.
pub fn signals() -> Signals {
    IO_DRIVER.with(|d| d.subscribe_signals());
    Signals { parked: false }
}

/// Raise this worker's shutdown flag, as an unhandled `SIGTERM` would.
pub fn request_shutdown() {
    IO_DRIVER.with(|d| d.request_shutdown());
}

/// Whether this worker's shutdown flag is up: an unhandled `SIGTERM` or
/// `SIGINT`, or a call to [`request_shutdown`].
pub fn shutdown_requested() -> bool {
    IO_DRIVER.with(|d| d.shutdown())
}

/// The stream [`signals`] returns. Never ends.
///
/// A signal that arrives again before the stream has yielded it is yielded
/// once, as the kernel itself does with a signal already pending: three quick
/// `SIGHUP`s mean "reload", not "reload three times".
pub struct Signals {
    /// This stream is the inbox's parked consumer.
    parked: bool,
}

impl Stream for Signals {
    type Item = Signal;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Signal>> {
        let this = self.get_mut();
        IO_DRIVER
            .with(|d| d.poll_signal_inbox(cx.waker(), &mut this.parked))
            .map(Some)
    }
}

impl Drop for Signals {
    fn drop(&mut self) {
        IO_DRIVER.try_with(|d| {
            if let Some(d) = d {
                d.unsubscribe_signals(&mut self.parked);
            }
        });
    }
}
