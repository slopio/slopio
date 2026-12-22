//! What is lost on the way out, told where it shows even so: on stderr, and in
//! a metric, whose total still arrives once the way is open again.

#![forbid(unsafe_code)]

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use super::super::worker::now;
use crate::metrics::Label;

crate::label! {
    /// What was being exported.
    pub enum Signal {
        /// Spans.
        Traces = "traces",
        /// Events outside any span.
        Logs = "logs",
        Metrics = "metrics",
    }
}

crate::label! {
    /// Why it was lost.
    pub enum Failure {
        /// No one there, or gone halfway.
        Unreachable = "unreachable",
        Refused = "refused",
        /// Unanswered for too long.
        Timeout = "timeout",
        /// Never taken there, which is no outage: told once.
        Unsupported = "unsupported",
        /// The collector was too slow, and the queue full.
        Behind = "behind",
        /// Still waiting when the runtime stopped.
        Stopped = "stopped",
    }
}

crate::metrics! {
    static EXPORT: ExportMetrics {
        lost: Counter[signal: Signal, reason: Failure] = "slopio.export.lost",
    }
}

const SIGNALS: usize = Signal::VALUES.len();

/// How long nothing must fail before it works again: an endpoint that refuses
/// one request in two is not told of at each.
const SETTLED: Duration = Duration::from_secs(10);

/// One for the process: its workers export to the same place, and fail together.
static OUTAGES: [Mutex<Outage>; SIGNALS] = [const { Mutex::new(Outage::NONE) }; SIGNALS];
/// Whether there is one, not to take the lock when all is well.
static FAILING: [AtomicBool; SIGNALS] = [const { AtomicBool::new(false) }; SIGNALS];
static UNSUPPORTED: [AtomicBool; SIGNALS] = [const { AtomicBool::new(false) }; SIGNALS];
/// Workers exporting: the last to stop tells what never worked again.
static EXPORTING: AtomicUsize = AtomicUsize::new(0);

/// For a [`Collector`](super::Collector) to say that a request got through.
pub fn export_sent(signal: Signal) {
    let i = signal.index();
    if FAILING[i].load(Ordering::Relaxed) {
        let line = outage(i, |o| {
            let line = o.sent(signal, now());
            FAILING[i].store(o.since.is_some(), Ordering::Relaxed);
            line
        });
        tell(line);
    }
}

/// For a [`Collector`](super::Collector) to say that `count` records are lost,
/// and what it knows of why. Of metrics it is 0: the next ones say it all.
///
/// Said on stderr as it starts failing, as it works again, and as the process
/// stops if it never did; counted in the metric `slopio.export.lost`.
pub fn export_lost(signal: Signal, count: u64, failure: Failure, detail: impl fmt::Display) {
    EXPORT.lost.add(count, signal, failure);
    let i = signal.index();
    if failure == Failure::Unsupported {
        if !UNSUPPORTED[i].swap(true, Ordering::Relaxed) {
            tell(Some(format!("{} are not taken: {detail}", name(signal))));
        }
        return;
    }
    let line = outage(i, |o| {
        let line = o.lost(signal, count, failure, &detail, now());
        FAILING[i].store(true, Ordering::Relaxed);
        line
    });
    tell(line);
}

fn outage<R>(signal: usize, f: impl FnOnce(&mut Outage) -> R) -> R {
    f(&mut OUTAGES[signal]
        .lock()
        .unwrap_or_else(PoisonError::into_inner))
}

fn tell(line: Option<String>) {
    if let Some(line) = line {
        eprintln!("slopio: {line}");
    }
}

fn name(signal: Signal) -> &'static str {
    Signal::VALUES[signal.index()]
}

/// A worker that exports, until dropped.
pub(in super::super) struct Exporting(());

impl Exporting {
    pub(in super::super) fn start() -> Self {
        EXPORTING.fetch_add(1, Ordering::Relaxed);
        Self(())
    }
}

impl Drop for Exporting {
    fn drop(&mut self) {
        if EXPORTING.fetch_sub(1, Ordering::AcqRel) > 1 {
            return;
        }
        for signal in [Signal::Traces, Signal::Logs, Signal::Metrics] {
            tell(outage(signal.index(), |o| o.stopped(signal)));
            FAILING[signal.index()].store(false, Ordering::Relaxed);
        }
    }
}

/// From the first failure until none came for [`SETTLED`].
struct Outage {
    since: Option<SystemTime>,
    last: SystemTime,
    lost: u64,
}

impl Outage {
    const NONE: Self = Self {
        since: None,
        last: SystemTime::UNIX_EPOCH,
        lost: 0,
    };

    fn lost(
        &mut self,
        signal: Signal,
        count: u64,
        failure: Failure,
        detail: &dyn fmt::Display,
        now: SystemTime,
    ) -> Option<String> {
        self.last = now;
        self.lost += count;
        if self.since.is_some() {
            return None;
        }
        self.since = Some(now);
        if failure == Failure::Stopped {
            // The last line, soon to come, says it.
            return None;
        }
        let (signal, failure) = (name(signal), Failure::VALUES[failure.index()]);
        Some(format!("exporting {signal} fails, {failure}: {detail}"))
    }

    fn sent(&mut self, signal: Signal, now: SystemTime) -> Option<String> {
        let since = self.since?;
        let quiet = now.duration_since(self.last).unwrap_or_default();
        if quiet < SETTLED {
            return None;
        }
        let lasted = self.last.duration_since(since).unwrap_or_default();
        let lost = std::mem::replace(self, Self::NONE).lost;
        let signal = name(signal);
        Some(format!(
            "exporting {signal} works again, having failed for {lasted:.1?}{}",
            told(lost)
        ))
    }

    fn stopped(&mut self, signal: Signal) -> Option<String> {
        self.since?;
        let lost = std::mem::replace(self, Self::NONE).lost;
        let signal = name(signal);
        Some(format!(
            "stopping, {signal} still not exported{}",
            told(lost)
        ))
    }
}

fn told(lost: u64) -> String {
    match lost {
        0 => String::new(),
        n => format!(": {n} lost"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: Signal = Signal::Traces;

    fn at(seconds: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(seconds)
    }

    fn lose(o: &mut Outage, count: u64, seconds: u64) -> Option<String> {
        o.lost(S, count, Failure::Refused, &"why", at(seconds))
    }

    #[test]
    fn an_outage_is_told_once_as_it_starts_and_as_it_ends() {
        let mut o = Outage::NONE;
        assert_eq!(o.sent(S, at(1)), None);
        let first = lose(&mut o, 2, 100).unwrap();
        assert_eq!(first, "exporting traces fails, refused: why");
        // One request in two gets through.
        for t in 101..130 {
            assert_eq!(lose(&mut o, 1, t), None);
            assert_eq!(o.sent(S, at(t)), None);
        }
        assert_eq!(o.sent(S, at(138)), None);
        assert_eq!(
            o.sent(S, at(139)).unwrap(),
            "exporting traces works again, having failed for 29.0s: 31 lost"
        );
        assert_eq!(o.sent(S, at(140)), None);
        assert_eq!(o.stopped(S), None);
        // Another starts from nothing.
        assert!(lose(&mut o, 0, 200).is_some());
        assert_eq!(o.stopped(S).unwrap(), "stopping, traces still not exported");
        // Told by the last line alone.
        assert_eq!(o.lost(S, 5, Failure::Stopped, &"why", at(300)), None);
        assert_eq!(
            o.stopped(S).unwrap(),
            "stopping, traces still not exported: 5 lost"
        );
    }
}
