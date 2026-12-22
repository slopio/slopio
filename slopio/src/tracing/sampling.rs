//! Which traces are kept.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use super::context::Context;
use super::data::TraceId;
use super::worker::WORKER;

/// Which of the traces started here are kept. One joined from a caller that
/// keeps it is kept here too; one its caller does not keep is not, except by
/// [`AtEnd`](Self::AtEnd).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Sampling {
    #[default]
    All,
    /// Chosen as the trace starts: one in `one_in`, none for 0. The others cost
    /// next to nothing, and leave nothing but their warnings and errors.
    ///
    /// The choice is the trace id's: of two services, the one that keeps fewer
    /// keeps some of those the other does.
    AtStart { one_in: u32 },
    /// One in `one_in` as [`AtStart`](Self::AtStart) does, and those that turn
    /// out to be worth it: a warning or an error was recorded, or it took
    /// `slower_than` or more.
    ///
    /// The others are recorded all the same, in memory, until the last of their
    /// open spans ends. Each worker decides for the spans it recorded: a caller
    /// is not told, and the services called before that only keep their part if
    /// they find it worth it themselves.
    AtEnd { one_in: u32, slower_than: Duration },
}

/// 1 keeps them all.
static ONE_IN: AtomicU32 = AtomicU32::new(1);

/// Nanoseconds from which a trace is slow, [`NOT_AT_END`] to decide at the start
/// only. Set apart from [`ONE_IN`]: a trace that starts in between may see one
/// setting's rate and the other's end, both of which were asked for.
static SLOWER_THAN: AtomicU64 = AtomicU64::new(NOT_AT_END);
const NOT_AT_END: u64 = u64::MAX;
/// Five centuries: no trace is slow.
const NEVER_SLOW: u64 = u64::MAX - 1;

/// Change what the process keeps, from any thread, at any time. The traces
/// already started stay as they were chosen.
pub fn set_sampling(sampling: Sampling) {
    let (one_in, slower_than) = match sampling {
        Sampling::All => (1, NOT_AT_END),
        Sampling::AtStart { one_in } => (one_in, NOT_AT_END),
        Sampling::AtEnd {
            one_in,
            slower_than,
        } => {
            let nanos = u64::try_from(slower_than.as_nanos()).unwrap_or(NEVER_SLOW);
            (one_in, nanos.min(NEVER_SLOW))
        }
    };
    SLOWER_THAN.store(slower_than, Ordering::Relaxed);
    ONE_IN.store(one_in, Ordering::Relaxed);
}

/// What was last set, to put it back after a change meant to be short.
pub fn sampling() -> Sampling {
    match (ONE_IN.load(Ordering::Relaxed), slower_than()) {
        (1, None) => Sampling::All,
        (one_in, None) => Sampling::AtStart { one_in },
        (one_in, Some(slower_than)) => Sampling::AtEnd {
            one_in,
            slower_than,
        },
    }
}

/// From how long the current trace is slow, in place of what
/// [`Sampling::AtEnd`] says of all of them: for a route known to take longer, or
/// less. `Duration::MAX` for never.
///
/// Holds for all this worker records of the trace; the last call wins. Nothing
/// outside a trace, or if it is kept already.
pub fn set_slower_than(slower_than: Duration) {
    if let Some(context) = Context::current().filter(|c| !c.sampled) {
        let _ = WORKER.try_with(|w| {
            let held = &mut w.borrow_mut().held;
            held.set_slower_than(context.trace_id, slower_than);
        });
    }
}

/// `Some` if a trace that is not kept from its start may be at its end.
pub(super) fn slower_than() -> Option<Duration> {
    match SLOWER_THAN.load(Ordering::Relaxed) {
        NOT_AT_END => None,
        NEVER_SLOW => Some(Duration::MAX),
        nanos => Some(Duration::from_nanos(nanos)),
    }
}

/// Asked once per trace, by its first span.
pub(super) fn keeps(trace_id: TraceId) -> bool {
    keeps_one_in(ONE_IN.load(Ordering::Relaxed), trace_id)
}

fn keeps_one_in(one_in: u32, trace_id: TraceId) -> bool {
    /// W3C asks no more than the last 7 bytes of an id to be random.
    const RANDOM: u64 = (1 << 56) - 1;
    match one_in {
        0 => false,
        1 => true,
        n => (u128::from_be_bytes(trace_id.to_bytes()) as u64) & RANDOM < RANDOM / u64::from(n),
    }
}

#[cfg(test)]
mod tests {
    use super::super::id;
    use super::*;

    #[test]
    fn one_in_n_is_kept_and_a_lower_rate_keeps_some_of_the_same() {
        let ids: Vec<_> = (0..100_000).map(|_| id::trace()).collect();
        let kept = |n| ids.iter().filter(|id| keeps_one_in(n, **id)).count();
        assert_eq!((kept(0), kept(1)), (0, ids.len()));
        // Twelve standard deviations.
        assert!(kept(10).abs_diff(10_000) < 1200, "{}", kept(10));
        assert!(
            ids.iter()
                .all(|id| !keeps_one_in(100, *id) || keeps_one_in(10, *id))
        );
    }
}
