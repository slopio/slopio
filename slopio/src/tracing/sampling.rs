//! Which traces are kept.

use std::sync::atomic::{AtomicU32, Ordering};

use super::data::TraceId;

/// Which of the traces started here are kept. One joined from a caller follows
/// the caller's choice instead, so that a trace is kept whole or not at all.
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
}

/// 1 keeps them all.
static ONE_IN: AtomicU32 = AtomicU32::new(1);

/// Change what the process keeps, from any thread, at any time. The traces
/// already started stay as they were chosen.
pub fn set_sampling(sampling: Sampling) {
    let one_in = match sampling {
        Sampling::All => 1,
        Sampling::AtStart { one_in } => one_in,
    };
    ONE_IN.store(one_in, Ordering::Relaxed);
}

/// What was last set, to put it back after a change meant to be short.
pub fn sampling() -> Sampling {
    match ONE_IN.load(Ordering::Relaxed) {
        1 => Sampling::All,
        one_in => Sampling::AtStart { one_in },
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
