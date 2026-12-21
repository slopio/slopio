//! Random trace and span ids.

use std::cell::Cell;
use std::hash::{BuildHasher, RandomState};

use super::data::{SpanId, TraceId};

pub(super) fn trace() -> TraceId {
    (u128::from(next()) << 64 | u128::from(next())).into()
}

pub(super) fn span() -> SpanId {
    next().into()
}

/// xoroshiro128++, seeded by the system on each thread. Never 0, which would
/// be an invalid id.
fn next() -> u64 {
    thread_local!(static STATE: Cell<[u64; 2]> = Cell::new(seed()));
    loop {
        let [a, mut b] = STATE.get();
        let out = a.wrapping_add(b).rotate_left(17).wrapping_add(a);
        b ^= a;
        STATE.set([a.rotate_left(49) ^ b ^ (b << 21), b.rotate_left(28)]);
        if out != 0 {
            return out;
        }
    }
}

/// What std draws from the system for its hash maps; the odd bit keeps the
/// state off zero, the one it would never leave.
fn seed() -> [u64; 2] {
    let random = RandomState::new();
    [random.hash_one(0) | 1, random.hash_one(1)]
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    #[test]
    fn ids_differ_within_and_across_threads() {
        let draw = || (0..1000).map(|_| super::next()).collect::<Vec<_>>();
        let other = std::thread::spawn(draw).join().unwrap();
        let all: HashSet<u64> = draw().into_iter().chain(other).collect();
        assert_eq!(all.len(), 2000);
    }
}
