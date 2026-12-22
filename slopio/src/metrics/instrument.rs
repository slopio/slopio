//! The metrics themselves: an array of cells, one per series.

use std::cell::Cell;
use std::marker::PhantomData;

use super::label::{Label, Labels, distinct};
use super::read::{Instrument, Value};

/// Series one metric has at most: the values of its labels multiplied, every
/// worker holding them all.
pub const MAX_SERIES: usize = 4096;

/// What `new` checks of a metric, as it compiles.
const fn check<L: Labels, const N: usize>(keys: &[&str]) {
    assert!(N == L::SERIES, "one cell per series");
    assert!(N <= MAX_SERIES, "too many series: MAX_SERIES at most");
    assert!(keys.len() == L::LABELS, "one key per label");
    assert!(distinct(keys), "two labels have the same key");
}

/// Only goes up: requests served, bytes sent.
pub struct Counter<L, const N: usize> {
    name: &'static str,
    keys: &'static [&'static str],
    series: [Cell<u64>; N],
    _labels: PhantomData<fn(L)>,
}

/// Goes up and down: open connections, the length of a queue.
///
/// Each worker has its own, so `set` says what is so on this one.
pub struct Gauge<L, const N: usize> {
    name: &'static str,
    keys: &'static [&'static str],
    /// `None` until first used: 0 is a value like another.
    series: [Cell<Option<i64>>; N],
    _labels: PhantomData<fn(L)>,
}

impl<L: Labels, const N: usize> Counter<L, N> {
    pub const fn new(name: &'static str, keys: &'static [&'static str]) -> Self {
        check::<L, N>(keys);
        Self {
            name,
            keys,
            series: [const { Cell::new(0) }; N],
            _labels: PhantomData,
        }
    }

    #[inline]
    fn add_to(&self, series: usize, n: u64) {
        let count = &self.series[series];
        count.set(count.get().wrapping_add(n));
    }
}

impl<L: Labels, const N: usize> Gauge<L, N> {
    pub const fn new(name: &'static str, keys: &'static [&'static str]) -> Self {
        check::<L, N>(keys);
        Self {
            name,
            keys,
            series: [const { Cell::new(None) }; N],
            _labels: PhantomData,
        }
    }

    #[inline]
    fn add_to(&self, series: usize, n: i64) {
        let value = &self.series[series];
        value.set(Some(value.get().unwrap_or(0).wrapping_add(n)));
    }
}

/// `add` and `set` take the labels one by one, as many as the metric has.
macro_rules! record {
    ($($label:ident $arg:ident)*) => {
        impl<$($label: Label,)* const N: usize> Counter<($($label,)*), N> {
            #[inline]
            pub fn add(&self, n: u64 $(, $arg: $label)*) {
                self.add_to(series!($($label $arg)*), n);
            }
        }

        impl<$($label: Label,)* const N: usize> Gauge<($($label,)*), N> {
            #[inline]
            pub fn add(&self, n: i64 $(, $arg: $label)*) {
                self.add_to(series!($($label $arg)*), n);
            }

            #[inline]
            pub fn set(&self, value: i64 $(, $arg: $label)*) {
                self.series[series!($($label $arg)*)].set(Some(value));
            }
        }
    };
}

/// The number of a series, as [`Labels`] has them.
macro_rules! series {
    ($($label:ident $arg:ident)*) => {{
        let series = 0;
        $(let series = series * $label::VALUES.len() + $arg.index();)*
        series
    }};
}

record!();
record!(A a);
record!(A a B b);
record!(A a B b C c);
record!(A a B b C c D d);

impl<L: Labels, const N: usize> Instrument for Counter<L, N> {
    fn name(&self) -> &'static str {
        self.name
    }

    fn keys(&self) -> &'static [&'static str] {
        self.keys
    }

    fn series(&self) -> usize {
        N
    }

    fn value(&self, series: usize) -> Option<Value> {
        let count = self.series[series].get();
        (count > 0).then_some(Value::Counter(count))
    }

    fn label(&self, series: usize, position: usize) -> &'static str {
        L::value(series, position)
    }
}

impl<L: Labels, const N: usize> Instrument for Gauge<L, N> {
    fn name(&self) -> &'static str {
        self.name
    }

    fn keys(&self) -> &'static [&'static str] {
        self.keys
    }

    fn series(&self) -> usize {
        N
    }

    fn value(&self, series: usize) -> Option<Value> {
        self.series[series].get().map(Value::Gauge)
    }

    fn label(&self, series: usize, position: usize) -> &'static str {
        L::value(series, position)
    }
}
