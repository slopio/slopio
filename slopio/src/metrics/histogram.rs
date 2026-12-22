//! How durations spread, counted in buckets that widen with them.

use std::cell::{Cell, OnceCell};
use std::fmt;
use std::marker::PhantomData;
use std::time::Duration;

use super::cells::Cells;
use super::instrument::check;
use super::label::{Label, Labels, series};
use super::read::{Instrument, Value};

/// Four buckets each time the duration doubles, OpenTelemetry's scale 2: bucket
/// `i` starts at 2^(i/4) seconds. What is read from one is 10% off at most.
const PER_DOUBLING: i32 = 4;

/// The first bucket, from 2^-20 s, just under a microsecond.
const FIRST: i32 = -20 * PER_DOUBLING;
/// Up to 2^6 s, or 64.
const BUCKETS: usize = 26 * PER_DOUBLING as usize;

/// How long requests take, how long they wait.
///
/// From a microsecond to a minute; what is shorter or longer is counted in the
/// first or the last bucket.
pub struct Histogram<L, const N: usize> {
    name: &'static str,
    keys: &'static [&'static str],
    /// A hundred times a counter: allocated when first used.
    series: Cells<OnceCell<Box<Buckets>>, N>,
    _labels: PhantomData<fn(L)>,
}

#[derive(Debug, PartialEq)]
struct Buckets {
    counts: [Cell<u64>; BUCKETS],
    seconds: Cell<f64>,
}

/// The bucket a duration falls in, which may be out of those kept.
///
/// A float is a power of two and a mantissa: the first gives the doubling, the
/// second the quarter of it.
#[inline]
fn bucket(seconds: f64) -> i32 {
    const MANTISSA: u64 = (1 << 52) - 1;
    /// 2^(1/4), 2^(2/4) and 2^(3/4).
    const QUARTERS: [u64; 3] = [
        1.189_207_115_002_721_f64.to_bits() & MANTISSA,
        std::f64::consts::SQRT_2.to_bits() & MANTISSA,
        1.681_792_830_507_429_f64.to_bits() & MANTISSA,
    ];
    let bits = seconds.to_bits();
    let doubling = (bits >> 52) as i32 - 1023;
    let within = bits & MANTISSA;
    let quarter: i32 = QUARTERS.iter().map(|q| i32::from(within >= *q)).sum();
    doubling * PER_DOUBLING + quarter
}

/// Where a bucket starts.
fn start(bucket: i32) -> f64 {
    (f64::from(bucket) / f64::from(PER_DOUBLING)).exp2()
}

impl<L: Labels, const N: usize> Histogram<L, N> {
    pub const fn new(name: &'static str, keys: &'static [&'static str]) -> Self {
        check::<L, N>(keys);
        Self {
            name,
            keys,
            series: Cells::new([const { OnceCell::new() }; N]),
            _labels: PhantomData,
        }
    }

    #[inline]
    fn record_in(&self, series: usize, took: Duration) {
        let Some(cell) = self.series.get(series) else {
            return;
        };
        let buckets = cell.get_or_init(|| {
            Box::new(Buckets {
                counts: [const { Cell::new(0) }; BUCKETS],
                seconds: Cell::new(0.0),
            })
        });
        let seconds = took.as_secs_f64();
        let at = (bucket(seconds) - FIRST).clamp(0, BUCKETS as i32 - 1);
        let count = &buckets.counts[at as usize];
        count.set(count.get() + 1);
        buckets.seconds.set(buckets.seconds.get() + seconds);
    }
}

macro_rules! record {
    ($($label:ident $arg:ident)*) => {
        impl<$($label: Label,)* const N: usize> Histogram<($($label,)*), N> {
            #[inline]
            pub fn record(&self, took: Duration $(, $arg: $label)*) {
                self.record_in(series!($($label $arg)*), took);
            }
        }
    };
}

record!();
record!(A a);
record!(A a B b);
record!(A a B b C c);
record!(A a B b C c D d);

impl<L: Labels, const N: usize> Instrument for Histogram<L, N> {
    fn name(&self) -> &'static str {
        self.name
    }

    fn keys(&self) -> &'static [&'static str] {
        self.keys
    }

    fn series(&self) -> usize {
        N
    }

    fn value(&self, series: usize) -> Option<Value<'_>> {
        let buckets = self.series.get(series)?.get()?;
        Some(Value::Histogram(Distribution(buckets)))
    }

    fn label(&self, series: usize, position: usize) -> &'static str {
        L::value(series, position)
    }
}

/// What a [`Histogram`] recorded in one series, since the worker started.
#[derive(Clone, Copy, PartialEq)]
pub struct Distribution<'a>(&'a Buckets);

impl<'a> Distribution<'a> {
    /// OpenTelemetry's name for how fine the buckets are: 2^2 per doubling.
    pub const SCALE: i32 = PER_DOUBLING.ilog2() as i32;

    pub fn count(self) -> u64 {
        self.0.counts.iter().map(Cell::get).sum()
    }

    /// Of all the durations, in seconds.
    pub fn sum(self) -> f64 {
        self.0.seconds.get()
    }

    /// The counts from the first bucket used to the last, and the number of the
    /// first: bucket `i` starts at 2^(i/4) seconds.
    pub fn buckets(self) -> (i32, impl ExactSizeIterator<Item = u64> + 'a) {
        let used = |count: &Cell<u64>| count.get() > 0;
        let counts = &self.0.counts;
        let first = counts.iter().position(used).unwrap_or(0);
        let end = counts.iter().rposition(used).map_or(first, |last| last + 1);
        (
            FIRST + first as i32,
            counts[first..end].iter().map(Cell::get),
        )
    }

    /// How long the fastest `share` of them took at most, 0.99 for 99%: the end
    /// of the bucket that reaches it.
    pub fn quantile(self, share: f64) -> Duration {
        let rank = ((self.count() as f64 * share).ceil() as u64).max(1);
        let (first, counts) = self.buckets();
        let mut below = 0;
        for (bucket, count) in (first..).zip(counts) {
            below += count;
            if below >= rank {
                return Duration::from_secs_f64(start(bucket + 1));
            }
        }
        Duration::ZERO
    }
}

impl fmt::Debug for Distribution<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for Distribution<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Past what a `Duration` holds, by one recorded by mistake.
        let sum = Duration::try_from_secs_f64(self.sum()).unwrap_or(Duration::MAX);
        write!(f, "count={} sum={:.3?}", self.count(), sum)?;
        for (name, share) in [("p50", 0.5), ("p95", 0.95), ("p99", 0.99)] {
            write!(f, " {name}<{:.3?}", self.quantile(share))?;
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "tracing"))]
mod tests {
    use super::*;

    #[test]
    fn a_bucket_starts_where_it_says() {
        for i in FIRST..FIRST + BUCKETS as i32 {
            let (start, end) = (start(i), start(i + 1));
            assert_eq!(bucket(start * 1.000_001), i);
            assert_eq!(bucket((start * end).sqrt()), i);
            assert_eq!(bucket(end * 0.999_999), i);
        }
        // Exactly: 13 ms is between 11.05 and 13.14.
        assert_eq!((bucket(0.013), bucket(1.0), bucket(2.0)), (-26, 0, 4));
    }

    fn of(durations: impl IntoIterator<Item = Duration>) -> Histogram<(), 1> {
        let histogram: Histogram<(), 1> = Histogram::new("h", &[]);
        durations.into_iter().for_each(|d| histogram.record(d));
        histogram
    }

    fn read(histogram: &Histogram<(), 1>) -> Distribution<'_> {
        match histogram.value(0) {
            Some(Value::Histogram(d)) => d,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_shortest_and_the_longest_are_counted_too() {
        let extremes = [Duration::ZERO, Duration::from_nanos(1), Duration::MAX];
        let histogram = of(extremes);
        let read = read(&histogram);
        let (first, counts) = read.buckets();
        assert_eq!((first, read.count()), (FIRST, 3));
        assert!(read.to_string().starts_with("count=3 sum=1844"));
        assert_eq!(counts.len(), BUCKETS);
    }

    #[test]
    fn an_unused_series_costs_a_pointer() {
        assert_eq!(size_of::<OnceCell<Box<Buckets>>>(), 8);
        assert_eq!(size_of::<Buckets>(), 840);
    }

    #[test]
    fn a_quantile_is_a_bucket_away_at_most() {
        // 1 to 1000 ms, so the nth percentile is n * 10 ms.
        let histogram = of((1..=1000).map(Duration::from_millis));
        let read = read(&histogram);
        assert_eq!(read.count(), 1000);
        assert!((read.sum() - 500.5).abs() < 1e-6);
        for percent in 1..=100 {
            let exact = f64::from(percent) / 100.0;
            let told = read.quantile(exact).as_secs_f64();
            assert!((1.0..1.19).contains(&(told / exact)), "{percent}: {told}");
        }
        let (_, counts) = read.buckets();
        assert_eq!(counts.sum::<u64>(), 1000);
    }

    #[test]
    fn only_the_buckets_in_use_are_given() {
        let ms = Duration::from_millis;
        let histogram = of([ms(13), ms(13), ms(18)]);
        let (first, counts) = read(&histogram).buckets();
        assert_eq!((first, counts.collect::<Vec<_>>()), (-26, vec![2, 0, 1]));
    }
}
