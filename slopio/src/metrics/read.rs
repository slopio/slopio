//! Reading what this worker counted.

use std::cell::RefCell;
use std::fmt;
use std::marker::PhantomData;
use std::ops::Deref;

use super::histogram::Distribution;

/// What a metric is, whatever its labels.
pub trait Instrument {
    fn name(&self) -> &'static str;
    fn keys(&self) -> &'static [&'static str];
    /// How many series there can be.
    fn series(&self) -> usize;
    /// `None` for a series never used.
    fn value(&self, series: usize) -> Option<Value<'_>>;
    fn label(&self, series: usize, position: usize) -> &'static str;
}

/// The struct [`metrics!`](crate::metrics!) declares.
pub trait Group: 'static {
    /// This thread's own.
    fn local() -> &'static Self
    where
        Self: Sized;

    fn each(&self, f: &mut dyn FnMut(&dyn Instrument));
}

/// The static [`metrics!`](crate::metrics!) declares: reaches this thread's
/// metrics, which being `!Sync` stay on it.
pub struct Local<G>(PhantomData<fn() -> G>);

impl<G> Local<G> {
    #[allow(clippy::new_without_default)]
    pub const fn new() -> Self {
        Self(PhantomData)
    }
}

impl<G: Group> Deref for Local<G> {
    type Target = G;

    #[inline]
    fn deref(&self) -> &G {
        G::local()
    }
}

thread_local!(static GROUPS: RefCell<Vec<&'static dyn Group>> = const { RefCell::new(Vec::new()) });

/// Miri takes what nothing points to for a leak, and these outlive their thread
/// on purpose: hold them from a static, so that it still finds the others.
#[cfg(miri)]
mod kept {
    use std::sync::Mutex;
    use std::sync::atomic::AtomicPtr;

    static KEPT: Mutex<Vec<AtomicPtr<()>>> = Mutex::new(Vec::new());

    pub fn keep<G>(group: &'static G) {
        let group = std::ptr::from_ref(group).cast_mut().cast();
        KEPT.lock().unwrap().push(AtomicPtr::new(group));
    }
}

/// Keep a thread's metrics for good, where [`read`] finds them.
pub fn register<G: Group>(group: Box<G>) -> &'static G {
    let group: &'static G = Box::leak(group);
    #[cfg(miri)]
    kept::keep(group);
    // Gone if the thread is exiting: nothing reads it then.
    let _ = GROUPS.try_with(|g| g.borrow_mut().push(group));
    group
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub enum Value<'a> {
    /// Since the worker started.
    Counter(u64),
    Gauge(i64),
    Histogram(Distribution<'a>),
}

/// One metric of this worker.
#[derive(Clone, Copy)]
pub struct Metric<'a>(&'a dyn Instrument);

/// One of its series, and where it stands.
#[derive(Clone, Copy)]
pub struct Point<'a> {
    pub value: Value<'a>,
    metric: Metric<'a>,
    series: usize,
}

impl<'a> Metric<'a> {
    pub fn name(self) -> &'static str {
        self.0.name()
    }

    /// The series used so far.
    pub fn points(self) -> impl Iterator<Item = Point<'a>> {
        (0..self.0.series()).filter_map(move |series| {
            Some(Point {
                value: self.0.value(series)?,
                metric: self,
                series,
            })
        })
    }
}

impl Point<'_> {
    /// Each key and its value.
    pub fn labels(&self) -> impl Iterator<Item = (&'static str, &'static str)> {
        let keys = self.metric.0.keys().iter().enumerate();
        keys.map(|(position, key)| (*key, self.metric.0.label(self.series, position)))
    }
}

/// Give `f` every metric of this worker, those of a struct it has not used yet
/// excepted.
pub fn read(mut f: impl FnMut(Metric<'_>)) {
    // One at a time, not borrowed meanwhile: `f` may use one for the first time.
    let group = |i| {
        GROUPS
            .try_with(|g| g.borrow().get(i).copied())
            .ok()
            .flatten()
    };
    let mut i = 0;
    while let Some(group) = group(i) {
        group.each(&mut |metric| f(Metric(metric)));
        i += 1;
    }
}

/// This worker's metrics as text, a line per series, read as it is written.
pub fn current() -> Current {
    Current(PhantomData)
}

/// See [`current`].
pub struct Current(PhantomData<*const ()>);

impl fmt::Display for Current {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut written = Ok(());
        read(|metric| {
            for point in metric.points() {
                written = written.and_then(|()| line(f, metric, &point));
            }
        });
        written
    }
}

fn line(f: &mut fmt::Formatter<'_>, metric: Metric<'_>, point: &Point<'_>) -> fmt::Result {
    f.write_str(metric.name())?;
    let mut before = "{";
    for (key, value) in point.labels() {
        write!(f, "{before}{key}={value:?}")?;
        before = ",";
    }
    if before == "," {
        f.write_str("}")?;
    }
    match point.value {
        Value::Counter(n) => writeln!(f, " {n}"),
        Value::Gauge(n) => writeln!(f, " {n}"),
        Value::Histogram(d) => writeln!(f, " {d}"),
    }
}
