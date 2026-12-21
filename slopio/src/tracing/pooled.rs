//! Prototype of a span that owns its data, next to the current one.
//!
//! A span is the arena of everything it holds: its dynamic text sits end to
//! end in one `String`, and what refers to it keeps a position, not a
//! reference. Nothing pretends to be `'static`, and reading text goes through
//! the span that holds it.
//!
//! The worker recycles spans: once exported, one is cleared and keeps its
//! capacity for the next, so a warm worker opens and exports spans without
//! allocating.
//!
//! Not here yet: a current span, nesting across tasks, a bounded queue.

#![forbid(unsafe_code)]
// Boxed so that a span moves as one pointer, from open to export to pool.
#![allow(clippy::vec_box)]

use std::cell::RefCell;
use std::fmt::{self, Write};
use std::future::poll_fn;
use std::marker::PhantomData;
use std::ops::Range;
use std::task::{Poll, Waker};
use std::time::SystemTime;

use rand::Rng;

use crate::runtime::TIME_DRIVER;
use crate::tracing::task::Level;
use crate::tracing::types::{SpanId, TraceId};

/// Text one span holds at most; what goes past it is cut.
const MAX_TEXT: usize = 64 * 1024;

/// What a recycled span keeps: past this, a large one gives its memory back.
const KEPT_TEXT: usize = 1024;
const KEPT_ATTRIBUTES: usize = 32;
const KEPT_EVENTS: usize = 16;

/// Spans a worker keeps for reuse; the ones past it are freed.
const MAX_POOLED: usize = 1024;

/// Text of a span: a constant, or a position in the span's own text.
///
/// Read with [`SpanData::str`] on the span it came from. Another span answers
/// with whatever it holds there, or nothing.
#[derive(Clone, Copy, Debug)]
pub enum Str {
    Static(&'static str),
    Dynamic { start: u32, len: u32 },
}

#[derive(Clone, Copy, Debug)]
pub enum Value {
    Bool(bool),
    I64(i64),
    F64(f64),
    Str(Str),
}

impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Self::I64(v)
    }
}

impl From<f64> for Value {
    fn from(v: f64) -> Self {
        Self::F64(v)
    }
}

impl From<&'static str> for Value {
    fn from(v: &'static str) -> Self {
        Self::Str(Str::Static(v))
    }
}

#[derive(Clone, Copy, Debug)]
pub struct KeyValue {
    pub key: &'static str,
    pub value: Value,
}

#[derive(Debug)]
pub struct Event {
    pub message: Str,
    pub level: Level,
    pub time: SystemTime,
    attributes: Range<u32>,
}

/// What a span recorded, as an exporter reads it.
///
/// Its text cannot outlive it:
///
/// ```compile_fail,E0505
/// use slopio::tracing::pooled::{Exporter, Value};
///
/// let exporter = Exporter::install();
/// let batch = exporter.try_next().unwrap();
/// let span = batch.iter().next().unwrap();
/// let Value::Str(text) = span.attributes[0].value else { panic!() };
/// let kept = span.str(text);
/// drop(batch);
/// println!("{kept}");
/// ```
#[derive(Debug)]
pub struct SpanData {
    pub trace_id: TraceId,
    pub id: SpanId,
    /// [`SpanId::INVALID`] when there is no parent.
    pub parent: SpanId,
    pub name: &'static str,
    pub level: Level,
    pub start: SystemTime,
    pub end: SystemTime,
    pub attributes: Vec<KeyValue>,
    pub events: Vec<Event>,
    /// Those of every event, one event's after another's.
    event_attributes: Vec<KeyValue>,
    text: String,
}

impl SpanData {
    /// The text `s` stands for in this span.
    pub fn str(&self, s: Str) -> &str {
        match s {
            Str::Static(s) => s,
            Str::Dynamic { start, len } => {
                let start = start as usize;
                self.text.get(start..start + len as usize).unwrap_or("")
            }
        }
    }

    pub fn event_attributes(&self, event: &Event) -> &[KeyValue] {
        let Range { start, end } = event.attributes;
        &self.event_attributes[start as usize..end as usize]
    }

    fn empty() -> Self {
        Self {
            trace_id: TraceId::INVALID,
            id: SpanId::INVALID,
            parent: SpanId::INVALID,
            name: "",
            level: Level::Off,
            start: SystemTime::UNIX_EPOCH,
            end: SystemTime::UNIX_EPOCH,
            attributes: Vec::new(),
            events: Vec::new(),
            event_attributes: Vec::new(),
            text: String::new(),
        }
    }

    fn write(&mut self, args: fmt::Arguments<'_>) -> Str {
        // A constant has nothing to format, so nothing to copy.
        if let Some(s) = args.as_str() {
            return Str::Static(s);
        }
        let start = self.text.len();
        // Fails once the text is full, which cuts it.
        let _ = UpTo(&mut self.text).write_fmt(args);
        self.since(start)
    }

    fn copy(&mut self, s: &str) -> Str {
        let start = self.text.len();
        let _ = UpTo(&mut self.text).write_str(s);
        self.since(start)
    }

    fn since(&self, start: usize) -> Str {
        Str::Dynamic {
            start: start as u32,
            len: (self.text.len() - start) as u32,
        }
    }

    fn clear(&mut self) {
        clear(&mut self.attributes, KEPT_ATTRIBUTES);
        clear(&mut self.events, KEPT_EVENTS);
        clear(&mut self.event_attributes, KEPT_ATTRIBUTES);
        self.text.clear();
        self.text.shrink_to(KEPT_TEXT);
    }
}

fn clear<T>(list: &mut Vec<T>, kept: usize) {
    list.clear();
    list.shrink_to(kept);
}

/// Appends up to [`MAX_TEXT`], cutting on a character boundary.
struct UpTo<'a>(&'a mut String);

impl fmt::Write for UpTo<'_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let room = MAX_TEXT - self.0.len();
        self.0.push_str(&s[..s.floor_char_boundary(room)]);
        if s.len() > room {
            Err(fmt::Error)
        } else {
            Ok(())
        }
    }
}

/// An open span; dropping it ends it and hands it to the worker's exporter.
///
/// Stays on its thread, whose pool it came from.
#[derive(Debug)]
pub struct Span {
    // Taken by `drop` only.
    data: Option<Box<SpanData>>,
    _not_send: PhantomData<*const ()>,
}

impl Span {
    /// The first span of a new trace.
    pub fn root(name: &'static str, level: Level) -> Self {
        let trace_id = rand::thread_rng().r#gen::<u128>().into();
        Self::open(name, level, trace_id, SpanId::INVALID)
    }

    /// A span under this one, in the same trace.
    pub fn child(&self, name: &'static str, level: Level) -> Self {
        Self::open(name, level, self.data().trace_id, self.data().id)
    }

    fn open(name: &'static str, level: Level, trace_id: TraceId, parent: SpanId) -> Self {
        let mut data = WORKER
            .with_borrow_mut(|w| w.pool.pop())
            .unwrap_or_else(|| Box::new(SpanData::empty()));
        data.trace_id = trace_id;
        data.id = rand::thread_rng().r#gen::<u64>().into();
        data.parent = parent;
        data.name = name;
        data.level = level;
        data.start = now();
        Self {
            data: Some(data),
            _not_send: PhantomData,
        }
    }

    pub fn data(&self) -> &SpanData {
        self.data.as_ref().expect("open until dropped")
    }

    fn data_mut(&mut self) -> &mut SpanData {
        self.data.as_mut().expect("open until dropped")
    }

    pub fn attr(&mut self, key: &'static str, value: impl Into<Value>) {
        let value = value.into();
        self.data_mut().attributes.push(KeyValue { key, value });
    }

    /// Like [`attr`](Self::attr), copying `value` into the span.
    pub fn attr_str(&mut self, key: &'static str, value: &str) {
        let value = Value::Str(self.data_mut().copy(value));
        self.data_mut().attributes.push(KeyValue { key, value });
    }

    /// Record an event; `format_args!` writes straight into the span.
    pub fn event(&mut self, level: Level, message: fmt::Arguments<'_>) {
        self.event_with(level, message, &[]);
    }

    /// Like [`event`](Self::event), with attributes, their text copied.
    pub fn event_with(
        &mut self,
        level: Level,
        message: fmt::Arguments<'_>,
        attributes: &[(&'static str, &str)],
    ) {
        let data = self.data_mut();
        let message = data.write(message);
        let start = data.event_attributes.len() as u32;
        for &(key, value) in attributes {
            let value = Value::Str(data.copy(value));
            data.event_attributes.push(KeyValue { key, value });
        }
        let end = data.event_attributes.len() as u32;
        data.events.push(Event {
            message,
            level,
            time: now(),
            attributes: start..end,
        });
    }
}

impl Drop for Span {
    fn drop(&mut self) {
        let Some(mut data) = self.data.take() else {
            return;
        };
        data.end = now();
        // The thread may be exiting, its worker gone: the span goes with it.
        let waker = WORKER.try_with(|w| w.borrow_mut().close(data));
        // Woken outside the borrow: a waker may run anything.
        if let Ok(Some(waker)) = waker {
            waker.wake();
        }
    }
}

/// The runtime's cached clock, for spans and events alike; the system's
/// outside a runtime.
fn now() -> SystemTime {
    TIME_DRIVER.try_with(|d| d.map_or_else(SystemTime::now, |d| d.now()))
}

/// What a thread keeps for its spans.
struct Worker {
    /// Cleared, ready to be opened again.
    pool: Vec<Box<SpanData>>,
    /// Ended, waiting for the exporter.
    ended: Vec<Box<SpanData>>,
    /// The last batch's list, emptied, to become `ended` again.
    spare: Vec<Box<SpanData>>,
    exporting: bool,
    exporter: Option<Waker>,
}

thread_local!(static WORKER: RefCell<Worker> = const {
    RefCell::new(Worker {
        pool: Vec::new(),
        ended: Vec::new(),
        spare: Vec::new(),
        exporting: false,
        exporter: None,
    })
});

impl Worker {
    fn close(&mut self, data: Box<SpanData>) -> Option<Waker> {
        if !self.exporting {
            self.recycle(data);
            return None;
        }
        self.ended.push(data);
        self.exporter.take()
    }

    fn recycle(&mut self, mut data: Box<SpanData>) {
        if self.pool.len() < MAX_POOLED {
            data.clear();
            self.pool.push(data);
        }
    }

    fn take(&mut self) -> Option<Batch> {
        if self.ended.is_empty() {
            return None;
        }
        let spare = std::mem::take(&mut self.spare);
        Some(Batch {
            spans: std::mem::replace(&mut self.ended, spare),
            _not_send: PhantomData,
        })
    }
}

/// Receives the spans ended on this thread; without one they are discarded.
pub struct Exporter {
    _not_send: PhantomData<*const ()>,
}

impl Exporter {
    /// Panics if this thread already has one.
    pub fn install() -> Self {
        WORKER.with_borrow_mut(|w| {
            assert!(!w.exporting, "this thread already exports its spans");
            w.exporting = true;
        });
        Self {
            _not_send: PhantomData,
        }
    }

    /// Every span ended since the last batch, once there is one.
    pub async fn next(&self) -> Batch {
        poll_fn(|cx| {
            WORKER.with_borrow_mut(|w| match w.take() {
                Some(batch) => Poll::Ready(batch),
                None => {
                    w.exporter = Some(cx.waker().clone());
                    Poll::Pending
                }
            })
        })
        .await
    }

    pub fn try_next(&self) -> Option<Batch> {
        WORKER.with_borrow_mut(Worker::take)
    }
}

impl Drop for Exporter {
    fn drop(&mut self) {
        let left = WORKER.try_with(|w| {
            let mut w = w.borrow_mut();
            w.exporting = false;
            (w.exporter.take(), w.take())
        });
        // Dropped outside the borrow: the batch gives its spans back.
        drop(left);
    }
}

/// Ended spans; dropping it gives them back to the thread's pool.
pub struct Batch {
    spans: Vec<Box<SpanData>>,
    _not_send: PhantomData<*const ()>,
}

impl Batch {
    pub fn iter(&self) -> impl Iterator<Item = &SpanData> {
        self.spans.iter().map(|s| &**s)
    }
}

impl Drop for Batch {
    fn drop(&mut self) {
        let mut spans = std::mem::take(&mut self.spans);
        let _ = WORKER.try_with(|w| {
            let mut w = w.borrow_mut();
            spans.drain(..).for_each(|s| w.recycle(s));
            spans.shrink_to(MAX_POOLED);
            w.spare = spans;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::time::Instant;

    use crate::allocator::count;
    use crate::tracing as current;

    fn text(span: &SpanData, value: Value) -> &str {
        match value {
            Value::Str(s) => span.str(s),
            other => panic!("not text: {other:?}"),
        }
    }

    #[test]
    fn a_span_reads_back_what_it_recorded() {
        let exporter = Exporter::install();
        let mut outer = Span::root("outer", Level::Info);
        let mut inner = outer.child("inner", Level::Info);
        // Interleaved: each call lands on the span it is made on.
        outer.attr_str("path", &String::from("/users/42"));
        inner.attr("rows", 3i64);
        let user = String::from("bob");
        inner.event_with(
            Level::Warn,
            format_args!("slow for {user}"),
            &[("db", "eu")],
        );
        inner.event(Level::Info, format_args!("done"));
        let outer_id = outer.data().id;
        drop(outer);
        drop(inner);

        let batch = exporter.try_next().unwrap();
        let [outer, inner] = batch.iter().collect::<Vec<_>>()[..] else {
            panic!("two spans")
        };
        assert_eq!(text(outer, outer.attributes[0].value), "/users/42");
        assert!(outer.events.is_empty());
        assert_eq!(inner.parent, outer_id);
        assert_eq!(inner.trace_id, outer.trace_id);
        assert_eq!(inner.attributes.len(), 1);
        let [slow, done] = &inner.events[..] else {
            panic!("two events")
        };
        assert_eq!(inner.str(slow.message), "slow for bob");
        let [db] = inner.event_attributes(slow) else {
            panic!("one attribute")
        };
        assert_eq!((db.key, text(inner, db.value)), ("db", "eu"));
        assert_eq!(inner.str(done.message), "done");
        assert!(inner.event_attributes(done).is_empty());
    }

    #[test]
    fn a_recycled_span_starts_empty_and_small() {
        let exporter = Exporter::install();
        let mut span = Span::root("large", Level::Info);
        for _ in 0..100 {
            span.attr_str("k", &"x".repeat(100));
            span.event_with(Level::Info, format_args!("e"), &[("k", "v")]);
        }
        let address = std::ptr::from_ref(span.data());
        drop(span);
        drop(exporter.try_next());

        let span = Span::root("next", Level::Info);
        let data = span.data();
        assert_eq!(std::ptr::from_ref(data), address, "not recycled");
        assert!(data.attributes.is_empty() && data.events.is_empty());
        assert!(data.event_attributes.is_empty() && data.text.is_empty());
        assert!(data.text.capacity() <= KEPT_TEXT);
        assert!(data.attributes.capacity() <= KEPT_ATTRIBUTES);
        assert!(data.events.capacity() <= KEPT_EVENTS);
    }

    #[test]
    fn text_past_the_limit_is_cut_on_a_character() {
        let mut span = Span::root("s", Level::Info);
        span.attr_str("a", &"x".repeat(MAX_TEXT - 1));
        span.attr_str("b", "é");
        span.event(Level::Info, format_args!("{}", String::from("late")));
        let data = span.data();
        assert_eq!(text(data, data.attributes[1].value), "");
        assert_eq!(data.str(data.events[0].message), "l");
    }

    #[test]
    fn the_pool_is_bounded_and_nothing_is_kept_without_an_exporter() {
        let spans: Vec<_> = (0..MAX_POOLED + 10)
            .map(|_| Span::root("s", Level::Info))
            .collect();
        drop(spans);
        WORKER.with_borrow(|w| {
            assert_eq!(w.pool.len(), MAX_POOLED);
            assert!(w.ended.is_empty());
        });
    }

    const ROUNDS: u64 = 1000;

    /// Allocations, bytes and time per round of `f`, one per turn of the event
    /// loop, once warm.
    async fn measure(rounds: u64, f: impl Fn()) -> (f64, f64, f64) {
        for _ in 0..rounds {
            f();
            crate::yield_now().await;
        }
        let ((calls, bytes), started) = (count::get(), Instant::now());
        for _ in 0..rounds {
            f();
            crate::yield_now().await;
        }
        let elapsed = started.elapsed();
        let (calls_after, bytes_after) = count::get();
        let per = |n: u64| n as f64 / rounds as f64;
        (
            per(calls_after - calls),
            per(bytes_after - bytes),
            elapsed.as_nanos() as f64 / rounds as f64,
        )
    }

    fn plain() {
        Span::root("s", Level::Error).attr("k", 1i64);
    }

    fn dynamic() {
        Span::root("s", Level::Error).attr_str("path", "/users/42");
    }

    fn large() {
        let mut span = Span::root("s", Level::Error);
        for _ in 0..10 {
            span.attr_str("k", "a value");
        }
        for _ in 0..6 {
            span.event_with(Level::Error, format_args!("evt"), &[("a", "b")]);
        }
    }

    fn formatted() {
        let mut span = Span::root("s", Level::Error);
        span.event(
            Level::Error,
            format_args!("x = {}", std::hint::black_box(42)),
        );
    }

    async fn export() {
        let exporter = Exporter::install();
        loop {
            let batch = exporter.next().await;
            std::hint::black_box(batch.iter().count());
        }
    }

    #[test]
    fn a_warm_worker_exports_spans_without_allocating() {
        crate::runtime::main_thread(async {
            let exporter = crate::spawn(export());
            crate::yield_now().await;
            for f in [plain, dynamic, large, formatted] {
                let (calls, ..) = crate::spawn(measure(ROUNDS, f)).await;
                assert_eq!(calls, 0.0);
            }
            exporter.kill();
        });
    }

    struct Discard;

    impl current::Collector for Discard {
        async fn process(&mut self, batch: Vec<current::SpanWrapper>) {
            std::hint::black_box(batch.len());
        }
    }

    /// Both spans under the same load. Run with
    /// `--release --features tracing --ignored --nocapture`.
    #[test]
    #[ignore]
    fn compare_with_the_current_span() {
        const ROUNDS: u64 = 300_000;
        let print = |name: &str, (calls, bytes, ns): (f64, f64, f64)| {
            println!("{name:<28} {calls:>5.2} alloc {bytes:>6.0} B {ns:>6.0} ns");
        };

        println!("{} B moved per span", size_of::<current::SpanWrapper>());
        crate::main_thread_traced::<(), _, _>(|| Discard, async move {
            let cases: [(&str, fn()); 5] = [
                ("loop alone", || ()),
                ("current, static", || {
                    let _s = current::new_span("s", Level::Error)
                        .attr(current::KeyValue::new("k", 1i64));
                }),
                ("current, one dynamic", || {
                    let _s = current::new_span("s", Level::Error).attr_dyn("path", "/users/42");
                }),
                ("current, 10 attrs 6 events", || {
                    let mut s = current::new_span("s", Level::Error);
                    for _ in 0..10 {
                        s = s.attr_dyn("k", "a value");
                    }
                    for _ in 0..6 {
                        current::event_attrs(Level::Error, "evt", &[("a", "b")]);
                    }
                }),
                ("current, formatted event", || {
                    let _s = current::new_span("s", Level::Error);
                    crate::error!("x = {}", std::hint::black_box(42));
                }),
            ];
            for (name, f) in cases {
                print(name, crate::spawn(measure(ROUNDS, f)).await);
            }
        });

        println!("{} B moved per span", size_of::<Span>());
        crate::runtime::main_thread(async move {
            let exporter = crate::spawn(export());
            crate::yield_now().await;
            let cases: [(&str, fn()); 5] = [
                ("loop alone", || ()),
                ("pooled, static", plain),
                ("pooled, one dynamic", dynamic),
                ("pooled, 10 attrs 6 events", large),
                ("pooled, formatted event", formatted),
            ];
            for (name, f) in cases {
                print(name, crate::spawn(measure(ROUNDS, f)).await);
            }
            exporter.kill();
        });
    }
}
