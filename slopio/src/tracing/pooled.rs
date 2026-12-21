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
//! The current span is the one whose [`in_scope`](Span::in_scope) or
//! [`Instrumented`] poll is running. There is no guard to hold: a leaked one
//! would leave the thread pointing at a freed span, and one held across an
//! await would claim what other futures record.
//!
//! # Safety
//!
//! A [`Span`] owns its data through a raw pointer, which the thread's current
//! context copies. Two rules make every dereference sound:
//!
//! - The context points at a span only while a borrow of it, or the future
//!   owning it, is on the stack. Scopes nest strictly, so the pointer each one
//!   puts back is alive too.
//! - A reference to the data never leaves this module while the span is open,
//!   and no code of the caller's runs while one exists: a `Display` may well
//!   record an event of its own. So text is formatted aside, then copied in.
//!
//! # Limits
//!
//! Everything a worker keeps is bounded, and what goes past a bound is counted:
//! what one span holds, the ended spans waiting for the collector, the pool.
//!
//! Not here yet: macros and levels, span kinds, statuses and links.

#![deny(unsafe_op_in_unsafe_fn)]
// Boxed so that a span moves as one pointer, from open to export to pool.
#![allow(clippy::vec_box)]

use std::cell::{Cell, RefCell};
use std::fmt::{self, Write};
use std::future::poll_fn;
use std::marker::PhantomData;
use std::ops::Range;
use std::pin::Pin;
use std::ptr::NonNull;
use std::str::FromStr;
use std::task::{Context as TaskContext, Poll, Waker, ready};
use std::time::{Duration, SystemTime};

use pin_project::{pin_project, pinned_drop};
use rand::Rng;

use crate::runtime::TIME_DRIVER;
use crate::runtime::time::timeout;
use crate::tracing::task::Level;
use crate::tracing::types::{SpanId, TraceId};

/// Text one span holds at most; what goes past it is cut.
const MAX_TEXT: usize = 64 * 1024;
/// Attributes and events one span holds at most, as OpenTelemetry has them.
const MAX_ATTRIBUTES: usize = 128;
const MAX_EVENTS: usize = 128;
/// Attributes of all its events together.
const MAX_EVENT_ATTRIBUTES: usize = 1024;

/// Memory of the ended spans waiting for the collector, at most: one that
/// falls behind loses the newest.
const MAX_WAITING: usize = 8 * 1024 * 1024;

/// How long [`traced`] waits for the last spans to be exported.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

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
/// let span = batch.spans().next().unwrap();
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
    /// Attributes, its events' included, and events left out for want of room.
    pub dropped_attributes: u32,
    pub dropped_events: u32,
    /// Those of every event, one event's after another's.
    event_attributes: Vec<KeyValue>,
    text: String,
    /// Not a span: the carrier of one event recorded outside any.
    loose: bool,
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
            dropped_attributes: 0,
            dropped_events: 0,
            event_attributes: Vec::new(),
            text: String::new(),
            loose: false,
        }
    }

    fn bytes(&self) -> usize {
        size_of::<Self>()
            + self.text.capacity()
            + (self.attributes.capacity() + self.event_attributes.capacity())
                * size_of::<KeyValue>()
            + self.events.capacity() * size_of::<Event>()
    }

    /// Append `s`, cut to the room left.
    fn copy(&mut self, s: &str) -> Str {
        let start = self.text.len();
        let end = s.floor_char_boundary(MAX_TEXT - start);
        self.text.push_str(&s[..end]);
        Str::Dynamic {
            start: start as u32,
            len: end as u32,
        }
    }

    fn clear(&mut self) {
        clear(&mut self.attributes, KEPT_ATTRIBUTES);
        clear(&mut self.events, KEPT_EVENTS);
        clear(&mut self.event_attributes, KEPT_ATTRIBUTES);
        self.text.clear();
        self.text.shrink_to(KEPT_TEXT);
        self.dropped_attributes = 0;
        self.dropped_events = 0;
        self.loose = false;
    }
}

fn clear<T>(list: &mut Vec<T>, kept: usize) {
    list.clear();
    list.shrink_to(kept);
}

/// A place in a trace: what a span opened there hangs under.
///
/// Reads and prints as a W3C `traceparent`, to cross processes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Context {
    pub trace_id: TraceId,
    pub span: SpanId,
}

impl Context {
    /// That of the current span; in a task with none open, that of the span
    /// the task was spawned under.
    pub fn current() -> Option<Self> {
        match SCOPE.get().place {
            Place::Under(context) => Some(context),
            Place::Nowhere | Place::Muted => None,
        }
    }
}

impl fmt::Display for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let trace_id = u128::from_be_bytes(self.trace_id.to_bytes());
        let span = u64::from_be_bytes(self.span.to_bytes());
        write!(f, "00-{trace_id:032x}-{span:016x}-01")
    }
}

/// Not a `traceparent` this can hang a span under.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidTraceparent;

impl fmt::Display for InvalidTraceparent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid traceparent")
    }
}

impl std::error::Error for InvalidTraceparent {}

impl FromStr for Context {
    type Err = InvalidTraceparent;

    /// A version after `00` may append fields, which are ignored.
    fn from_str(s: &str) -> Result<Self, InvalidTraceparent> {
        /// `digits` lowercase hexadecimal digits: `from_str_radix` alone takes
        /// a sign, capitals and any length.
        fn hex(field: Option<&str>, digits: usize) -> Result<u128, InvalidTraceparent> {
            field
                .filter(|f| f.len() == digits)
                .filter(|f| f.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
                .and_then(|f| u128::from_str_radix(f, 16).ok())
                .ok_or(InvalidTraceparent)
        }

        let mut fields = s.split('-');
        let version = hex(fields.next(), 2)?;
        let trace_id = hex(fields.next(), 32)?;
        let span = hex(fields.next(), 16)?;
        hex(fields.next(), 2)?;
        let more = fields.next().is_some();
        if version == 0xff || (version == 0 && more) || trace_id == 0 || span == 0 {
            return Err(InvalidTraceparent);
        }
        Ok(Self {
            trace_id: trace_id.into(),
            span: (span as u64).into(),
        })
    }
}

/// Where the running code stands, which the tasks it spawns inherit.
#[derive(Clone, Copy)]
pub(crate) enum Place {
    Nowhere,
    Under(Context),
    /// In the collector or a task of its: exporting spans must not make more.
    Muted,
}

impl Place {
    pub(crate) fn current() -> Self {
        SCOPE.get().place
    }
}

/// What the thread is running for.
#[derive(Clone, Copy)]
struct Scope {
    span: Option<NonNull<SpanData>>,
    place: Place,
}

thread_local!(static SCOPE: Cell<Scope> = const {
    Cell::new(Scope {
        span: None,
        place: Place::Nowhere,
    })
});

/// Puts back the scope it replaced, on unwind too. Never handed out.
struct Restore(Scope);

impl Restore {
    fn after(scope: Scope) -> Self {
        Self(SCOPE.replace(scope))
    }
}

impl Drop for Restore {
    fn drop(&mut self) {
        SCOPE.set(self.0);
    }
}

/// Run `f` as a task spawned at `place`: no span is current yet, and the ones
/// it opens hang there.
pub(crate) fn in_task<R>(place: Place, f: impl FnOnce() -> R) -> R {
    let _restore = Restore::after(Scope { span: None, place });
    f()
}

/// A message as the caller gives it, formatted before any span is touched.
enum Message {
    Static(&'static str),
    Formatted(String),
}

impl Message {
    fn format(args: fmt::Arguments<'_>) -> Self {
        // A constant has nothing to format, so nothing to copy.
        if let Some(s) = args.as_str() {
            return Self::Static(s);
        }
        // Empty for a message formatted inside another: only that one allocates.
        let mut text = WORKER
            .try_with(|w| std::mem::take(&mut w.borrow_mut().scratch))
            .unwrap_or_default();
        // Fails once full, which cuts it.
        let _ = UpTo(&mut text).write_fmt(args);
        Self::Formatted(text)
    }

    fn give_back(self) {
        if let Self::Formatted(mut text) = self {
            text.clear();
            text.shrink_to(KEPT_TEXT);
            let _ = WORKER.try_with(|w| w.borrow_mut().scratch = text);
        }
    }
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

/// Records into an open span, whoever holds it.
#[derive(Clone, Copy)]
struct Recorder(NonNull<SpanData>);

impl Recorder {
    /// # Safety
    /// The span stays open for as long as the recorder is used.
    unsafe fn new(data: NonNull<SpanData>) -> Self {
        Self(data)
    }

    /// `f` must not run code of the caller's.
    #[inline]
    fn with<R>(self, f: impl FnOnce(&mut SpanData) -> R) -> R {
        // SAFETY: open, by `new`; the only reference, as none outlives a call
        // of this and `f` makes no other.
        f(unsafe { &mut *self.0.as_ptr() })
    }

    fn attr(self, key: &'static str, value: Value) {
        self.with(|d| {
            if d.attributes.len() == MAX_ATTRIBUTES {
                d.dropped_attributes += 1;
                return;
            }
            d.attributes.push(KeyValue { key, value });
        });
    }

    fn attr_str(self, key: &'static str, value: &str) {
        self.with(|d| {
            if d.attributes.len() == MAX_ATTRIBUTES {
                d.dropped_attributes += 1;
                return;
            }
            let value = Value::Str(d.copy(value));
            d.attributes.push(KeyValue { key, value });
        });
    }

    /// Counts the event as dropped if there is none.
    fn no_room_for_event(self) -> bool {
        self.with(|d| {
            let full = d.events.len() == MAX_EVENTS;
            d.dropped_events += u32::from(full);
            full
        })
    }

    fn event(self, level: Level, message: fmt::Arguments<'_>, attributes: &[(&'static str, &str)]) {
        if self.no_room_for_event() {
            return;
        }
        // The caller's code: it may record here too, or fill the span.
        let message = Message::format(message);
        let time = now();
        if self.no_room_for_event() {
            return message.give_back();
        }
        self.with(|d| {
            let text = match &message {
                Message::Static(s) => Str::Static(s),
                Message::Formatted(s) => d.copy(s),
            };
            let start = d.event_attributes.len();
            let kept = attributes.len().min(MAX_EVENT_ATTRIBUTES - start);
            for &(key, value) in &attributes[..kept] {
                let value = Value::Str(d.copy(value));
                d.event_attributes.push(KeyValue { key, value });
            }
            d.dropped_attributes += (attributes.len() - kept) as u32;
            d.events.push(Event {
                message: text,
                level,
                time,
                attributes: start as u32..(start + kept) as u32,
            });
        });
        message.give_back();
    }
}

/// An open span; dropping it ends it and hands it to the worker's collector.
///
/// Stays on its thread, whose pool it came from. One opened by the collector
/// itself records nothing.
#[derive(Debug)]
pub struct Span {
    /// From `Box::leak`, owned.
    data: Option<NonNull<SpanData>>,
    _not_send: PhantomData<*const ()>,
}

impl Span {
    /// A span under the current one, or the first of a new trace.
    pub fn new(name: &'static str, level: Level) -> Self {
        match Context::current() {
            Some(parent) => Self::under(parent, name, level),
            None => Self::root(name, level),
        }
    }

    /// The first span of a new trace.
    pub fn root(name: &'static str, level: Level) -> Self {
        let trace_id = rand::thread_rng().r#gen::<u128>().into();
        Self::open(name, level, trace_id, SpanId::INVALID)
    }

    /// A span under `parent`, which may be another task's, or a remote one.
    pub fn under(parent: Context, name: &'static str, level: Level) -> Self {
        Self::open(name, level, parent.trace_id, parent.span)
    }

    fn open(name: &'static str, level: Level, trace_id: TraceId, parent: SpanId) -> Self {
        if matches!(Place::current(), Place::Muted) {
            return Self::from_box(None);
        }
        let mut data = from_pool();
        data.trace_id = trace_id;
        data.id = rand::thread_rng().r#gen::<u64>().into();
        data.parent = parent;
        data.name = name;
        data.level = level;
        data.start = now();
        Self::from_box(Some(data))
    }

    /// What carries an event recorded at `context`, on no span.
    fn loose(context: Option<Context>, level: Level) -> Self {
        let mut data = from_pool();
        data.trace_id = context.map_or(TraceId::INVALID, |c| c.trace_id);
        data.id = SpanId::INVALID;
        data.parent = context.map_or(SpanId::INVALID, |c| c.span);
        data.name = "";
        data.level = level;
        data.loose = true;
        Self::from_box(Some(data))
    }

    fn from_box(data: Option<Box<SpanData>>) -> Self {
        Self {
            data: data.map(|data| NonNull::from(Box::leak(data))),
            _not_send: PhantomData,
        }
    }

    /// `None` if this span records nothing.
    pub fn context(&self) -> Option<Context> {
        Some(self.recorder()?.with(|d| Context {
            trace_id: d.trace_id,
            span: d.id,
        }))
    }

    /// Run `f` with this span current.
    pub fn in_scope<R>(&self, f: impl FnOnce() -> R) -> R {
        let _restore = self.context().map(|context| {
            Restore::after(Scope {
                span: self.data,
                place: Place::Under(context),
            })
        });
        f()
    }

    pub fn attr(&self, key: &'static str, value: impl Into<Value>) {
        let value = value.into();
        if let Some(span) = self.recorder() {
            span.attr(key, value);
        }
    }

    /// Like [`attr`](Self::attr), copying `value` into the span.
    pub fn attr_str(&self, key: &'static str, value: &str) {
        if let Some(span) = self.recorder() {
            span.attr_str(key, value);
        }
    }

    /// Record an event. Its message is not formatted if there is no room for it.
    pub fn event(&self, level: Level, message: fmt::Arguments<'_>) {
        self.event_with(level, message, &[]);
    }

    /// Like [`event`](Self::event), with attributes, their text copied.
    pub fn event_with(
        &self,
        level: Level,
        message: fmt::Arguments<'_>,
        attributes: &[(&'static str, &str)],
    ) {
        if let Some(span) = self.recorder() {
            span.event(level, message, attributes);
        }
    }

    fn recorder(&self) -> Option<Recorder> {
        // SAFETY: open until dropped, and every use is within a borrow of it.
        self.data.map(|data| unsafe { Recorder::new(data) })
    }
}

impl Drop for Span {
    fn drop(&mut self) {
        let Some(data) = self.data else {
            return;
        };
        // SAFETY: from a box in `from_box`, given back here only. No scope points
        // at it any more: each one borrows the span, or owns it.
        let mut data = unsafe { Box::from_raw(data.as_ptr()) };
        data.end = now();
        // The thread may be exiting, its worker gone: the span goes with it.
        let waker = WORKER.try_with(|w| w.borrow_mut().close(data));
        // Woken outside the borrow: a waker may run anything.
        if let Ok(Some(waker)) = waker {
            waker.wake();
        }
    }
}

fn from_pool() -> Box<SpanData> {
    WORKER
        .try_with(|w| w.borrow_mut().pool.pop())
        .ok()
        .flatten()
        .unwrap_or_else(|| Box::new(SpanData::empty()))
}

fn current() -> Option<Recorder> {
    // SAFETY: the scope that set it is on the stack below the caller, who uses
    // the recorder before returning to it.
    SCOPE.get().span.map(|data| unsafe { Recorder::new(data) })
}

/// Record an event on the current span. Without one it is exported on its own,
/// with the [`Context`] of the task if it was spawned under a span.
pub fn event(level: Level, message: fmt::Arguments<'_>) {
    event_with(level, message, &[]);
}

/// Like [`event`], with attributes, their text copied.
pub fn event_with(level: Level, message: fmt::Arguments<'_>, attributes: &[(&'static str, &str)]) {
    if let Some(span) = current() {
        return span.event(level, message, attributes);
    }
    let muted = matches!(Place::current(), Place::Muted);
    let exporting = WORKER.try_with(|w| w.borrow().exporting).unwrap_or(false);
    if exporting && !muted {
        Span::loose(Context::current(), level).event_with(level, message, attributes);
    }
}

/// Add an attribute to the current span; nothing without one.
pub fn attr(key: &'static str, value: impl Into<Value>) {
    let value = value.into();
    if let Some(span) = current() {
        span.attr(key, value);
    }
}

/// Like [`attr`], copying `value` into the span.
pub fn attr_str(key: &'static str, value: &str) {
    if let Some(span) = current() {
        span.attr_str(key, value);
    }
}

/// Run a future inside a span.
pub trait Instrument: Future + Sized {
    /// `span` is current whenever the future is polled, or dropped, and ends
    /// with it.
    fn instrument(self, span: Span) -> Instrumented<Self> {
        Instrumented {
            future: Some(self),
            span: Some(span),
        }
    }
}

impl<F: Future> Instrument for F {}

/// See [`Instrument::instrument`].
#[pin_project(PinnedDrop)]
pub struct Instrumented<F> {
    #[pin]
    future: Option<F>,
    /// `None` once the future is over: the span does not wait for the drop.
    span: Option<Span>,
}

impl<F: Future> Future for Instrumented<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<F::Output> {
        let mut this = self.project();
        let span = this.span.as_ref().expect("polled after completion");
        let output = ready!(span.in_scope(|| {
            let future = this.future.as_mut().as_pin_mut().expect("still running");
            let output = future.poll(cx);
            if output.is_ready() {
                this.future.set(None);
            }
            output
        }));
        *this.span = None;
        Poll::Ready(output)
    }
}

#[pinned_drop]
impl<F> PinnedDrop for Instrumented<F> {
    fn drop(self: Pin<&mut Self>) {
        let mut this = self.project();
        if let Some(span) = this.span {
            span.in_scope(|| this.future.set(None));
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
    /// Memory of `ended`, up to [`MAX_WAITING`].
    waiting: usize,
    /// Spans and loose events that found no room there, since the last batch.
    dropped: u64,
    /// The last batch's list, emptied, to become `ended` again.
    spare: Vec<Box<SpanData>>,
    /// Where a message is formatted, empty between two.
    scratch: String,
    exporting: bool,
    /// No batch is coming after the spans already there.
    closing: bool,
    exporter: Option<Waker>,
}

thread_local!(static WORKER: RefCell<Worker> = const {
    RefCell::new(Worker {
        pool: Vec::new(),
        ended: Vec::new(),
        waiting: 0,
        dropped: 0,
        spare: Vec::new(),
        scratch: String::new(),
        exporting: false,
        closing: false,
        exporter: None,
    })
});

impl Worker {
    fn close(&mut self, data: Box<SpanData>) -> Option<Waker> {
        if !self.exporting {
            self.recycle(data);
            return None;
        }
        let bytes = data.bytes();
        if self.waiting + bytes > MAX_WAITING {
            self.dropped += 1;
            self.recycle(data);
            return None;
        }
        self.waiting += bytes;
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
        self.waiting = 0;
        let spare = std::mem::take(&mut self.spare);
        Some(Batch {
            records: std::mem::replace(&mut self.ended, spare),
            dropped: std::mem::take(&mut self.dropped),
            _not_send: PhantomData,
        })
    }
}

/// Where a worker's spans go. Each worker has its own.
pub trait Collector {
    /// Called with everything ended since the last call returned. Nothing this
    /// or the tasks it spawns record is exported in turn.
    fn export(&mut self, batch: &Batch) -> impl Future<Output = ()>;
}

/// Run `root`, exporting this thread's spans through `collector`.
///
/// Meant for the runtime's root future: once it is over, waits up to five
/// seconds for what already ended to be exported. Panics if the thread's spans
/// are exported already.
pub async fn traced<C: Collector + 'static, F: Future>(mut collector: C, root: F) -> F::Output {
    let exporter = Exporter::install();
    let mut export = in_task(Place::Muted, || {
        crate::spawn(async move {
            while let Some(batch) = next_batch().await {
                collector.export(&batch).await;
            }
        })
    });
    let output = root.await;
    exporter.close();
    if timeout(FLUSH_TIMEOUT, &mut export).await.is_err() {
        export.kill();
        // The scheduler drops it on its next pass.
        crate::yield_now().await;
    }
    output
}

/// Everything ended since the last batch, once there is something; `None` once
/// the exporter is closing and all of it was given.
async fn next_batch() -> Option<Batch> {
    poll_fn(|cx| {
        WORKER.with_borrow_mut(|w| match w.take() {
            Some(batch) => Poll::Ready(Some(batch)),
            None if w.closing => Poll::Ready(None),
            None => {
                w.exporter = Some(cx.waker().clone());
                Poll::Pending
            }
        })
    })
    .await
}

/// Keeps the spans ended on this thread for a collector; without one they are
/// discarded. [`traced`] is this and the task that reads them.
pub struct Exporter {
    _not_send: PhantomData<*const ()>,
}

impl Exporter {
    /// Panics if this thread already has one.
    pub fn install() -> Self {
        WORKER.with_borrow_mut(|w| {
            assert!(!w.exporting, "this thread already exports its spans");
            w.exporting = true;
            w.closing = false;
        });
        Self {
            _not_send: PhantomData,
        }
    }

    pub fn try_next(&self) -> Option<Batch> {
        WORKER.with_borrow_mut(Worker::take)
    }

    fn close(&self) {
        let waker = WORKER.with_borrow_mut(|w| {
            w.closing = true;
            w.exporter.take()
        });
        if let Some(waker) = waker {
            waker.wake();
        }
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

/// Ended spans, and events recorded outside any; dropping it gives their memory
/// back to the thread's pool.
pub struct Batch {
    records: Vec<Box<SpanData>>,
    dropped: u64,
    _not_send: PhantomData<*const ()>,
}

/// An event recorded outside any span.
pub struct LooseEvent<'a> {
    /// The span its task was spawned under.
    pub context: Option<Context>,
    pub event: &'a Event,
    /// What reads its text and attributes; no more of a span than that.
    pub data: &'a SpanData,
}

impl Batch {
    /// In the order they ended.
    pub fn spans(&self) -> impl Iterator<Item = &SpanData> {
        self.records.iter().filter(|r| !r.loose).map(|r| &**r)
    }

    pub fn events(&self) -> impl Iterator<Item = LooseEvent<'_>> {
        let loose = self.records.iter().filter(|r| r.loose);
        loose.flat_map(|data| {
            data.events.iter().map(|event| LooseEvent {
                context: (data.trace_id != TraceId::INVALID).then_some(Context {
                    trace_id: data.trace_id,
                    span: data.parent,
                }),
                event,
                data,
            })
        })
    }

    /// Spans and loose events lost since the last batch, the collector being
    /// too far behind.
    pub fn dropped(&self) -> u64 {
        self.dropped
    }
}

impl Drop for Batch {
    fn drop(&mut self) {
        let mut records = std::mem::take(&mut self.records);
        let _ = WORKER.try_with(|w| {
            let mut w = w.borrow_mut();
            records.drain(..).for_each(|r| w.recycle(r));
            records.shrink_to(MAX_POOLED);
            w.spare = records;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(span: &SpanData, value: Value) -> &str {
        match value {
            Value::Str(s) => span.str(s),
            other => panic!("not text: {other:?}"),
        }
    }

    #[test]
    fn a_span_reads_back_what_it_recorded() {
        let exporter = Exporter::install();
        let outer = Span::root("outer", Level::Info);
        let inner = Span::under(outer.context().unwrap(), "inner", Level::Info);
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
        let outer_id = outer.context().unwrap().span;
        drop(outer);
        drop(inner);

        let batch = exporter.try_next().unwrap();
        let [outer, inner] = batch.spans().collect::<Vec<_>>()[..] else {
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
        let span = Span::root("large", Level::Info);
        for _ in 0..100 {
            span.attr_str("k", &"x".repeat(100));
            span.event_with(Level::Info, format_args!("e"), &[("k", "v")]);
        }
        let address = span.data;
        drop(span);
        drop(exporter.try_next());

        let span = Span::root("next", Level::Info);
        assert_eq!(span.data, address, "not recycled");
        span.recorder().unwrap().with(|data| {
            assert!(data.attributes.is_empty() && data.events.is_empty());
            assert!(data.event_attributes.is_empty() && data.text.is_empty());
            assert!(data.text.capacity() <= KEPT_TEXT);
            assert!(data.attributes.capacity() <= KEPT_ATTRIBUTES);
            assert!(data.events.capacity() <= KEPT_EVENTS);
        });
    }

    #[test]
    fn text_past_the_limit_is_cut_on_a_character() {
        let span = Span::root("s", Level::Info);
        span.attr_str("a", &"x".repeat(MAX_TEXT - 1));
        span.attr_str("b", "é");
        span.event(Level::Info, format_args!("{}", String::from("late")));
        span.recorder().unwrap().with(|data| {
            assert_eq!(text(data, data.attributes[1].value), "");
            assert_eq!(data.str(data.events[0].message), "l");
        });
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

    /// Polls `future` to its end, `between` running after each pending poll.
    fn drive<F: Future>(future: F, mut between: impl FnMut()) -> F::Output {
        let mut future = std::pin::pin!(future);
        let mut cx = TaskContext::from_waker(Waker::noop());
        loop {
            match future.as_mut().poll(&mut cx) {
                Poll::Ready(output) => return output,
                Poll::Pending => between(),
            }
        }
    }

    /// Pending `n` times.
    async fn turns(mut n: u32) {
        poll_fn(|_| match n {
            0 => Poll::Ready(()),
            _ => {
                n -= 1;
                Poll::Pending
            }
        })
        .await
    }

    fn named<'a>(batch: &'a Batch, name: &str) -> &'a SpanData {
        batch.spans().find(|s| s.name == name).expect(name)
    }

    fn messages(span: &SpanData) -> Vec<&str> {
        span.events.iter().map(|e| span.str(e.message)).collect()
    }

    fn say(what: &str) {
        event(Level::Info, format_args!("{what}"));
    }

    /// Two futures polled by one task: each records on its own span, and
    /// neither hangs under the other.
    #[test]
    fn concurrent_futures_keep_to_their_own_span() {
        let exporter = Exporter::install();
        let request = Span::root("request", Level::Info);
        let id = request.context().unwrap().span;
        let query = |name: &'static str, n: u32| {
            async move {
                say(name);
                turns(n).await;
                say(name);
            }
            .instrument(Span::new(name, Level::Info))
        };
        drive(
            async {
                let mut a = std::pin::pin!(query("a", 1));
                let mut b = std::pin::pin!(query("b", 3));
                let (mut a_done, mut b_done) = (false, false);
                poll_fn(|cx| {
                    a_done = a_done || a.as_mut().poll(cx).is_ready();
                    b_done = b_done || b.as_mut().poll(cx).is_ready();
                    say("request");
                    if a_done && b_done {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                })
                .await;
            }
            .instrument(request),
            || assert_eq!(Context::current(), None),
        );

        let batch = exporter.try_next().unwrap();
        for name in ["a", "b"] {
            let span = named(&batch, name);
            assert_eq!(span.parent, id);
            assert_eq!(messages(span), [name, name]);
        }
        assert_eq!(messages(named(&batch, "request")), ["request"; 4]);
        // Ended when its future did, not when it was dropped with the other's.
        assert_eq!(batch.spans().next().unwrap().name, "a");
    }

    #[test]
    fn scopes_nest_and_unwind() {
        let exporter = Exporter::install();
        say("nowhere");
        let outer = Span::new("outer", Level::Info);
        outer.in_scope(|| {
            let inner = Span::new("inner", Level::Info);
            let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                inner.in_scope(|| {
                    say("in");
                    std::panic::resume_unwind(Box::new(()));
                })
            }));
            assert!(unwound.is_err());
            drop(inner);
            say("out");
            attr("k", 1i64);
        });
        assert_eq!(Context::current(), None);
        drop(outer);

        let batch = exporter.try_next().unwrap();
        let (outer, inner) = (named(&batch, "outer"), named(&batch, "inner"));
        assert_eq!(messages(outer), ["out"]);
        assert_eq!(messages(inner), ["in"]);
        assert_eq!(outer.attributes.len(), 1);
        assert_eq!(inner.parent, outer.id);
    }

    /// Records on the current span while being formatted into it, enough to
    /// move everything the outer event may point at.
    struct Chatty;

    impl fmt::Display for Chatty {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("<")?;
            for _ in 0..50 {
                attr_str("from", "a display, at some length");
                event_with(Level::Info, format_args!("{}", 7), &[("k", "v")]);
            }
            f.write_str(">")
        }
    }

    #[test]
    fn a_display_may_record_on_the_span_it_is_written_to() {
        let exporter = Exporter::install();
        let span = Span::root("s", Level::Info);
        span.in_scope(|| event_with(Level::Info, format_args!("{Chatty}"), &[("last", "one")]));
        drop(span);

        let batch = exporter.try_next().unwrap();
        let span = named(&batch, "s");
        assert_eq!((span.events.len(), span.attributes.len()), (51, 50));
        let last = &span.events[50];
        assert_eq!(span.str(last.message), "<>");
        assert_eq!(span.event_attributes(last)[0].key, "last");
        assert_eq!(span.str(span.events[0].message), "7");
    }

    #[test]
    fn a_display_that_fills_the_span_leaves_no_room_for_its_event() {
        let span = Span::root("s", Level::Info);
        // 50 events each time, then the one they come from.
        span.in_scope(|| (0..3).for_each(|_| event(Level::Info, format_args!("{Chatty}"))));
        span.recorder().unwrap().with(|d| {
            assert_eq!(d.events.len(), MAX_EVENTS);
            assert_eq!(d.dropped_events as usize, 3 * 51 - MAX_EVENTS);
        });
    }

    /// Speaks when dropped.
    struct Last;

    impl Drop for Last {
        fn drop(&mut self) {
            say("dropped");
        }
    }

    #[test]
    fn a_future_is_dropped_inside_its_span() {
        let exporter = Exporter::install();
        let held = |n| {
            async move {
                let _last = Last;
                turns(n).await;
            }
            .instrument(Span::root("s", Level::Info))
        };
        // Cancelled half way, never polled, then run to its end.
        let mut cancelled = Box::pin(held(1));
        let mut cx = TaskContext::from_waker(Waker::noop());
        assert!(cancelled.as_mut().poll(&mut cx).is_pending());
        drop(cancelled);
        drop(held(1));
        drive(held(1), || ());

        let batch = exporter.try_next().unwrap();
        let said: Vec<_> = batch.spans().map(messages).collect();
        assert_eq!(said, [vec!["dropped"], vec![], vec!["dropped"]]);
        assert_eq!(Context::current(), None);
    }

    #[cfg(feature = "simulation")]
    #[test]
    fn a_task_hangs_its_spans_under_the_one_it_was_spawned_in() {
        use crate::deterministic_testing::FakeRing;
        use crate::runtime::RuntimeInner;

        let (fake, _handle) = FakeRing::builder().virtual_time().build();
        RuntimeInner::simulated(fake).block_on::<(), _>(
            async {
                let exporter = Exporter::install();
                let request = Span::new("request", Level::Info);
                let id = request.context().unwrap();
                let (task, killed) = request.in_scope(|| {
                    let task = crate::spawn(async {
                        say("between spans");
                        crate::yield_now().await;
                        let span = Span::new("task", Level::Info);
                        crate::spawn(async {}.instrument(Span::under(
                            span.context().unwrap(),
                            "grandchild",
                            Level::Info,
                        )))
                        .await;
                    });
                    let killed = crate::spawn(
                        async {
                            let _last = Last;
                            std::future::pending::<()>().await;
                        }
                        .instrument(Span::new("killed", Level::Info)),
                    );
                    (task, killed)
                });
                // The parent ends first: its tasks only kept where it was.
                drop(request);
                task.await;
                killed.kill();
                crate::yield_now().await;
                crate::yield_now().await;

                let batch = exporter.try_next().unwrap();
                assert!(batch.spans().all(|s| s.trace_id == id.trace_id));
                assert_eq!(named(&batch, "task").parent, id.span);
                assert_eq!(named(&batch, "grandchild").parent, named(&batch, "task").id);
                assert_eq!(messages(named(&batch, "killed")), ["dropped"]);
                assert!(named(&batch, "request").events.is_empty());
                let [loose] = &batch.events().collect::<Vec<_>>()[..] else {
                    panic!("one loose event")
                };
                assert_eq!(loose.context, Some(id));
                assert_eq!(loose.data.str(loose.event.message), "between spans");
                assert_eq!(Context::current(), None);
            },
            |run| run(),
        );
    }

    #[test]
    fn what_a_span_has_no_room_for_is_counted() {
        let span = Span::root("s", Level::Info);
        for i in 0..MAX_EVENTS + 5 {
            span.attr("k", i as i64);
            span.attr_str("k", "v");
            span.event_with(Level::Info, format_args!("{i}"), &[("k", "v"); 10]);
        }
        span.recorder().unwrap().with(|d| {
            assert_eq!((d.attributes.len(), d.events.len()), (128, 128));
            assert_eq!(d.dropped_events, 5);
            assert_eq!(d.event_attributes.len(), MAX_EVENT_ATTRIBUTES);
            let recorded = 2 * (MAX_EVENTS + 5) + 10 * MAX_EVENTS;
            let kept = MAX_ATTRIBUTES + MAX_EVENT_ATTRIBUTES;
            assert_eq!(d.dropped_attributes as usize, recorded - kept);
            assert!(d.event_attributes(d.events.last().unwrap()).is_empty());
        });
    }

    #[test]
    fn a_collector_that_falls_behind_loses_the_newest_and_is_told() {
        let exporter = Exporter::install();
        let large = "x".repeat(MAX_TEXT);
        let fit = MAX_WAITING / MAX_TEXT;
        for _ in 0..fit + 10 {
            Span::root("s", Level::Info).attr_str("k", &large);
        }
        say("too late");
        let batch = exporter.try_next().unwrap();
        let kept = batch.spans().count();
        assert!(kept < fit && kept > fit / 2, "kept {kept}");
        // The event is small enough to fit where a span did not.
        let recorded = kept + batch.events().count() + batch.dropped() as usize;
        assert_eq!(recorded, fit + 10 + 1);
        drop(batch);

        // Room again, and the count started over.
        drop(Span::root("next", Level::Info));
        let batch = exporter.try_next().unwrap();
        assert_eq!((batch.spans().count(), batch.dropped()), (1, 0));
    }

    #[test]
    fn an_event_outside_any_span_is_exported_on_its_own() {
        say("nobody listens");
        let exporter = Exporter::install();
        let who = String::from("disk");
        event_with(Level::Error, format_args!("{who} full"), &[("path", "/")]);
        drop(Span::root("s", Level::Info));

        let batch = exporter.try_next().unwrap();
        assert_eq!(batch.spans().count(), 1);
        let events: Vec<_> = batch.events().collect();
        let [
            LooseEvent {
                context: None,
                event,
                data,
            },
        ] = events[..]
        else {
            panic!("one event, of no trace")
        };
        assert_eq!(data.str(event.message), "disk full");
        assert!(matches!(event.level, Level::Error));
        assert_eq!(text(data, data.event_attributes(event)[0].value), "/");
    }

    #[test]
    fn a_context_crosses_as_a_traceparent() {
        let context = Span::root("s", Level::Info).context().unwrap();
        assert_eq!(context.to_string().parse(), Ok(context));

        let (trace, span) = ("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331");
        let parse = |s: String| s.parse::<Context>();
        assert!(parse(format!("00-{trace}-{span}-00")).is_ok());
        assert!(parse(format!("01-{trace}-{span}-01-later")).is_ok());
        for invalid in [
            format!("00-{trace}-{span}-01-more"),
            format!("ff-{trace}-{span}-01"),
            format!("00-{trace}-{span}"),
            format!("00-{}-{span}-01", "0".repeat(32)),
            format!("00-{trace}-{}-01", "0".repeat(16)),
            format!("00-{}-{span}-01", trace.to_uppercase()),
            format!("00-+{}-{span}-01", &trace[1..]),
            "00-+1-2".to_string(),
            String::new(),
        ] {
            assert_eq!(parse(invalid.clone()), Err(InvalidTraceparent), "{invalid}");
        }
    }

    #[cfg(feature = "simulation")]
    mod exporting {
        use std::cell::Cell;
        use std::rc::Rc;

        use super::*;
        use crate::deterministic_testing::FakeRing;
        use crate::runtime::RuntimeInner;
        use crate::runtime::time::Sleep;

        fn simulated<F: Future>(root: F) -> F::Output {
            let (fake, _handle) = FakeRing::builder().virtual_time().build();
            RuntimeInner::simulated(fake).block_on::<(), _>(root, |run| run())
        }

        /// Takes `delay` per batch, and records spans of its own.
        struct Names {
            seen: Rc<RefCell<Vec<&'static str>>>,
            delay: Duration,
        }

        impl Collector for Names {
            async fn export(&mut self, batch: &Batch) {
                say("the collector talks");
                crate::spawn(async {
                    say("so does its task");
                    Span::new("export", Level::Info).in_scope(|| say("exported"));
                })
                .instrument(Span::new("batch", Level::Info))
                .await;
                assert_eq!(batch.events().count(), 0);
                if !self.delay.is_zero() {
                    Sleep::during(self.delay).await;
                }
                self.seen.borrow_mut().extend(batch.spans().map(|s| s.name));
            }
        }

        #[test]
        fn the_last_spans_are_exported_and_the_collectors_own_are_not() {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let names = Names {
                seen: seen.clone(),
                delay: Duration::from_millis(100),
            };
            let output = simulated(traced(names, async {
                drop(Span::new("first", Level::Info));
                Sleep::during(Duration::from_millis(50)).await;
                // While the first batch is on its way.
                drop(Span::new("second", Level::Info));
                async {}.instrument(Span::new("last", Level::Info)).await;
                7
            }));
            assert_eq!(output, 7);
            assert_eq!(seen.take(), ["first", "second", "last"]);
            WORKER.with_borrow(|w| assert!(!w.exporting && w.ended.is_empty()));
        }

        struct Stuck(Rc<Cell<bool>>);

        impl Collector for Stuck {
            async fn export(&mut self, _: &Batch) {
                std::future::pending().await
            }
        }

        impl Drop for Stuck {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }

        #[test]
        fn a_stuck_collector_holds_the_end_for_five_seconds() {
            let dropped = Rc::new(Cell::new(false));
            // Twice: the first leaves the thread able to export again.
            for _ in 0..2 {
                dropped.set(false);
                let waited = simulated(async {
                    let start = crate::runtime::now();
                    traced(Stuck(dropped.clone()), async {
                        drop(Span::new("s", Level::Info));
                    })
                    .await;
                    crate::runtime::now().duration_since(start).unwrap()
                });
                assert!(waited >= FLUSH_TIMEOUT && waited < FLUSH_TIMEOUT * 2);
                assert!(dropped.get());
            }
        }
    }

    #[cfg(not(miri))]
    mod cost;
}
