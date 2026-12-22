//! Opening spans and recording into them.

use std::fmt::{self, Write};
use std::marker::PhantomData;
use std::pin::Pin;
use std::ptr::NonNull;
use std::task::{Context as TaskContext, Poll, ready};

use pin_project::{pin_project, pinned_drop};

use super::context::{Context, Place, Restore, SCOPE, Scope};
use super::data::{
    Event, KEPT_TEXT, KeyValue, MAX_ATTRIBUTES, MAX_EVENT_ATTRIBUTES, MAX_EVENTS, MAX_LINKS,
    MAX_TEXT, SpanData, SpanId, SpanKind, Status, Str, TraceId, Value,
};
use super::held::Recorded;
use super::worker::{WORKER, now};
use super::{Level, id, level_enabled, sampling};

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
pub(super) struct Recorder(NonNull<SpanData>);

impl Recorder {
    /// # Safety
    /// The span stays open for as long as the recorder is used.
    unsafe fn new(data: NonNull<SpanData>) -> Self {
        Self(data)
    }

    /// `f` must not run code of the caller's.
    #[inline]
    pub(super) fn with<R>(self, f: impl FnOnce(&mut SpanData) -> R) -> R {
        // SAFETY: open, by `new`; the only reference, as none outlives a call
        // of this and `f` makes no other.
        f(unsafe { &mut *self.0.as_ptr() })
    }

    fn attr(self, key: &'static str, value: Value) {
        self.set(key, |_| value);
    }

    /// `value` is only asked for if there is room for it.
    fn set(self, key: &'static str, value: impl FnOnce(&mut SpanData) -> Value) {
        self.with(|d| {
            let set = d.attributes.iter().position(|kv| kv.key == key);
            if set.is_none() && d.attributes.len() == MAX_ATTRIBUTES {
                d.dropped_attributes += 1;
                return;
            }
            let value = value(d);
            match set {
                Some(i) => d.attributes[i].value = value,
                None => d.attributes.push(KeyValue { key, value }),
            }
        });
    }

    fn set_error(self, message: fmt::Arguments<'_>) {
        // The caller's code, before the span is touched.
        let message = Message::format(message);
        self.with(|d| {
            d.status = Status::Error(match &message {
                Message::Static(s) => Str::Static(s),
                Message::Formatted(s) => d.copy(s),
            });
        });
        message.give_back();
    }

    fn link(self, to: Context) {
        self.with(|d| {
            if d.links.len() == MAX_LINKS {
                d.dropped_links += 1;
                return;
            }
            d.links.push(to);
        });
    }

    fn attr_str(self, key: &'static str, value: &str) {
        self.set(key, |d| Value::Str(d.copy(value)));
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
        self.with(|d| d.warned |= level <= Level::Warn);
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
/// itself records nothing, nor does one of a trace that is not
/// [kept](super::Sampling), but for its warnings and errors.
#[derive(Debug)]
#[must_use = "a span ends when it is dropped; run code in it with `in_scope` or `instrument`"]
pub struct Span {
    /// From `Box::leak`, owned.
    pub(super) data: Option<NonNull<SpanData>>,
    /// In place of `data` in a trace that is not kept: what to pass on.
    unsampled: Option<Context>,
    _not_send: PhantomData<*const ()>,
}

impl Span {
    /// A span under the current one, or the first of a new trace.
    #[inline]
    pub fn new(name: &'static str, level: Level) -> Self {
        if !level_enabled(level) {
            return Self::disabled();
        }
        match Context::current() {
            Some(parent) => Self::under(parent, name, level),
            None => Self::root(name, level),
        }
    }

    /// The first span of a new trace.
    #[inline]
    pub fn root(name: &'static str, level: Level) -> Self {
        if !level_enabled(level) {
            return Self::disabled();
        }
        Self::open(name, level, None)
    }

    /// A span under `parent`, which may be another task's, or a remote one.
    #[inline]
    pub fn under(parent: Context, name: &'static str, level: Level) -> Self {
        if !level_enabled(level) {
            return Self::disabled();
        }
        Self::open(name, level, Some(parent))
    }

    /// Records nothing, and leaves the current span as it is.
    pub const fn disabled() -> Self {
        Self {
            data: None,
            unsampled: None,
            _not_send: PhantomData,
        }
    }

    fn open(name: &'static str, level: Level, parent: Option<Context>) -> Self {
        if matches!(Place::current(), Place::Muted) {
            return Self::disabled();
        }
        let trace_id = parent.map_or_else(id::trace, |p| p.trace_id);
        let id = id::span();
        let start = now();
        let sampled = parent.map_or_else(|| sampling::keeps(trace_id), |p| p.sampled);
        let recorded = if sampled {
            Some(Recorded::Kept)
        } else {
            WORKER
                .try_with(|w| w.borrow_mut().open_unsampled(trace_id, id, start))
                .ok()
                .flatten()
        };
        let Some(recorded) = recorded else {
            // The caller's own context if there is one: should something further
            // on be recorded after all, it hangs under a span that may exist.
            let context = parent.unwrap_or(Context {
                trace_id,
                span: id,
                remote: false,
                sampled: false,
            });
            return Self {
                unsampled: Some(context),
                ..Self::disabled()
            };
        };
        let mut data = from_pool();
        data.trace_id = trace_id;
        data.id = id;
        data.parent = parent.map_or(SpanId::INVALID, |p| p.span);
        data.parent_is_remote = parent.is_some_and(|p| p.remote);
        data.name = name;
        data.level = level;
        data.start = start;
        data.sampled = recorded == Recorded::Kept;
        Self::from_box(data)
    }

    /// What carries an event recorded at `context`, on no span.
    fn loose(context: Option<Context>, level: Level) -> Self {
        let mut data = from_pool();
        data.trace_id = context.map_or(TraceId::INVALID, |c| c.trace_id);
        data.id = SpanId::INVALID;
        data.parent = context.map_or(SpanId::INVALID, |c| c.span);
        data.name = "";
        data.level = level;
        data.parent_is_remote = context.is_some_and(|c| c.remote);
        data.sampled = context.is_none_or(|c| c.sampled);
        data.loose = true;
        Self::from_box(data)
    }

    fn from_box(data: Box<SpanData>) -> Self {
        Self {
            data: Some(NonNull::from(Box::leak(data))),
            unsampled: None,
            _not_send: PhantomData,
        }
    }

    /// What to pass on for others to hang under this span; `None` if it was
    /// opened by the collector, or above the level compiled in.
    pub fn context(&self) -> Option<Context> {
        let Some(span) = self.recorder() else {
            return self.unsampled;
        };
        Some(span.with(|d| Context {
            trace_id: d.trace_id,
            span: d.id,
            remote: false,
            sampled: d.sampled,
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
        if !level_enabled(level) {
            return;
        }
        if let Some(span) = self.recorder() {
            span.event(level, message, attributes);
        } else if self.unsampled.is_some() {
            event_alone(self.unsampled, level, message, attributes);
        }
    }

    pub fn set_kind(&self, kind: SpanKind) {
        if let Some(span) = self.recorder() {
            span.with(|d| d.kind = kind);
        }
    }

    pub fn set_ok(&self) {
        if let Some(span) = self.recorder() {
            span.with(|d| d.status = Status::Ok);
        }
    }

    /// Mark the span as failed.
    pub fn set_error(&self, message: fmt::Arguments<'_>) {
        if let Some(span) = self.recorder() {
            span.set_error(message);
        }
    }

    /// Relate this span to one it is not under, such as the producer of what it
    /// consumes.
    pub fn link(&self, to: Context) {
        if let Some(span) = self.recorder() {
            span.link(to);
        }
    }

    pub(super) fn recorder(&self) -> Option<Recorder> {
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
#[inline]
pub fn event_with(level: Level, message: fmt::Arguments<'_>, attributes: &[(&'static str, &str)]) {
    if level_enabled(level) {
        record(level, message, attributes);
    }
}

fn record(level: Level, message: fmt::Arguments<'_>, attributes: &[(&'static str, &str)]) {
    if let Some(span) = current() {
        return span.event(level, message, attributes);
    }
    if !matches!(Place::current(), Place::Muted) {
        event_alone(Context::current(), level, message, attributes);
    }
}

/// Export an event that is on no span. In a trace that is not kept, nor may yet
/// be, only if it warns of something, which is worth more than the trace being
/// whole.
fn event_alone(
    context: Option<Context>,
    level: Level,
    message: fmt::Arguments<'_>,
    attributes: &[(&'static str, &str)],
) {
    let wanted = WORKER.try_with(|w| {
        let w = w.borrow();
        w.exporting
            && context
                .is_none_or(|c| c.sampled || level <= Level::Warn || w.held.contains(c.trace_id))
    });
    if wanted.unwrap_or(false) {
        Span::loose(context, level).event_with(level, message, attributes);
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

/// Mark the current span as succeeded; nothing without one.
pub fn set_ok() {
    if let Some(span) = current() {
        span.with(|d| d.status = Status::Ok);
    }
}

/// Mark the current span as failed; nothing without one.
pub fn set_error(message: fmt::Arguments<'_>) {
    if let Some(span) = current() {
        span.set_error(message);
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
