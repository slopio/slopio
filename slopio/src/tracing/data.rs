//! What a span holds. It is the arena of all of it: dynamic text sits end to end
//! in one `String`, and what refers to it keeps a position, not a reference.

use std::ops::Range;
use std::time::SystemTime;

use super::{Context, Level};

/// Text one span holds at most; what goes past it is cut.
pub(super) const MAX_TEXT: usize = 64 * 1024;
/// Attributes, events and links one span holds at most, as OpenTelemetry has them.
pub(super) const MAX_ATTRIBUTES: usize = 128;
pub(super) const MAX_EVENTS: usize = 128;
pub(super) const MAX_LINKS: usize = 128;
/// Attributes of all its events together.
pub(super) const MAX_EVENT_ATTRIBUTES: usize = 1024;

/// What a recycled span keeps: past this, a large one gives its memory back.
pub(super) const KEPT_TEXT: usize = 1024;
pub(super) const KEPT_ATTRIBUTES: usize = 32;
pub(super) const KEPT_EVENTS: usize = 16;
pub(super) const KEPT_LINKS: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct TraceId([u8; 16]);

impl TraceId {
    pub const INVALID: Self = Self([0; 16]);

    pub fn to_bytes(self) -> [u8; 16] {
        self.0
    }
}

impl From<u128> for TraceId {
    fn from(v: u128) -> Self {
        Self(v.to_be_bytes())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct SpanId([u8; 8]);

impl SpanId {
    pub const INVALID: Self = Self([0; 8]);

    pub fn to_bytes(self) -> [u8; 8] {
        self.0
    }
}

impl From<u64> for SpanId {
    fn from(v: u64) -> Self {
        Self(v.to_be_bytes())
    }
}

/// Which side of a call a span is, `Internal` for none.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SpanKind {
    #[default]
    Internal,
    Server,
    Client,
    Producer,
    Consumer,
}

#[derive(Clone, Copy, Debug, Default)]
pub enum Status {
    #[default]
    Unset,
    Ok,
    Error(Str),
}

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
    pub(super) attributes: Range<u32>,
}

/// What a span recorded, as an exporter reads it.
///
/// Its text cannot outlive it:
///
/// ```compile_fail,E0505
/// use slopio::tracing::{Exporter, Value};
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
    /// The parent came from another process.
    pub parent_is_remote: bool,
    pub kind: SpanKind,
    pub status: Status,
    pub name: &'static str,
    pub level: Level,
    pub start: SystemTime,
    pub end: SystemTime,
    pub attributes: Vec<KeyValue>,
    pub events: Vec<Event>,
    /// Spans this one relates to without being under them.
    pub links: Vec<Context>,
    /// Attributes, its events' included, and events left out for want of room.
    pub dropped_attributes: u32,
    pub dropped_events: u32,
    pub dropped_links: u32,
    /// Those of every event, one event's after another's.
    pub(super) event_attributes: Vec<KeyValue>,
    pub(super) text: String,
    /// Not a span: the carrier of one event recorded outside any.
    pub(super) loose: bool,
    /// The trace is kept. If not, the worker still has to decide.
    pub(super) sampled: bool,
    /// A warning or an error was recorded, even with no room left for it.
    pub(super) warned: bool,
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

    pub(super) fn empty() -> Self {
        Self {
            trace_id: TraceId::INVALID,
            id: SpanId::INVALID,
            parent: SpanId::INVALID,
            parent_is_remote: false,
            kind: SpanKind::Internal,
            status: Status::Unset,
            name: "",
            level: Level::Off,
            start: SystemTime::UNIX_EPOCH,
            end: SystemTime::UNIX_EPOCH,
            attributes: Vec::new(),
            events: Vec::new(),
            links: Vec::new(),
            dropped_attributes: 0,
            dropped_events: 0,
            dropped_links: 0,
            event_attributes: Vec::new(),
            text: String::new(),
            loose: false,
            sampled: true,
            warned: false,
        }
    }

    /// It is worth keeping the trace for this alone.
    pub(super) fn is_alarming(&self) -> bool {
        self.warned || matches!(self.status, Status::Error(_))
    }

    pub(super) fn bytes(&self) -> usize {
        size_of::<Self>()
            + self.text.capacity()
            + (self.attributes.capacity() + self.event_attributes.capacity())
                * size_of::<KeyValue>()
            + self.events.capacity() * size_of::<Event>()
            + self.links.capacity() * size_of::<Context>()
    }

    /// Append `s`, cut to the room left.
    pub(super) fn copy(&mut self, s: &str) -> Str {
        let start = self.text.len();
        let end = s.floor_char_boundary(MAX_TEXT - start);
        self.text.push_str(&s[..end]);
        Str::Dynamic {
            start: start as u32,
            len: end as u32,
        }
    }

    pub(super) fn clear(&mut self) {
        clear(&mut self.attributes, KEPT_ATTRIBUTES);
        clear(&mut self.events, KEPT_EVENTS);
        clear(&mut self.links, KEPT_LINKS);
        self.parent_is_remote = false;
        self.kind = SpanKind::Internal;
        self.status = Status::Unset;
        clear(&mut self.event_attributes, KEPT_ATTRIBUTES);
        self.text.clear();
        self.text.shrink_to(KEPT_TEXT);
        self.dropped_attributes = 0;
        self.dropped_events = 0;
        self.dropped_links = 0;
        self.loose = false;
        self.warned = false;
    }
}

fn clear<T>(list: &mut Vec<T>, kept: usize) {
    list.clear();
    list.shrink_to(kept);
}
