//! Spans, events and their export.
//!
//! A [`Span`] owns what it records and is the arena of its text. It is made
//! current for some code with [`Span::in_scope`], or for a future with
//! [`Instrument::instrument`], and what that code records lands on it. A worker
//! hands its ended spans to its own [`Collector`], then opens them again: once
//! warm, a span allocates nothing.
//!
//! There is no guard to hold: a leaked one would leave the thread pointing at a
//! freed span, and one held across an await would claim what other futures
//! record.
//!
//! Without the `tracing` feature all of this is still there to call, and
//! compiles to nothing.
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
//! what one span holds, the ended spans waiting for the collector or for their
//! trace to be decided on, the pool.

#![deny(unsafe_op_in_unsafe_fn)]
// Nothing exports without the feature, so most of it is out of reach.
#![cfg_attr(not(feature = "tracing"), allow(dead_code))]

pub mod collector;
mod context;
mod data;
mod held;
mod id;
mod level;
mod macros;
mod sampling;
mod span;
mod worker;

#[cfg(feature = "tracing")]
pub(crate) use worker::is_exporter;

pub use collector::Collector;
pub use collector::console::ConsoleCollector;
#[cfg(feature = "local_debug_collector")]
pub use collector::local_debug_collector::{
    LocalDebugCollector, LocalDebugConfig, set_local_debug_config,
};
pub use context::{Context, InvalidTraceparent};
#[cfg(feature = "tracing")]
pub(crate) use context::{Place, in_task};
pub use data::{Event, KeyValue, SpanData, SpanId, SpanKind, Status, Str, TraceId, Value};
pub use level::{Level, STATIC_MAX_LEVEL, level_enabled};
pub use sampling::{Sampling, sampling, set_sampling, set_slower_than};
pub use span::{
    Instrument, Instrumented, Span, attr, attr_str, event, event_with, set_error, set_ok,
};
pub use worker::{Batch, Exporter, LooseEvent, traced};

/// The worker this thread runs, `None` under `main_thread`.
pub fn thread_id() -> Option<usize> {
    crate::runtime::thread_options().and_then(|o| o.thread_id)
}

#[cfg(all(test, feature = "tracing"))]
mod tests;
