//! Where the running code stands: the current span, and what it hangs under.
//!
//! The pointer to the current span is sound as long as a [`Scope`] is only
//! installed while the span it names is borrowed or owned on the stack, which
//! [`Restore`] ends: see the safety notes of the [module](super).

use std::cell::Cell;
use std::fmt;
use std::ptr::NonNull;
use std::str::FromStr;

use super::data::{SpanData, SpanId, TraceId};

/// A place in a trace: what a span opened there hangs under.
///
/// Reads and prints as a W3C `traceparent`, to cross processes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Context {
    pub trace_id: TraceId,
    pub span: SpanId,
    /// Read from a `traceparent`: the span is another process's.
    pub remote: bool,
    /// The trace is kept, see [`Sampling`](super::Sampling). If not, it may still
    /// be by some of what it goes through, each on its own.
    pub sampled: bool,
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
        let sampled = u8::from(self.sampled);
        write!(f, "00-{trace_id:032x}-{span:016x}-{sampled:02x}")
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
        let flags = hex(fields.next(), 2)?;
        let more = fields.next().is_some();
        if version == 0xff || (version == 0 && more) || trace_id == 0 || span == 0 {
            return Err(InvalidTraceparent);
        }
        Ok(Self {
            trace_id: trace_id.into(),
            span: (span as u64).into(),
            remote: true,
            sampled: flags & 1 == 1,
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
pub(super) struct Scope {
    pub(super) span: Option<NonNull<SpanData>>,
    pub(super) place: Place,
}

thread_local!(pub(super) static SCOPE: Cell<Scope> = const {
    Cell::new(Scope {
        span: None,
        place: Place::Nowhere,
    })
});

/// Puts back the scope it replaced, on unwind too. Never handed out.
pub(super) struct Restore(Scope);

impl Restore {
    pub(super) fn after(scope: Scope) -> Self {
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
