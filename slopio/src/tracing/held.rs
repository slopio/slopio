//! The spans of traces that are only kept if they turn out to be worth it, see
//! [`Sampling::AtEnd`](super::Sampling::AtEnd).

#![forbid(unsafe_code)]
#![allow(clippy::vec_box)]

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, SystemTime};

use super::data::{SpanData, SpanId, TraceId};

/// Memory of the ended spans of traces not decided on, at most.
pub(super) const MAX_HELD: usize = 8 * 1024 * 1024;

/// Traces decided to be kept whose later spans are still recognised, once none
/// is open: a detached task may open more.
pub(super) const MAX_REMEMBERED: usize = 1024;

/// Emptied lists kept for the traces to come, and the length each keeps.
const MAX_LISTS: usize = 256;
const KEPT_RECORDS: usize = 256;

/// Why a span is recorded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Recorded {
    Kept,
    /// Its trace may be kept, or forgotten.
    Held,
}

/// What becomes of a span that ended, and with it of its trace.
pub(super) enum Ended {
    /// Nothing yet.
    Held,
    /// To export, in the order they ended. `lost` more had found no room.
    Kept {
        records: Vec<Box<SpanData>>,
        last: Box<SpanData>,
        lost: u64,
    },
    Forgotten {
        records: Vec<Box<SpanData>>,
        last: Box<SpanData>,
    },
}

#[derive(Default)]
pub(super) struct Held {
    /// `None` until one is held: a map cannot be made in a constant.
    traces: Option<HashMap<TraceId, Trace>>,
    /// Memory of all their records, up to [`MAX_HELD`].
    bytes: usize,
    /// The kept traces whose held spans have all ended, oldest first.
    remembered: VecDeque<TraceId>,
    lists: Vec<Vec<Box<SpanData>>>,
}

struct Trace {
    /// Decided: it is exported.
    kept: bool,
    /// In `remembered`.
    remembered: bool,
    /// Spans held and still open. Unless kept, the trace goes with the last.
    open: u32,
    /// The span that started it here, while open.
    first: Option<(SpanId, SystemTime)>,
    /// The setting it started with, until told otherwise.
    slower_than: Duration,
    records: Vec<Box<SpanData>>,
    bytes: usize,
    lost: u64,
}

impl Held {
    pub(super) const fn new() -> Self {
        Self {
            traces: None,
            bytes: 0,
            remembered: VecDeque::new(),
            lists: Vec::new(),
        }
    }

    pub(super) fn contains(&self, trace_id: TraceId) -> bool {
        self.traces
            .as_ref()
            .is_some_and(|t| t.contains_key(&trace_id))
    }

    /// Nothing for a trace not held, or already decided on.
    pub(super) fn set_slower_than(&mut self, trace_id: TraceId, slower_than: Duration) {
        let trace = self.traces.as_mut().and_then(|t| t.get_mut(&trace_id));
        if let Some(trace) = trace {
            trace.slower_than = slower_than;
        }
    }

    /// A span opens in a trace not kept from its start. `None` if it is not to
    /// be recorded: neither is its trace, nor with `slower_than` is it to be.
    pub(super) fn open(
        &mut self,
        trace_id: TraceId,
        id: SpanId,
        start: SystemTime,
        slower_than: Option<Duration>,
    ) -> Option<Recorded> {
        if slower_than.is_none() && self.traces.is_none() {
            return None;
        }
        let traces = self.traces.get_or_insert_default();
        if let Some(trace) = traces.get_mut(&trace_id) {
            if trace.kept {
                return Some(Recorded::Kept);
            }
            trace.open += 1;
            return Some(Recorded::Held);
        }
        let trace = Trace {
            kept: false,
            remembered: false,
            open: 1,
            first: Some((id, start)),
            slower_than: slower_than?,
            records: self.lists.pop().unwrap_or_default(),
            bytes: 0,
            lost: 0,
        };
        traces.insert(trace_id, trace);
        Some(Recorded::Held)
    }

    /// A span opened as [`Recorded::Held`] ends, or an event outside any is
    /// recorded in a trace not kept from its start.
    pub(super) fn close(&mut self, mut data: Box<SpanData>) -> Ended {
        let trace_id = data.trace_id;
        let traces = self.traces.get_or_insert_default();
        let Some(trace) = traces.get_mut(&trace_id) else {
            // Not held, or by an exporter that is gone.
            let (records, last) = (Vec::new(), data);
            return if last.loose && last.warned {
                let lost = 0;
                Ended::Kept {
                    records,
                    last,
                    lost,
                }
            } else {
                Ended::Forgotten { records, last }
            };
        };

        let lasted = |start| data.end.duration_since(start).unwrap_or_default();
        let slow = trace.first.is_some_and(|(_, s)| lasted(s) >= trace.slower_than)
            // Another request of the same caller's trace.
            || (!data.loose && data.parent_is_remote && lasted(data.start) >= trace.slower_than);
        if !data.loose {
            // Short of one if it was opened under an exporter that is gone.
            trace.open = trace.open.saturating_sub(1);
            trace.first.take_if(|(id, _)| *id == data.id);
        }

        if trace.kept || slow || data.is_alarming() {
            trace.kept = true;
            data.sampled = true;
            let mut records = std::mem::take(&mut trace.records);
            records.iter_mut().for_each(|r| r.sampled = true);
            self.bytes -= std::mem::take(&mut trace.bytes);
            let lost = std::mem::take(&mut trace.lost);
            if trace.open == 0 && !trace.remembered {
                trace.remembered = true;
                self.remember(trace_id);
            }
            return Ended::Kept {
                records,
                last: data,
                lost,
            };
        }
        if trace.open == 0 {
            let trace = traces.remove(&trace_id).expect("just found");
            self.bytes -= trace.bytes;
            return Ended::Forgotten {
                records: trace.records,
                last: data,
            };
        }

        let bytes = data.bytes();
        // No more than what is left for others: a trace that never ends cannot
        // take it all, and one that starts always finds room.
        if trace.bytes + bytes > MAX_HELD.saturating_sub(self.bytes + bytes) {
            trace.lost += 1;
            return Ended::Forgotten {
                records: Vec::new(),
                last: data,
            };
        }
        trace.bytes += bytes;
        self.bytes += bytes;
        trace.records.push(data);
        Ended::Held
    }

    fn remember(&mut self, trace_id: TraceId) {
        self.remembered.push_back(trace_id);
        if self.remembered.len() <= MAX_REMEMBERED {
            return;
        }
        let oldest = self.remembered.pop_front().expect("not empty");
        self.traces.get_or_insert_default().remove(&oldest);
    }

    /// The size the table of traces ends at. Full, it grows once more when the
    /// marks its removals leave have used it up, at a moment its random hashing
    /// decides; from twice what it holds, it clears them in place.
    #[cfg(test)]
    pub(super) fn grow_to_the_last(&mut self) {
        let traces = self.traces.get_or_insert_default();
        traces.reserve(2 * (MAX_REMEMBERED + 1));
    }

    /// The list of an [`Ended`], emptied.
    pub(super) fn give_back(&mut self, mut records: Vec<Box<SpanData>>) {
        if records.capacity() > 0 && self.lists.len() < MAX_LISTS {
            records.shrink_to(KEPT_RECORDS);
            self.lists.push(records);
        }
    }
}
