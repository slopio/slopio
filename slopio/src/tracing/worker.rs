//! What a thread does with its spans once they end: a queue to the collector,
//! and a pool they come back to.

#![forbid(unsafe_code)]
// Boxed so that a span moves as one pointer, from open to export to pool.
#![allow(clippy::vec_box)]

use std::cell::RefCell;
use std::future::{pending, poll_fn};
use std::marker::PhantomData;
use std::pin::pin;
use std::task::{Poll, Waker};
use std::time::{Duration, SystemTime};

use crate::runtime::TIME_DRIVER;
use crate::runtime::select::{SelectResult, select};
use crate::runtime::time::{Sleep, timeout};
use crate::task::Handle;

use super::collector::{Collector, Exporting, Failure, Signal, export_lost};
use super::context::{Context, Place, in_task};
use super::data::{Event, SpanData, SpanId, TraceId};
use super::held::{Ended, Held, Recorded};
use super::sampling;

/// Memory of the ended spans waiting for the collector, at most: one that
/// falls behind loses the newest.
pub(super) const MAX_WAITING: usize = 8 * 1024 * 1024;

/// How long [`traced`] waits for the last spans to be exported.
pub(super) const FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

/// Spans a worker keeps for reuse; the ones past it are freed.
pub(super) const MAX_POOLED: usize = 1024;

/// The runtime's cached clock, for spans and events alike; the system's
/// outside a runtime.
pub(super) fn now() -> SystemTime {
    TIME_DRIVER.try_with(|d| d.map_or_else(SystemTime::now, |d| d.now()))
}

/// What a thread keeps for its spans.
pub(super) struct Worker {
    /// Cleared, ready to be opened again.
    pub(super) pool: Vec<Box<SpanData>>,
    /// Ended, waiting for the exporter.
    pub(super) ended: Vec<Box<SpanData>>,
    /// Memory of `ended`, up to [`MAX_WAITING`].
    waiting: usize,
    /// Spans and loose events that found no room there, since the last batch.
    dropped: u64,
    /// Of traces not decided on yet.
    pub(super) held: Held,
    /// The last batch's list, emptied, to become `ended` again.
    spare: Vec<Box<SpanData>>,
    /// Where a message is formatted, empty between two.
    pub(super) scratch: String,
    pub(super) exporting: bool,
    /// No batch is coming after the spans already there.
    closing: bool,
    /// The collector was given up on: a batch dropped now is lost.
    abandoned: bool,
    exporter: Option<Waker>,
    /// What the wakers of the exporter's task point to; only ever compared.
    exporter_task: *const (),
}

thread_local!(pub(super) static WORKER: RefCell<Worker> = const {
    RefCell::new(Worker {
        pool: Vec::new(),
        ended: Vec::new(),
        waiting: 0,
        dropped: 0,
        held: Held::new(),
        spare: Vec::new(),
        scratch: String::new(),
        exporting: false,
        closing: false,
        abandoned: false,
        exporter: None,
        exporter_task: std::ptr::null(),
    })
});

impl Worker {
    pub(super) fn close(&mut self, data: Box<SpanData>) -> Option<Waker> {
        if !self.exporting {
            self.recycle(data);
            return None;
        }
        if data.sampled {
            self.queue(data);
        } else {
            match self.held.close(data) {
                Ended::Held => {}
                Ended::Kept {
                    mut records,
                    last,
                    lost,
                } => {
                    self.dropped += lost;
                    records.drain(..).for_each(|r| self.queue(r));
                    self.queue(last);
                    self.held.give_back(records);
                }
                Ended::Forgotten { mut records, last } => {
                    records.drain(..).for_each(|r| self.recycle(r));
                    self.recycle(last);
                    self.held.give_back(records);
                }
            }
        }
        if self.ended.is_empty() {
            return None;
        }
        self.exporter.take()
    }

    /// Whether to record a span of a trace that was not kept from its start.
    pub(super) fn open_unsampled(
        &mut self,
        trace_id: TraceId,
        id: SpanId,
        start: SystemTime,
    ) -> Option<Recorded> {
        if !self.exporting {
            return None;
        }
        self.held.open(trace_id, id, start, sampling::slower_than())
    }

    fn queue(&mut self, data: Box<SpanData>) {
        let bytes = data.bytes();
        if self.waiting + bytes > MAX_WAITING {
            self.dropped += 1;
            self.recycle(data);
            return;
        }
        self.waiting += bytes;
        self.ended.push(data);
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

/// Run `root`, exporting this thread's spans through `collector`, and its metrics
/// if it takes them.
///
/// Meant for the runtime's root future: once it is over, waits up to five
/// seconds for what already ended to be exported. Panics if the thread's spans
/// are exported already.
pub async fn traced<C: Collector + 'static, F: Future>(mut collector: C, root: F) -> F::Output {
    // First, to end last: once all that was lost is known.
    let _exporting = Exporting::start();
    let exporter = Exporter::install();
    let mut export = KillOnDrop(Some(in_task(Place::Muted, || {
        crate::spawn(async move {
            let task = poll_fn(|cx| Poll::Ready(cx.waker().data())).await;
            WORKER.with_borrow_mut(|w| w.exporter_task = task);
            let every = collector.metrics_every();
            let mut due = pin!(elapsed(every.map(first_delay)));
            loop {
                match select(due.as_mut(), next_batch()).await {
                    SelectResult::First(()) => {
                        collector.export_metrics().await;
                        due.set(elapsed(every));
                    }
                    SelectResult::Second(Some(batch)) => {
                        if batch.dropped() > 0 {
                            let why = "the collector is too slow for what is recorded";
                            export_lost(Signal::Traces, batch.dropped(), Failure::Behind, why);
                        }
                        collector.export(&batch).await;
                    }
                    SelectResult::Second(None) => break,
                }
            }
            if every.is_some() {
                collector.export_metrics().await;
            }
        })
    })));
    let output = root.await;
    exporter.close();
    let flushed = timeout(FLUSH_TIMEOUT, export.0.as_mut().expect("not dropped"));
    if flushed.await.is_err() {
        WORKER.with_borrow_mut(|w| w.abandoned = true);
        drop(export);
        // The scheduler drops it on its next pass.
        crate::yield_now().await;
    }
    output
}

/// Whether `waker` is that of the task exporting this thread's spans.
pub(crate) fn is_exporter(waker: &Waker) -> bool {
    WORKER.with_borrow(|w| !w.exporter_task.is_null() && w.exporter_task == waker.data())
}

async fn elapsed(delay: Option<Duration>) {
    match delay {
        Some(delay) => Sleep::during(delay).await,
        None => pending().await,
    }
}

/// Workers start together: each takes its own moment within the interval, the
/// golden ratio keeping any number of them apart.
fn first_delay(every: Duration) -> Duration {
    let worker = super::thread_id().unwrap_or(0);
    every.mul_f64(((worker + 1) as f64 * 0.618_034).fract())
}

/// The export of a [`traced`] dropped halfway: nothing would wake it again, nor
/// free its collector.
struct KillOnDrop(Option<Handle<()>>);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        WORKER.with_borrow_mut(|w| w.exporter_task = std::ptr::null());
        if let Some(task) = self.0.take() {
            task.kill();
        }
    }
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
            w.abandoned = false;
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
            let held = std::mem::replace(&mut w.held, Held::new());
            (w.exporter.take(), w.take(), held)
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
                    remote: data.parent_is_remote,
                    sampled: data.sampled,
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
        if WORKER.try_with(|w| w.borrow().abandoned).unwrap_or(false) {
            // Some may have got through, the answer alone being late.
            let logs = records.iter().filter(|r| r.loose).count();
            for (signal, count) in [(Signal::Traces, records.len() - logs), (Signal::Logs, logs)] {
                if count > 0 {
                    let why = "still waiting for the collector";
                    export_lost(signal, count as u64, Failure::Stopped, why);
                }
            }
        }
        let _ = WORKER.try_with(|w| {
            let mut w = w.borrow_mut();
            records.drain(..).for_each(|r| w.recycle(r));
            records.shrink_to(MAX_POOLED);
            w.spare = records;
        });
    }
}
