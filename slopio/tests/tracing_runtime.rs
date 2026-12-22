//! Tracing under the runtime: tasks, kills, races, timers and reads, on a
//! simulated ring.
//!
//! [`a_random_program_is_traced_as_it_ran`] draws a program from a seed, and
//! writes down as it runs what each span and event should be: its parent, its
//! trace, its times. What the collector is given must be exactly that.
//! `TRACE_SEED=<n>` replays one seed.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, SystemTime};

use slopio::deterministic_testing::{FakeRing, FakeRingHandle, ReadEvent, simulated_socket};
use slopio::io_driver::operations::sockets::recv::socket_recv;
use slopio::runtime::join::join;
use slopio::runtime::select::select;
use slopio::runtime::time::{Sleep, timeout};
use slopio::runtime::{RuntimeInner, now, spawn, spawn_next, yield_now};
use slopio::tracing::{
    self, Batch, Collector, Context, Instrument, Level, Sampling, Span, SpanData, TraceId, Value,
    set_sampling, traced,
};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn on_runtime<F: Future>(seed: u64, f: impl FnOnce(FakeRingHandle) -> F) -> F::Output {
    let (fake, handle) = FakeRing::builder().virtual_time().seed(seed).build();
    RuntimeInner::simulated(fake).block_on::<(), _>(f(handle), |run| run())
}

/// The sampling is the process's: one test at a time.
fn alone() -> MutexGuard<'static, ()> {
    static ALONE: Mutex<()> = Mutex::new(());
    let guard = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    set_sampling(Sampling::All);
    guard
}

// ---- What a collector was given --------------------------------------------

/// Everything the runtime can get wrong about a span or an event.
#[derive(Clone, Debug, PartialEq)]
struct Seen {
    context: Option<Context>,
    parent: Option<Context>,
    start: SystemTime,
    end: SystemTime,
    /// The number each event was given, and when.
    events: Vec<(u64, SystemTime)>,
}

/// By the number the program gave them. Events outside a span are numbered
/// from the same sequence.
type Trace = BTreeMap<u64, Seen>;

#[derive(Clone, Default)]
struct Keep {
    trace: Rc<RefCell<Trace>>,
    dropped: Rc<Cell<bool>>,
    /// Between two batches, so that they grow.
    delay: Duration,
}

impl Collector for Keep {
    async fn export(&mut self, batch: &Batch) {
        // None of this may show, from here or from a task.
        tracing::event(Level::Error, format_args!("collecting"));
        let own = Span::new("collector", Level::Error);
        let delay = self.delay;
        spawn(async move {
            slopio::error!("in a task of the collector");
            Sleep::during(delay).await;
        })
        .instrument(own)
        .await;

        let mut trace = self.trace.borrow_mut();
        let mut keep = |id, seen| {
            assert_eq!(trace.insert(id, seen), None, "{id} came twice");
        };
        for span in batch.spans() {
            let at = |span_id| Context {
                trace_id: span.trace_id,
                span: span_id,
                remote: false,
                sampled: true,
            };
            let Value::I64(id) = span.attributes[0].value else {
                panic!("a span the program did not number: {}", span.name)
            };
            let seen = Seen {
                context: Some(at(span.id)),
                parent: (span.parent != tracing::SpanId::INVALID).then(|| at(span.parent)),
                start: span.start,
                end: span.end,
                events: span
                    .events
                    .iter()
                    .map(|e| (number(span, e), e.time))
                    .collect(),
            };
            keep(id as u64, seen);
        }
        for loose in batch.events() {
            let seen = Seen::loose(loose.context, loose.event.time);
            keep(number(loose.data, loose.event), seen);
        }
        assert_eq!(batch.dropped(), 0);
    }
}

impl Drop for Keep {
    fn drop(&mut self) {
        self.dropped.set(true);
    }
}

fn number(data: &SpanData, event: &tracing::Event) -> u64 {
    data.str(event.message).parse().unwrap()
}

impl Seen {
    fn loose(parent: Option<Context>, time: SystemTime) -> Self {
        Self {
            context: None,
            parent,
            start: time,
            end: time,
            events: Vec::new(),
        }
    }
}

// ---- The program -----------------------------------------------------------

/// What the program did, written down beside the tracing it is checked with.
struct World {
    ring: FakeRingHandle,
    random: Cell<u64>,
    numbers: Cell<u64>,
    expected: RefCell<Trace>,
    /// Blocks not over: the program waits for its detached tasks.
    running: Cell<usize>,
}

/// Where a block of the program is written, whatever ran in between.
#[derive(Clone, Copy)]
struct Here {
    /// The span whose events are its own, by number.
    span: Option<u64>,
    /// What a span opened here hangs under.
    context: Option<Context>,
}

impl World {
    /// Splitmix64, up to `n` excluded.
    fn draw(&self, n: u64) -> u64 {
        let state = self.random.get().wrapping_add(0x9e37_79b9_7f4a_7c15);
        self.random.set(state);
        let z = (state ^ (state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }

    fn number(&self) -> u64 {
        self.numbers.set(self.numbers.get() + 1);
        self.numbers.get()
    }

    fn check(&self, here: Here) {
        assert_eq!(Context::current(), here.context, "the scope leaked");
    }

    fn event(&self, here: Here) {
        self.check(here);
        let number = self.number();
        let level = [Level::Info, Level::Warn][self.draw(2) as usize];
        tracing::event(level, format_args!("{number}"));
        let mut expected = self.expected.borrow_mut();
        let sampled = here.context.is_none_or(|c| c.sampled);
        match here.span {
            _ if !sampled && level == Level::Info => {}
            Some(span) if sampled => {
                let span = expected.get_mut(&span).unwrap();
                span.events.push((number, now()));
            }
            _ => {
                expected.insert(number, Seen::loose(here.context, now()));
            }
        }
    }

    /// A span opened `here`, and what is inside of it.
    fn open(&self, here: Here) -> (Span, Here) {
        let number = self.number();
        let (span, parent) = match self.draw(8) {
            0 => (Span::root("root", Level::Info), None),
            _ => (Span::new("span", Level::Info), here.context),
        };
        span.attr("number", number as i64);
        let context = span.context();
        let inside = Here {
            span: Some(number),
            context,
        };
        let sampled = context.unwrap().sampled;
        match parent {
            // The one time the setting counts.
            None => assert_eq!(sampled, tracing::sampling() == Sampling::All),
            Some(parent) => assert_eq!(sampled, parent.sampled),
        }
        if !sampled {
            assert!(parent.is_none() || context == parent);
            return (span, inside);
        }
        let seen = Seen {
            context,
            parent,
            start: now(),
            end: SystemTime::UNIX_EPOCH,
            events: Vec::new(),
        };
        self.expected.borrow_mut().insert(number, seen);
        (span, inside)
    }

    /// The span is over, if it was kept at all.
    fn ended(&self, here: Here) {
        if let Some(seen) = self.expected.borrow_mut().get_mut(&here.span.unwrap()) {
            seen.end = now();
        }
    }
}

/// Lives in a block: however it ends, it is still where it was written.
struct End {
    world: Rc<World>,
    here: Here,
    /// The block is all its span runs.
    ends_span: bool,
}

impl End {
    fn new(world: Rc<World>, here: Here, ends_span: bool) -> Self {
        world.running.set(world.running.get() + 1);
        Self {
            world,
            here,
            ends_span,
        }
    }
}

impl Drop for End {
    fn drop(&mut self) {
        // A second panic would abort, and hide the seed.
        if std::thread::panicking() {
            return;
        }
        self.world.event(self.here);
        if self.ends_span {
            self.world.ended(self.here);
        }
        self.world.running.set(self.world.running.get() - 1);
    }
}

type Block = Pin<Box<dyn Future<Output = ()>>>;

/// A few steps drawn at random, `depth` blocks deep at most.
fn block(world: &Rc<World>, here: Here, ends_span: bool, depth: u32) -> Block {
    let world = world.clone();
    // Out here: a block may be dropped before it is ever polled.
    let end = End::new(world.clone(), here, ends_span);
    Box::pin(async move {
        let _end = end;
        for _ in 0..=world.draw(4) {
            step(&world, here, depth).await;
            world.check(here);
        }
    })
}

/// The block as a future in a span of its own.
fn in_span(world: &Rc<World>, here: Here, depth: u32) -> impl Future<Output = ()> + 'static {
    let (span, inside) = world.open(here);
    block(world, inside, true, depth).instrument(span)
}

async fn step(world: &Rc<World>, here: Here, depth: u32) {
    // What a task spawned here starts from.
    let task = Here { span: None, ..here };
    let kinds = if depth == 0 { 5 } else { 13 };
    // While spans are open. All or none: the trace ids are not the seed's.
    if world.draw(8) == 0 {
        let one_in = u32::from(world.draw(3) > 0);
        set_sampling(Sampling::AtStart { one_in });
    }
    match world.draw(kinds) {
        0 => world.event(here),
        1 => yield_now().await,
        2 => Sleep::during(ms(world.draw(80))).await,
        3 => {
            let (span, inside) = world.open(here);
            span.in_scope(|| world.event(inside));
            world.check(here);
            drop(span);
            world.ended(inside);
        }
        4 => {
            let socket = simulated_socket();
            let late = ms(world.draw(60));
            world
                .ring
                .on_read(socket.fd(), ReadEvent::data(b"x").after(late));
            socket_recv(&socket, vec![0; 4]).await.0.unwrap();
        }
        5 | 6 => in_span(world, here, depth - 1).await,
        7 => {
            let work = block(world, task, false, depth - 1);
            match world.draw(2) {
                0 => spawn(work).await,
                _ => spawn_next(work).await,
            }
        }
        // Detached: may well outlive the span it hangs under.
        8 => drop(spawn(block(world, task, false, depth - 1))),
        9 => {
            let killed = spawn(block(world, task, false, depth - 1));
            Sleep::during(ms(world.draw(40))).await;
            killed.kill();
        }
        10 => {
            let limit = ms(1 + world.draw(60));
            let _ = timeout(limit, in_span(world, here, depth - 1)).await;
        }
        11 => {
            let (a, b) = (
                in_span(world, here, depth - 1),
                in_span(world, here, depth - 1),
            );
            select(a, b).await;
        }
        _ => {
            let (a, b) = (
                in_span(world, here, depth - 1),
                block(world, here, false, depth - 1),
            );
            join(a, b).await;
        }
    }
}

fn run(seed: u64) -> usize {
    set_sampling(Sampling::All);
    let mut keep = Keep::default();
    keep.delay = ms(seed % 3 * 20);
    let trace = keep.trace.clone();
    let exported = trace.clone();
    let world = on_runtime(seed, |ring| {
        let world = Rc::new(World {
            ring,
            random: Cell::new(seed),
            numbers: Cell::new(0),
            expected: Default::default(),
            running: Cell::new(0),
        });
        traced(keep, async move {
            let nowhere = Here {
                span: None,
                context: None,
            };
            block(&world, nowhere, false, 4).await;
            while world.running.get() > 0 {
                Sleep::during(ms(10)).await;
            }
            // Exported as they end, not only as the runtime stops.
            Sleep::during(ms(200)).await;
            let made = world.expected.borrow().len();
            assert_eq!(exported.borrow().len(), made, "still waiting");
            world
        })
    });
    let (expected, trace) = (world.expected.take(), trace.take());
    for (number, expected) in &expected {
        assert_eq!(trace.get(number), Some(expected), "number {number}");
    }
    assert_eq!(trace.len(), expected.len(), "more than the program made");
    let ids: std::collections::HashSet<_> = trace
        .values()
        .filter_map(|s| s.context.map(|c| c.to_string()))
        .collect();
    assert_eq!(
        ids.len(),
        trace.values().filter(|s| s.context.is_some()).count()
    );
    assert!(
        trace
            .values()
            .all(|s| s.context.is_none_or(|c| c.trace_id != TraceId::INVALID))
    );
    trace.len()
}

#[test]
fn a_random_program_is_traced_as_it_ran() {
    let _alone = alone();
    if let Ok(seed) = std::env::var("TRACE_SEED") {
        run(seed.parse().unwrap());
        return;
    }
    let seeds = if cfg!(miri) { 12 } else { 3000 };
    let mut records = 0;
    for seed in 0..seeds {
        let ran = std::panic::catch_unwind(|| run(seed));
        records += ran.unwrap_or_else(|_| panic!("replay with TRACE_SEED={seed}"));
    }
    assert!(
        records > seeds as usize * 10,
        "programs too small: {records}"
    );
}

// ---- The life of the runtime -----------------------------------------------

fn numbered(number: i64) -> Span {
    let span = Span::new("s", Level::Info);
    span.attr("number", number);
    span
}

/// The one thread runs one runtime after another, each with its collector.
#[test]
fn a_second_runtime_starts_from_nothing() {
    let _alone = alone();
    for _ in 0..2 {
        let keep = Keep::default();
        let (trace, dropped) = (keep.trace.clone(), keep.dropped.clone());
        let late = on_runtime(0, |_| {
            traced(keep, async {
                assert_eq!(Context::current(), None);
                drop(numbered(1));
                numbered(2)
            })
        });
        // Ends with no runtime to export it.
        late.in_scope(|| tracing::event(Level::Info, format_args!("3")));
        drop(late);
        assert_eq!(Context::current(), None);
        assert!(trace.take().into_keys().eq([1]));
        assert!(dropped.get(), "the collector outlived the runtime");
    }
}

/// The runtime abandons a task still parked when it stops, and its span: the
/// leak is documented, hence no Miri.
#[test]
#[cfg_attr(miri, ignore)]
fn a_span_still_open_at_the_end_is_not_exported() {
    let _alone = alone();
    let keep = Keep::default();
    let trace = keep.trace.clone();
    on_runtime(0, |_| {
        traced(keep, async {
            drop(spawn(Sleep::during(ms(60_000)).instrument(numbered(1))));
            yield_now().await;
            drop(numbered(2));
        })
    });
    assert!(trace.take().into_keys().eq([2]));
}

/// What it was exporting goes with it, and the thread can export again.
#[test]
fn a_traced_future_can_be_dropped_halfway() {
    let _alone = alone();
    let first = Keep::default();
    let dropped = first.dropped.clone();
    let second = Keep::default();
    let trace = second.trace.clone();
    on_runtime(0, |_| async {
        let work = traced(first, async {
            Sleep::during(ms(60_000)).instrument(numbered(1)).await;
        });
        assert!(timeout(ms(20), work).await.is_err());
        Sleep::during(ms(20)).await;
        assert!(dropped.get(), "the collector was left waiting");

        traced(second, async { drop(numbered(2)) }).await;
    });
    assert!(trace.take().into_keys().eq([2]));
}

/// The handle of a task may be the only thing left of its span.
#[test]
fn a_span_can_be_a_tasks_output() {
    let _alone = alone();
    let keep = Keep::default();
    let trace = keep.trace.clone();
    on_runtime(0, |_| {
        traced(keep, async {
            let returned = spawn(async { numbered(1) }).await;
            // Never collected: ends with the handle.
            let unread = spawn(async { numbered(2) });
            Sleep::during(ms(20)).await;
            drop(unread);
            // Produced, then killed.
            let killed = spawn(async { numbered(3) });
            Sleep::during(ms(20)).await;
            killed.kill();
            Sleep::during(ms(20)).await;
            drop(returned);
        })
    });
    assert!(trace.take().into_keys().eq([1, 2, 3]));
}
