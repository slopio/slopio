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
use slopio::runtime::shutdown::with_grace;
use slopio::runtime::time::{Sleep, timeout};
use slopio::runtime::{RuntimeInner, now, spawn, spawn_next, yield_now};
use slopio::tracing::{
    self, Batch, Collector, Context, Instrument, Level, Sampling, Span, SpanData, Status, TraceId,
    Value, set_sampling, traced,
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
    /// It warned or failed.
    alarming: bool,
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
                alarming: matches!(span.status, Status::Error(_))
                    || span.events.iter().any(|e| e.level == Level::Warn),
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
            alarming: false,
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
    holds: RefCell<BTreeMap<[u8; 16], Hold>>,
    /// Traces forgotten, and kept at their end.
    decided: Cell<(usize, usize)>,
    /// Blocks not over: the program waits for its detached tasks.
    running: Cell<usize>,
}

/// A trace whose keeping depends on how it ends.
struct Hold {
    slower_than: Duration,
    /// The span that started it, while open.
    first: Option<(u64, SystemTime)>,
    /// Its spans that are open.
    open: usize,
    /// What `expected` holds of it, to take back if it is forgotten.
    numbers: Vec<u64>,
    kept: bool,
}

impl Hold {
    fn is_slow(&self) -> bool {
        let lasted = |start| now().duration_since(start).unwrap();
        self.first
            .is_some_and(|(_, start)| lasted(start) >= self.slower_than)
    }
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

    /// In a trace that may still be forgotten, or that was kept at its end.
    fn with_hold<R>(&self, context: Option<Context>, f: impl FnOnce(&mut Hold) -> R) -> Option<R> {
        let key = context?.trace_id.to_bytes();
        self.holds.borrow_mut().get_mut(&key).map(f)
    }

    fn event(&self, here: Here) {
        self.check(here);
        if self.draw(10) == 0 {
            let slower_than = [ms(0), ms(100), Duration::MAX][self.draw(3) as usize];
            tracing::set_slower_than(slower_than);
            self.with_hold(here.context, |hold| hold.slower_than = slower_than);
        }
        let number = self.number();
        let warns = self.draw(6) == 0;
        let level = if warns { Level::Warn } else { Level::Info };
        tracing::event(level, format_args!("{number}"));
        let fails = self.draw(12) == 0;
        if fails {
            tracing::set_error(format_args!("failed"));
        }
        let mut expected = self.expected.borrow_mut();
        if let Some(seen) = here.span.and_then(|span| expected.get_mut(&span)) {
            seen.events.push((number, now()));
            seen.alarming |= warns || fails;
            return;
        }
        let mut context = here.context;
        if let Some(c) = context.as_mut().filter(|c| !c.sampled) {
            let held = self.with_hold(here.context, |hold| {
                hold.numbers.push(number);
                hold.kept |= warns || hold.is_slow();
            });
            // Alone, it says that its trace is not there.
            c.sampled = held.is_some();
            if held.is_none() && !warns {
                return;
            }
        }
        expected.insert(number, Seen::loose(context, now()));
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
        let (at_start, slower_than) = match tracing::sampling() {
            Sampling::All => (true, None),
            Sampling::AtStart { one_in } => (one_in == 1, None),
            Sampling::AtEnd {
                one_in,
                slower_than,
            } => (one_in == 1, Some(slower_than)),
            _ => unreachable!(),
        };
        let mut sampled = parent.map_or(at_start, |p| p.sampled);
        let mut recorded = sampled;
        if !sampled {
            let held = self.with_hold(context, |hold| {
                if !hold.kept {
                    hold.open += 1;
                    hold.numbers.push(number);
                }
                hold.kept
            });
            sampled = held == Some(true);
            recorded = held.is_some() || slower_than.is_some();
            if let (None, Some(slower_than)) = (held, slower_than) {
                let hold = Hold {
                    slower_than,
                    first: Some((number, now())),
                    open: 1,
                    numbers: vec![number],
                    kept: false,
                };
                let key = context.unwrap().trace_id.to_bytes();
                self.holds.borrow_mut().insert(key, hold);
            }
        }
        assert_eq!(context.unwrap().sampled, sampled);
        if !recorded {
            assert!(parent.is_none() || context == parent);
            return (span, inside);
        }
        assert_ne!(context, parent);
        let seen = Seen {
            context: context.map(kept),
            parent: parent.map(kept),
            start: now(),
            end: SystemTime::UNIX_EPOCH,
            events: Vec::new(),
            alarming: false,
        };
        self.expected.borrow_mut().insert(number, seen);
        (span, inside)
    }

    /// The span is over, if it was recorded at all.
    fn ended(&self, here: Here) {
        let number = here.span.unwrap();
        let mut expected = self.expected.borrow_mut();
        let Some(seen) = expected.get_mut(&number) else {
            return;
        };
        seen.end = now();
        if here.context.unwrap().sampled {
            return;
        }
        let forgotten = self.with_hold(here.context, |hold| {
            hold.kept |= seen.alarming || hold.is_slow();
            hold.first.take_if(|(first, _)| *first == number);
            hold.open -= 1;
            (hold.open == 0 && !hold.kept).then(|| std::mem::take(&mut hold.numbers))
        });
        let (mut lost, mut won) = self.decided.get();
        if let Some(numbers) = forgotten.expect("held until its last span") {
            numbers.iter().for_each(|n| drop(expected.remove(n)));
            let key = here.context.unwrap().trace_id.to_bytes();
            self.holds.borrow_mut().remove(&key);
            lost += 1;
        } else {
            won += usize::from(self.with_hold(here.context, |h| h.open == 0) == Some(true));
        }
        self.decided.set((lost, won));
    }
}

/// As the collector sees it, whatever was known when it was read.
fn kept(context: Context) -> Context {
    Context {
        sampled: true,
        ..context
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
        set_sampling(match world.draw(4) {
            0 => Sampling::AtStart { one_in },
            n => Sampling::AtEnd {
                one_in: one_in * world.draw(2) as u32,
                slower_than: [ms(30), ms(150), Duration::MAX][n as usize - 1],
            },
        });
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

/// How many records it made, traces it forgot, and kept at their end.
fn run(seed: u64) -> [usize; 3] {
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
            holds: Default::default(),
            decided: Default::default(),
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
    let (forgotten, kept) = world.decided.get();
    [trace.len(), forgotten, kept]
}

#[test]
fn a_random_program_is_traced_as_it_ran() {
    let _alone = alone();
    if let Ok(seed) = std::env::var("TRACE_SEED") {
        run(seed.parse().unwrap());
        return;
    }
    let seeds = if cfg!(miri) { 12 } else { 3000 };
    let mut total = [0; 3];
    for seed in 0..seeds {
        let ran = std::panic::catch_unwind(|| run(seed));
        let ran = ran.unwrap_or_else(|_| panic!("replay with TRACE_SEED={seed}"));
        total.iter_mut().zip(ran).for_each(|(t, n)| *t += n);
    }
    let [records, forgotten, kept] = total;
    let seeds = seeds as usize;
    assert!(records > seeds * 5, "programs too small: {records}");
    assert!(
        cfg!(miri) || forgotten.min(kept) > seeds / 10,
        "too few decided at their end: {forgotten} forgotten, {kept} kept"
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

/// The runtime cancels a task still parked when it stops, too late for its
/// span to be exported.
#[test]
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

/// The export waits for the grace period, not the other way round: its metrics
/// timer is always armed.
#[test]
fn a_span_that_ends_in_the_grace_period_is_exported() {
    struct Metered(Keep);

    impl Collector for Metered {
        async fn export(&mut self, batch: &Batch) {
            self.0.export(batch).await;
        }

        fn metrics_every(&self) -> Option<Duration> {
            Some(ms(600_000))
        }
    }

    let _alone = alone();
    let keep = Keep::default();
    let trace = keep.trace.clone();
    let took = on_runtime(0, |handle| async move {
        let root = async {
            drop(spawn(Sleep::during(ms(1_000)).instrument(numbered(1))));
        };
        traced(Metered(keep), with_grace(ms(30_000), root)).await;
        handle.clock().unwrap().elapsed()
    });
    assert!(trace.take().into_keys().eq([1]));
    assert!(took < ms(2_000), "the exporter held the runtime: {took:?}");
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
