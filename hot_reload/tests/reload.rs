//! Reloads on a simulated ring, driven by the signals production delivers.
//!
//! Two components stand in for real ones: a database whose new pool takes a
//! while to connect, and an HTTP server that cannot change the port it
//! listens on. The configuration "file" is a cell the test edits; loading it
//! takes a while too. Everything waits on the virtual clock, so each test
//! states when things happen and checks the worker in between.

use std::cell::{Cell, RefCell};
use std::rc::{Rc, Weak};
use std::time::Duration;

use hot_reload::{HotReload, Live, Prepared, Reload, Reloader, State, Status, commit};
use slopio::deterministic_testing::{FakeRing, FakeRingHandle, VirtualClock};
use slopio::runtime::signals::{Signal, shutdown_requested, signals};
use slopio::runtime::time::Sleep;
use slopio::runtime::{RuntimeInner, spawn};

// --- The application ---

#[derive(Clone, Debug)]
struct AppConfig {
    db: DbSettings,
    http: HttpSettings,
}

#[derive(Clone, Debug)]
struct DbSettings {
    url: String,
    /// How long connecting the new pool takes.
    connect: Duration,
}

#[derive(Clone, Debug)]
struct HttpSettings {
    port: u16,
    timeout_ms: u64,
    /// How long preparing the new settings takes (reading certificates…).
    prepare: Duration,
}

fn config(url: &str, timeout_ms: u64) -> AppConfig {
    AppConfig {
        db: DbSettings {
            url: url.to_owned(),
            connect: ms(200),
        },
        http: HttpSettings {
            port: 8080,
            timeout_ms,
            prepare: ms(50),
        },
    }
}

/// How long reading and parsing the file takes.
const LOAD: Duration = Duration::from_millis(100);

#[derive(Debug)]
struct Pool {
    url: String,
}

struct Db {
    pool: Live<Pool>,
    connects_started: Cell<u32>,
    connects_done: Cell<u32>,
}

impl Reload for Db {
    type Settings = DbSettings;

    fn prepare(self: Rc<Self>, new: DbSettings) -> Prepared {
        Box::pin(async move {
            self.connects_started.set(self.connects_started.get() + 1);
            Sleep::during(new.connect).await;
            self.connects_done.set(self.connects_done.get() + 1);
            if new.url.contains("unreachable") {
                return Err(format!("cannot connect to {}", new.url).into());
            }
            let pool = Rc::new(Pool { url: new.url });
            Ok(commit(move || {
                self.pool.replace(pool);
            }))
        })
    }
}

#[derive(Debug)]
struct HttpLive {
    timeout_ms: u64,
}

struct Http {
    port: u16,
    live: Live<HttpLive>,
}

impl Reload for Http {
    type Settings = HttpSettings;

    fn prepare(self: Rc<Self>, new: HttpSettings) -> Prepared {
        Box::pin(async move {
            if new.port != self.port {
                return Err(format!(
                    "the port changed from {} to {}: that takes a restart",
                    self.port, new.port
                )
                .into());
            }
            Sleep::during(new.prepare).await;
            let live = Rc::new(HttpLive {
                timeout_ms: new.timeout_ms,
            });
            Ok(commit(move || {
                self.live.replace(live);
            }))
        })
    }
}

/// What a test sees of one worker.
struct Worker {
    db: Rc<Db>,
    http: Rc<Http>,
    /// The configuration file: a parse error, or what it says.
    file: Rc<RefCell<Result<AppConfig, String>>>,
    loads: Rc<Cell<u32>>,
    status: Rc<Status>,
}

impl Worker {
    fn url(&self) -> String {
        self.db.pool.get().url.clone()
    }

    fn timeout(&self) -> u64 {
        self.http.live.get().timeout_ms
    }

    fn write_file(&self, config: AppConfig) {
        *self.file.borrow_mut() = Ok(config);
    }
}

/// A worker started with `config("db-1", 100)`, as its startup code would
/// build it, and its reload.
fn worker() -> (Worker, HotReload<AppConfig>) {
    let initial = config("db-1", 100);
    let db = Rc::new(Db {
        pool: Live::new(Pool {
            url: initial.db.url.clone(),
        }),
        connects_started: Cell::new(0),
        connects_done: Cell::new(0),
    });
    let http = Rc::new(Http {
        port: initial.http.port,
        live: Live::new(HttpLive {
            timeout_ms: initial.http.timeout_ms,
        }),
    });

    let mut reloader = Reloader::<AppConfig>::new();
    reloader.part("db", &db, |c| c.db.clone());
    reloader.part("http", &http, |c| c.http.clone());

    let file = Rc::new(RefCell::new(Ok(initial)));
    let loads = Rc::new(Cell::new(0));
    let (f, l) = (file.clone(), loads.clone());
    let hot = HotReload::new(reloader, move || {
        let (file, loads) = (f.clone(), l.clone());
        async move {
            Sleep::during(LOAD).await;
            loads.set(loads.get() + 1);
            file.borrow().clone().map_err(Into::into)
        }
    });
    let status = hot.status();
    (
        Worker {
            db,
            http,
            file,
            loads,
            status,
        },
        hot,
    )
}

// --- The harness ---

fn ring(extra: &[Signal]) -> (FakeRing, FakeRingHandle, Rc<VirtualClock>) {
    let (fake, handle) = FakeRing::builder()
        .virtual_time()
        .signals(&[&[Signal::Hup], extra].concat())
        .build();
    let clock = handle.clock().unwrap();
    (fake, handle, clock)
}

fn run<F: Future>(fake: FakeRing, f: F) -> F::Output {
    RuntimeInner::simulated(fake).block_on::<(), _>(f, |run| run())
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// Sleep until the virtual clock reads `t`.
async fn at(clock: &VirtualClock, t: Duration) {
    let now = clock.elapsed();
    assert!(now < t, "already at {now:?}, past {t:?}");
    Sleep::during(t - now).await;
}

// --- Reloading ---

/// A `SIGHUP` loads the file, prepares both components at once and commits
/// them together; `SIGTERM` stops the loop and raises the shutdown flag.
#[test]
fn a_sighup_reloads_every_component() {
    let (fake, handle, clock) = ring(&[]);
    let (w, hot) = worker();
    handle.signal_after(Signal::Hup, ms(1000));
    handle.signal_after(Signal::Term, ms(2000));

    run(fake, async move {
        let task = spawn(hot.run(signals()));

        at(&clock, ms(500)).await;
        w.write_file(config("db-2", 250));

        // Loaded at 1.1 s; the pool connects until 1.3 s.
        at(&clock, ms(1200)).await;
        assert_eq!(w.status.state(), State::Preparing);
        assert_eq!((w.url(), w.timeout()), ("db-1".to_owned(), 100));

        at(&clock, ms(1400)).await;
        assert_eq!(w.status.state(), State::Active);
        assert_eq!(w.status.generation(), 1);
        assert_eq!((w.url(), w.timeout()), ("db-2".to_owned(), 250));
        assert!(!shutdown_requested());

        task.await;
        assert_eq!(clock.elapsed(), ms(2000));
        assert_eq!(w.status.state(), State::Stopped);
        assert!(shutdown_requested());
    });

    assert_eq!(handle.scenario_remaining(), 0);
}

/// The components prepare concurrently: the reload takes as long as the
/// slowest one, not the sum.
#[test]
fn components_prepare_at_the_same_time() {
    let (fake, handle, clock) = ring(&[]);
    let (w, hot) = worker();
    let mut slow = config("db-2", 250);
    slow.db.connect = ms(200);
    slow.http.prepare = ms(300);
    w.write_file(slow);
    handle.signal_after(Signal::Hup, ms(1000));
    handle.signal_after(Signal::Term, ms(2000));

    run(fake, async move {
        let task = spawn(hot.run(signals()));
        // Loaded at 1.1 s, done at 1.4 s; one after the other would be 1.6 s.
        at(&clock, ms(1350)).await;
        assert_eq!(w.status.generation(), 0);
        at(&clock, ms(1450)).await;
        assert_eq!(w.status.generation(), 1);
        task.await;
    });
}

/// One component refusing keeps the other's prepared state out too: the
/// worker stays on its generation, and the next good file goes through.
#[test]
fn a_refusal_changes_nothing_and_the_next_reload_works() {
    let (fake, handle, clock) = ring(&[]);
    let (w, hot) = worker();
    w.write_file(config("db-unreachable", 250));
    handle.signal_after(Signal::Hup, ms(1000));
    handle.signal_after(Signal::Hup, ms(3000));
    handle.signal_after(Signal::Term, ms(4000));

    run(fake, async move {
        let task = spawn(hot.run(signals()));

        at(&clock, ms(1500)).await;
        assert_eq!(w.status.generation(), 0);
        assert_eq!(w.status.failures(), 1);
        // The HTTP part prepared fine; its commit was dropped all the same.
        assert_eq!(w.timeout(), 100);
        let error = w.status.last_error().expect("the reload failed");
        assert_eq!(error.failed_parts(), ["db"]);
        assert_eq!(
            error.to_string(),
            "refused by db: cannot connect to db-unreachable"
        );

        w.write_file(config("db-2", 250));
        at(&clock, ms(3500)).await;
        assert_eq!(w.status.generation(), 1);
        assert!(w.status.last_error().is_none());
        assert_eq!((w.url(), w.timeout()), ("db-2".to_owned(), 250));
        task.await;
    });
}

/// Every refusal is reported, not just the first.
#[test]
fn every_refusal_is_reported() {
    let (fake, handle, clock) = ring(&[]);
    let (w, hot) = worker();
    let mut bad = config("db-unreachable", 100);
    bad.http.port = 9090;
    w.write_file(bad);
    handle.signal_after(Signal::Hup, ms(1000));
    handle.signal_after(Signal::Term, ms(2000));

    run(fake, async move {
        let task = spawn(hot.run(signals()));
        at(&clock, ms(1500)).await;
        let error = w.status.last_error().expect("the reload failed");
        assert_eq!(error.failed_parts(), ["db", "http"]);
        assert!(
            error
                .to_string()
                .contains("http: the port changed from 8080 to 9090"),
            "{error}"
        );
        task.await;
    });
}

/// A file that does not parse stops the reload before any component runs.
#[test]
fn a_file_that_does_not_parse_reaches_no_component() {
    let (fake, handle, clock) = ring(&[]);
    let (w, hot) = worker();
    *w.file.borrow_mut() = Err("line 3: expected `=`".to_owned());
    handle.signal_after(Signal::Hup, ms(1000));
    handle.signal_after(Signal::Term, ms(2000));

    run(fake, async move {
        let task = spawn(hot.run(signals()));
        at(&clock, ms(1500)).await;
        assert_eq!(w.loads.get(), 1);
        assert_eq!(w.db.connects_started.get(), 0);
        assert_eq!(w.status.generation(), 0);
        let error = w.status.last_error().expect("the reload failed");
        assert!(error.failed_parts().is_empty());
        assert_eq!(
            error.to_string(),
            "cannot load the configuration: line 3: expected `=`"
        );
        task.await;
    });
}

// --- Signals during a reload ---

/// `SIGHUP`s that arrive during a reload ask for exactly one more, which
/// reads the file as it is by then.
#[test]
fn sighups_during_a_reload_make_exactly_one_more() {
    let (fake, handle, clock) = ring(&[]);
    let (w, hot) = worker();
    w.write_file(config("db-2", 250));
    handle.signal_after(Signal::Hup, ms(1000));
    handle.signal_after(Signal::Hup, ms(1050));
    handle.signal_after(Signal::Hup, ms(1150));
    handle.signal_after(Signal::Hup, ms(1250));
    handle.signal_after(Signal::Term, ms(3000));

    run(fake, async move {
        let task = spawn(hot.run(signals()));
        // Changed while the first reload runs: only the second one sees it.
        at(&clock, ms(1200)).await;
        w.write_file(config("db-3", 300));

        at(&clock, ms(2500)).await;
        assert_eq!(w.loads.get(), 2);
        assert_eq!(w.status.generation(), 2);
        assert_eq!((w.url(), w.timeout()), ("db-3".to_owned(), 300));
        task.await;
    });
}

/// `SIGTERM` in the middle of a reload drops it: the component already
/// prepared does not commit, the one still connecting is abandoned, and the
/// worker stops on the generation it had.
#[test]
fn sigterm_during_a_reload_applies_nothing() {
    let (fake, handle, clock) = ring(&[]);
    let (w, hot) = worker();
    w.write_file(config("db-2", 250));
    handle.signal_after(Signal::Hup, ms(1000));
    // Loaded at 1.1 s; HTTP prepared at 1.15 s; the pool connects until 1.3 s.
    handle.signal_after(Signal::Term, ms(1200));

    run(fake, async move {
        spawn(hot.run(signals())).await;
        assert_eq!(clock.elapsed(), ms(1200));
        assert_eq!(w.status.state(), State::Stopped);
        assert!(shutdown_requested());

        // Nothing lands later either.
        at(&clock, ms(2000)).await;
        assert_eq!(w.db.connects_started.get(), 1);
        assert_eq!(w.db.connects_done.get(), 0, "the connect was dropped");
        assert_eq!(w.status.generation(), 0);
        assert_eq!((w.url(), w.timeout()), ("db-1".to_owned(), 100));
    });
}

/// Only the reload signal reloads; the worker can pick another one.
#[test]
fn the_reload_signal_can_be_another_one() {
    let (fake, handle, clock) = ring(&[Signal::Usr1]);
    let (w, hot) = worker();
    w.write_file(config("db-2", 250));
    handle.signal_after(Signal::Hup, ms(1000));
    handle.signal_after(Signal::Usr1, ms(2000));
    handle.signal_after(Signal::Term, ms(3000));

    run(fake, async move {
        let task = spawn(hot.on(Signal::Usr1).run(signals()));
        at(&clock, ms(1500)).await;
        assert_eq!((w.loads.get(), w.status.generation()), (0, 0));
        at(&clock, ms(2500)).await;
        assert_eq!((w.loads.get(), w.status.generation()), (1, 1));
        task.await;
    });
}

// --- Snapshots ---

/// A request takes its snapshot when it starts and keeps it to the end; one
/// that starts after the commit sees the new state. The old pool is freed
/// when the last request holding it ends.
#[test]
fn a_request_keeps_the_generation_it_started_with() {
    let (fake, handle, clock) = ring(&[]);
    let (w, hot) = worker();
    w.write_file(config("db-2", 250));
    handle.signal_after(Signal::Hup, ms(1000));
    handle.signal_after(Signal::Term, ms(3000));

    run(fake, async move {
        let task = spawn(hot.run(signals()));

        at(&clock, ms(900)).await;
        let db = w.db.clone();
        let old: Rc<RefCell<Weak<Pool>>> = Rc::default();
        let o = old.clone();
        let long = spawn(async move {
            let pool = db.pool.get();
            *o.borrow_mut() = Rc::downgrade(&pool);
            Sleep::during(ms(1100)).await; // across the commit at 1.3 s
            pool.url.clone()
        });

        at(&clock, ms(1500)).await;
        assert_eq!(w.url(), "db-2", "a request starting now gets the new pool");
        assert!(
            old.borrow().upgrade().is_some(),
            "the long request holds the old one"
        );

        assert_eq!(long.await, "db-1");
        assert!(
            old.borrow().upgrade().is_none(),
            "freed with its last request"
        );
        task.await;
    });
}

// --- Misuse ---

#[test]
#[should_panic(expected = "a part named \"db\" is already registered")]
fn a_part_name_is_registered_once() {
    let (w, _hot) = worker();
    let mut reloader = Reloader::<AppConfig>::new();
    reloader.part("db", &w.db, |c| c.db.clone());
    reloader.part("db", &w.db, |c| c.db.clone());
}

#[test]
#[should_panic(expected = "stops the worker")]
fn sigterm_cannot_be_the_reload_signal() {
    let (_w, hot) = worker();
    let _ = hot.on(Signal::Term);
}
