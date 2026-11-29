use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

use slopio::runtime::select::{SelectResult, select};
use slopio::runtime::signals::{Signal, request_shutdown};
use slopio::streams::{Stream, StreamExt};

use crate::{BoxError, ReloadError, Reloader};

type Loading<C> = Pin<Box<dyn Future<Output = Result<C, BoxError>>>>;

/// Where a worker's reload stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    /// Serving with the current generation, waiting for a signal.
    Active,
    /// Reading and parsing the configuration.
    Loading,
    /// The components are preparing their new state.
    Preparing,
    /// `SIGTERM` or `SIGINT` arrived: no more reloads.
    Stopped,
}

/// A worker's reload status, readable from anywhere on the worker: a health
/// endpoint, metrics, a test.
#[derive(Debug)]
pub struct Status {
    state: Cell<State>,
    generation: Cell<u64>,
    failures: Cell<u64>,
    last_error: RefCell<Option<Rc<ReloadError>>>,
}

impl Status {
    fn new() -> Self {
        Self {
            state: Cell::new(State::Active),
            generation: Cell::new(0),
            failures: Cell::new(0),
            last_error: RefCell::new(None),
        }
    }

    pub fn state(&self) -> State {
        self.state.get()
    }

    /// How many reloads were applied: 0 for the configuration the worker
    /// started with.
    pub fn generation(&self) -> u64 {
        self.generation.get()
    }

    /// How many reloads changed nothing because something refused.
    pub fn failures(&self) -> u64 {
        self.failures.get()
    }

    /// Why the last reload failed, until one succeeds.
    pub fn last_error(&self) -> Option<Rc<ReloadError>> {
        self.last_error.borrow().clone()
    }
}

/// Puts the state back to `Active` if a reload is dropped halfway.
struct Attempt<'a>(&'a Status);

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if matches!(self.0.state(), State::Loading | State::Preparing) {
            self.0.state.set(State::Active);
        }
    }
}

/// A worker's reload: what to reload, how to read the configuration, and the
/// signal that asks for it.
pub struct HotReload<C> {
    reloader: Reloader<C>,
    load: Box<dyn Fn() -> Loading<C>>,
    on: Signal,
    status: Rc<Status>,
}

impl<C: 'static> HotReload<C> {
    /// Reload `reloader`'s components with what `load` reads, on `SIGHUP`.
    ///
    /// `load` is called once per reload, on this worker, and does the I/O:
    /// read the file, parse it, check what no single component can.
    pub fn new<F, Fut>(reloader: Reloader<C>, load: F) -> Self
    where
        F: Fn() -> Fut + 'static,
        Fut: Future<Output = Result<C, BoxError>> + 'static,
    {
        Self {
            reloader,
            load: Box::new(move || Box::pin(load())),
            on: Signal::Hup,
            status: Rc::new(Status::new()),
        }
    }

    /// Reload on `signal` instead of `SIGHUP`. The topology must take it.
    pub fn on(mut self, signal: Signal) -> Self {
        assert!(
            !signal.is_shutdown(),
            "{signal:?} stops the worker; it cannot also ask for a reload"
        );
        self.on = signal;
        self
    }

    /// The status, shared: keep a clone to read it while [`run`](Self::run)
    /// owns this.
    pub fn status(&self) -> Rc<Status> {
        self.status.clone()
    }

    /// One reload: load, prepare every component, commit them all or none.
    /// Records the outcome in the [`Status`].
    pub async fn reload(&self) -> Result<(), Rc<ReloadError>> {
        let status = &*self.status;
        let attempt = Attempt(status);
        status.state.set(State::Loading);
        let outcome = match (self.load)().await {
            Ok(config) => {
                status.state.set(State::Preparing);
                self.reloader.reload_all(&config).await
            }
            Err(e) => Err(ReloadError::Load(e)),
        };
        status.state.set(State::Active);
        drop(attempt);
        match outcome {
            Ok(()) => {
                status.generation.set(status.generation.get() + 1);
                status.last_error.replace(None);
                Ok(())
            }
            Err(e) => {
                let e = Rc::new(e);
                status.failures.set(status.failures.get() + 1);
                status.last_error.replace(Some(e.clone()));
                Err(e)
            }
        }
    }

    /// The worker's reload loop, until `SIGTERM` or `SIGINT`.
    ///
    /// - The reload signal starts a [`reload`](Self::reload). Another one
    ///   while it runs asks for exactly one more after it: that one reads the
    ///   newest configuration, which has every change made meanwhile.
    /// - `SIGTERM` or `SIGINT` drops the reload in progress, which applies
    ///   nothing, raises the worker's shutdown flag, as the runtime does for
    ///   a worker with no signal stream, and returns.
    /// - Other signals are ignored.
    ///
    /// `signals` is the worker's [`signals()`](slopio::runtime::signals::signals)
    /// stream, created before anything else so that no signal reaches the
    /// worker while nobody listens.
    pub async fn run<S>(self, mut signals: S)
    where
        S: Stream<Item = Signal> + Unpin,
    {
        let mut again = false;
        loop {
            if !again {
                match signals.next().await {
                    Some(s) if s == self.on => {}
                    Some(s) if s.is_shutdown() => break,
                    Some(_) => continue,
                    None => {
                        self.status.state.set(State::Stopped);
                        return;
                    }
                }
            }
            again = false;

            let on = self.on;
            let more = &mut again;
            let interrupted = async {
                loop {
                    match signals.next().await {
                        Some(s) if s == on => *more = true,
                        Some(s) if s.is_shutdown() => return,
                        Some(_) => {}
                        // The stream ended: nothing can interrupt any more.
                        None => std::future::pending::<()>().await,
                    }
                }
            };
            // A failure is in the status; the loop goes on either way.
            if let SelectResult::Second(()) = select(self.reload(), interrupted).await {
                break;
            }
        }
        request_shutdown();
        self.status.state.set(State::Stopped);
    }
}
