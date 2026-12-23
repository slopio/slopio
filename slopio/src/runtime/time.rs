use std::{
    cell::{Cell, UnsafeCell},
    future::Future,
    rc::Rc,
    task::Waker,
    time::{Duration, Instant, SystemTime},
};

#[cfg(feature = "simulation")]
use crate::deterministic_testing::VirtualClock;

use crate::runtime::TIME_DRIVER;
use crate::runtime::select::{SelectResult, select};

/// Wraps a future with a timeout. Returns `Ok(output)` if the future completes
/// before the deadline, or `Err(())` if the timeout fires first.
pub async fn timeout<F: Future>(duration: Duration, future: F) -> Result<F::Output, ()> {
    match select(future, Sleep::during(duration)).await {
        SelectResult::First(output) => Ok(output),
        SelectResult::Second(_) => Err(()),
    }
}

/// Where the timewheel gets the current time.
///
/// Two variants, chosen once when the runtime is built — the same shape as the
/// io_driver's `RingBackend`, and for the same reason: the set is closed, so an
/// enum keeps both arms inlinable instead of hiding them behind a call.
pub enum ClockSource {
    /// The OS clock. Every runtime that is not simulating.
    System,
    /// Advanced by hand by whatever is simulating the world.
    #[cfg(feature = "simulation")]
    Virtual(Rc<VirtualClock>),
}

impl ClockSource {
    #[inline]
    fn now(&self) -> Instant {
        match self {
            Self::System => Instant::now(),
            #[cfg(feature = "simulation")]
            Self::Virtual(clock) => clock.now(),
        }
    }

    #[inline]
    fn now_wall(&self) -> SystemTime {
        match self {
            Self::System => SystemTime::now(),
            #[cfg(feature = "simulation")]
            Self::Virtual(clock) => clock.now_wall(),
        }
    }
}

// A duration the runtime keeps a dedicated store for. One number, not two: the
// constant that routes and the type parameter that sizes the store must agree,
// or a sleep lands in a store dimensioned for something else.
pub const FIXED_5S_MS: u64 = 5_000;
/// The one duration served exactly, outside the wheel.
pub const FIXED_5S: Duration = Duration::from_millis(FIXED_5S_MS);

/// How often the wall clock is read again: once a second of 10ms ticks.
const REANCHOR_TICKS: u64 = 100;

pub struct TimeDriver {
    /// Any duration up to `MAX_DURATION`, at 10ms resolution.
    wheel: UnsafeCell<crate::timers::TimeWheel>,
    /// [`FIXED_5S`] only. One duration per store is what keeps its queues
    /// FIFO — arming later can only end later, so nothing is ever sorted.
    fixed_5s: UnsafeCell<crate::timers::Timers<FIXED_5S_MS>>,
    clock: ClockSource,
    /// The monotonic time read at the start of the current pass.
    last_now: Cell<Instant>,
    /// A monotonic instant and the wall time it matched: [`now`](Self::now)
    /// derives from it instead of reading the wall clock every pass.
    anchor: Cell<(Instant, SystemTime)>,
    /// Wheel tick of the last anchor; re-anchored every [`REANCHOR_TICKS`].
    anchor_tick: Cell<u64>,
}

impl Default for TimeDriver {
    fn default() -> Self {
        Self::on(ClockSource::System)
    }
}

/// Which store a [`Sleep`] is parked in, and under what name there. The wheel
/// hands out slab ids and the fixed stores hand out tokens; the two are not
/// interchangeable, so the store is part of what a `Sleep` remembers.
#[derive(Clone, Copy)]
enum Armed {
    Wheel(usize),
    Fixed5s(crate::timers::Token<FIXED_5S_MS>),
}

pub struct Sleep {
    duration: Duration,
    armed: Option<Armed>,
    /// Fired once: every later poll is Ready without re-arming.
    fired: bool,
}

impl Sleep {
    /// Sleeps for `duration`, counted from the first poll: never less, and up
    /// to 10ms more.
    ///
    /// Two shapes are served: anything up to one hour, and 5s exactly.
    /// Anything else panics on the first poll — no store can hold it.
    pub fn during(duration: Duration) -> Self {
        Self {
            duration,
            armed: None,
            fired: false,
        }
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        if self.fired {
            return std::task::Poll::Ready(());
        }
        if let Some(armed) = self.armed {
            let result = TIME_DRIVER.with(|d| d.poll(armed, cx.waker()));
            if result.is_ready() {
                self.armed = None;
                self.fired = true;
            }
            result
        } else {
            self.armed = Some(TIME_DRIVER.with(|d| d.arm(self.duration, cx.waker())));
            std::task::Poll::Pending
        }
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        if let Some(armed) = self.armed {
            TIME_DRIVER.with(|d| d.cancel(armed));
        }
    }
}

impl TimeDriver {
    /// Wall time at the start of the current pass, derived from the monotonic
    /// clock: at most a second behind a step of the system clock.
    pub fn now(&self) -> SystemTime {
        let (mono, wall) = self.anchor.get();
        wall + (self.last_now.get() - mono)
    }

    /// Every store starting at the clock's current time.
    fn on(clock: ClockSource) -> Self {
        let now = clock.now();
        Self {
            wheel: UnsafeCell::new(crate::timers::TimeWheel::new_at(now)),
            fixed_5s: UnsafeCell::default(),
            last_now: Cell::new(now),
            anchor: Cell::new((now, clock.now_wall())),
            anchor_tick: Cell::new(0),
            clock,
        }
    }

    /// Drive every store with whichever clock this runtime was built on.
    ///
    /// The wheel owns the tick counter and the fixed stores are driven off it,
    /// so everything armed and everything fired reads the same clock — which is
    /// what the deadline rings assume.
    pub fn tick(&self) {
        let instant = self.clock.now();
        self.last_now.set(instant);
        let now = self.advance_stores(instant);
        if now - self.anchor_tick.get() >= REANCHOR_TICKS {
            self.anchor.set((instant, self.clock.now_wall()));
            self.anchor_tick.set(now);
        }
    }

    /// Bring every store to `instant`, firing what is due, and return the
    /// wheel's tick there.
    fn advance_stores(&self, instant: Instant) -> u64 {
        let wheel = unsafe { &mut *self.wheel.get() };
        wheel.tick_at(instant);
        let now = wheel.ticks();
        let fixed_5s = unsafe { &mut *self.fixed_5s.get() };
        fixed_5s.tick(now);
        now
    }

    /// A driver on a clock a simulation advances rather than the OS.
    #[cfg(feature = "simulation")]
    pub fn simulated(clock: Rc<VirtualClock>) -> Self {
        // Started on the virtual clock: a real `Instant::now()` would sit ahead
        // of it by however long setup took, a gap that changes every run.
        Self::on(ClockSource::Virtual(clock))
    }

    /// Pick the store that can hold `duration` and arm it there.
    ///
    /// Fixed durations are matched before the wheel's range, not after: a fixed
    /// value that happens to fit the wheel must still go to its own store.
    ///
    /// The stores count from their last tick, which is as old as the current
    /// pass: they are advanced first, or the CPU time the pass already used
    /// would come off the sleep. [`now`](Self::now) does not move.
    fn arm(&self, duration: Duration, waker: &Waker) -> Armed {
        let instant = self.clock.now();
        let now = self.advance_stores(instant);
        match duration {
            FIXED_5S => {
                let fixed_5s = unsafe { &mut *self.fixed_5s.get() };
                Armed::Fixed5s(fixed_5s.push(waker.clone(), now))
            }
            d if d <= crate::timers::MAX_DURATION => {
                let wheel = unsafe { &mut *self.wheel.get() };
                let id = wheel
                    .init_timer_at(instant, d, waker)
                    .expect("within MAX_DURATION");
                Armed::Wheel(id)
            }
            d => unimplemented!(
                "no timer store holds {d:?}: a sleep is up to {:?}, or {FIXED_5S:?} exactly",
                crate::timers::MAX_DURATION,
            ),
        }
    }

    fn cancel(&self, armed: Armed) {
        match armed {
            Armed::Wheel(id) => unsafe { &mut *self.wheel.get() }.drop(id),
            Armed::Fixed5s(token) => unsafe { &mut *self.fixed_5s.get() }.cancel(token),
        }
    }

    fn poll(&self, armed: Armed, waker: &Waker) -> std::task::Poll<()> {
        match armed {
            Armed::Wheel(id) => unsafe { &mut *self.wheel.get() }.poll(id, waker),
            Armed::Fixed5s(token) => unsafe { &mut *self.fixed_5s.get() }.poll(token, waker),
        }
    }

    /// The clock's current time, not the pass's.
    pub(crate) fn instant(&self) -> Instant {
        self.clock.now()
    }

    /// The wakers of the timers armed and not fired.
    pub(crate) fn wakers(&self) -> impl Iterator<Item = &Waker> {
        let wheel = unsafe { &*self.wheel.get() };
        let fixed_5s = unsafe { &*self.fixed_5s.get() };
        wheel.wakers().chain(fixed_5s.wakers())
    }

    /// Time from now until any store has something to do, zero if it is due, or
    /// None if nothing is armed. This is what the event loop blocks on when it
    /// runs out of work.
    ///
    /// Reads the clock: the stores count from their last tick, and the time gone
    /// since, a long poll included, must come off the wait.
    pub fn next_deadline(&self) -> Option<Duration> {
        let wheel = unsafe { &*self.wheel.get() };
        let fixed_5s = unsafe { &*self.fixed_5s.get() };

        let from_last_tick = match (wheel.next_deadline(), fixed_5s.next_deadline(wheel.ticks())) {
            (Some(a), Some(b)) => a.min(b),
            (a, b) => a.or(b)?,
        };
        Some(from_last_tick.saturating_sub(wheel.since_last_tick(self.clock.now())))
    }
}
