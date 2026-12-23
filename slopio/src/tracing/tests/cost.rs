//! What a span costs. Miri has no allocation count.

use std::hint::black_box;
use std::time::Instant;

use super::*;
use crate::allocator::count;

/// Allocations, bytes and time per span: `f` opens `spans` of them on each
/// turn of the event loop. Measured once warm.
async fn measure(rounds: u64, spans: u64, f: impl Fn()) -> (f64, f64, f64) {
    for _ in 0..rounds {
        f();
        crate::yield_now().await;
    }
    let ((calls, bytes), started) = (count::get(), Instant::now());
    for _ in 0..rounds {
        f();
        crate::yield_now().await;
    }
    let elapsed = started.elapsed();
    let (calls_after, bytes_after) = count::get();
    let per = |n: u64| n as f64 / (rounds * spans) as f64;
    (
        per(calls_after - calls),
        per(bytes_after - bytes),
        elapsed.as_nanos() as f64 / (rounds * spans) as f64,
    )
}

const BURST: u64 = 256;

fn plain() {
    Span::new("s", Level::Error).in_scope(|| attr("k", 1i64));
}

fn dynamic() {
    Span::new("s", Level::Error).in_scope(|| attr_str("path", "/users/42"));
}

fn large() {
    Span::new("s", Level::Error).in_scope(|| {
        const KEYS: [&str; 10] = [
            "method", "route", "path", "version", "agent", "client", "size", "status", "user",
            "region",
        ];
        for key in KEYS {
            attr_str(key, "a value");
        }
        for _ in 0..6 {
            event_with(Level::Info, format_args!("evt"), &[("a", "b")]);
        }
    });
}

fn formatted() {
    Span::new("s", Level::Error)
        .in_scope(|| event(Level::Error, format_args!("x = {}", black_box(42))));
}

fn burst() {
    (0..BURST).for_each(|_| dynamic());
}

/// The large one, in a trace that is not kept.
fn unsampled() {
    let caller = Context {
        trace_id: 1.into(),
        span: 1.into(),
        remote: true,
        sampled: false,
    };
    Span::under(caller, "s", Level::Error).in_scope(large);
}

/// A request and four spans in it, forgotten or kept as they end.
fn held(fails: bool) {
    thread_local!(static TRACE: std::cell::Cell<u128> = const { std::cell::Cell::new(1) });
    let trace = TRACE.replace(TRACE.get() + 1);
    let request = Span::under(unsampled_caller(trace), "s", Level::Error);
    request.in_scope(|| (1..HELD).for_each(|_| dynamic()));
    if fails {
        request.set_error(format_args!("broken"));
    }
}

const HELD: u64 = 5;

struct Discard;

impl Collector for Discard {
    async fn export(&mut self, batch: &Batch) {
        black_box(batch.spans().count());
    }
}

fn loose() {
    event_with(
        Level::Error,
        format_args!("x = {}", black_box(42)),
        &[("a", "b")],
    );
}

#[test]
fn a_warm_worker_exports_spans_without_allocating() {
    let _alone = sampling_alone(Sampling::All);
    crate::runtime::main_thread(traced(Discard, async {
        for f in [plain, dynamic, large, formatted, burst, loose, unsampled] {
            let (calls, ..) = crate::spawn(measure(1000, 1, f)).await;
            assert_eq!(calls, 0.0);
        }
        set_sampling(at_end(std::time::Duration::MAX));
        // The table of remembered traces grows a last time once full, when the
        // marks its removals leave have used it up: after 3,700 to 5,200 traces,
        // as its random hashing has it. The warm-up has to outlast that.
        for f in [|| held(false), || held(true)] {
            let (calls, ..) = crate::spawn(measure(10_000, HELD, f)).await;
            assert_eq!(calls, 0.0);
        }
    }));
}

/// Run with `--release --features tracing --ignored --nocapture`.
#[test]
#[ignore = "a number to compare, not an assertion"]
fn span_cost() {
    let _alone = sampling_alone(Sampling::All);
    crate::runtime::main_thread(traced(Discard, async {
        let cases: [(&str, fn(), u64); 7] = [
            ("static", plain, 1),
            ("one dynamic", dynamic, 1),
            ("10 attrs 6 events", large, 1),
            ("formatted event", formatted, 1),
            ("burst", burst, BURST),
            ("event outside a span", loose, 1),
            ("not sampled", unsampled, 1),
        ];
        for (name, f, spans) in cases {
            let (calls, bytes, ns) = crate::spawn(measure(300_000 / spans, spans, f)).await;
            println!("{name:<20} {calls:>5.2} alloc {bytes:>6.0} B {ns:>6.0} ns");
        }
        set_sampling(at_end(std::time::Duration::MAX));
        let cases: [(&str, fn()); 2] = [
            ("held, forgotten", || held(false)),
            ("held, kept", || held(true)),
        ];
        for (name, f) in cases {
            let (calls, bytes, ns) = crate::spawn(measure(60_000, HELD, f)).await;
            println!("{name:<20} {calls:>5.2} alloc {bytes:>6.0} B {ns:>6.0} ns");
        }
    }));
}
