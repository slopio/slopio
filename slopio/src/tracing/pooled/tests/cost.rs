//! What a span costs, against the current one. Miri has no allocation count.

use std::hint::black_box;
use std::time::Instant;

use super::*;
use crate::allocator::count;
use crate::tracing as current;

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
        for _ in 0..10 {
            attr_str("k", "a value");
        }
        for _ in 0..6 {
            event_with(Level::Error, format_args!("evt"), &[("a", "b")]);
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

async fn export() {
    let exporter = Exporter::install();
    loop {
        let batch = exporter.next().await;
        black_box(batch.iter().count());
    }
}

#[test]
fn a_warm_worker_exports_spans_without_allocating() {
    crate::runtime::main_thread(async {
        let exporter = crate::spawn(export());
        crate::yield_now().await;
        for f in [plain, dynamic, large, formatted, burst] {
            let (calls, ..) = crate::spawn(measure(1000, 1, f)).await;
            assert_eq!(calls, 0.0);
        }
        exporter.kill();
    });
}

struct Discard;

impl current::Collector for Discard {
    async fn process(&mut self, batch: Vec<current::SpanWrapper>) {
        black_box(batch.len());
    }
}

mod old {
    use super::*;
    use current::{KeyValue, event_attrs, new_span};

    pub fn plain() {
        let _s = new_span("s", Level::Error).attr(KeyValue::new("k", 1i64));
    }

    pub fn dynamic() {
        let _s = new_span("s", Level::Error).attr_dyn("path", "/users/42");
    }

    pub fn large() {
        let mut s = new_span("s", Level::Error);
        for _ in 0..10 {
            s = s.attr_dyn("k", "a value");
        }
        for _ in 0..6 {
            event_attrs(Level::Error, "evt", &[("a", "b")]);
        }
    }

    pub fn formatted() {
        let _s = new_span("s", Level::Error);
        crate::error!("x = {}", black_box(42));
    }

    pub fn burst() {
        (0..BURST).for_each(|_| dynamic());
    }
}

/// Both spans under the same load. Run with
/// `--release --features tracing --ignored --nocapture`.
#[test]
#[ignore = "a number to compare, not an assertion"]
fn compare_with_the_current_span() {
    async fn run(which: &str, cases: [fn(); 5]) {
        let names = [
            "static",
            "one dynamic",
            "10 attrs 6 events",
            "formatted event",
            "burst",
        ];
        for (name, f) in names.into_iter().zip(cases) {
            let (rounds, spans) = if name == "burst" {
                (4_000, BURST)
            } else {
                (300_000, 1)
            };
            let (calls, bytes, ns) = crate::spawn(measure(rounds, spans, f)).await;
            println!("{which:<8} {name:<18} {calls:>5.2} alloc {bytes:>6.0} B {ns:>6.0} ns");
        }
    }

    crate::main_thread_traced::<(), _, _>(
        || Discard,
        run(
            "current",
            [
                old::plain,
                old::dynamic,
                old::large,
                old::formatted,
                old::burst,
            ],
        ),
    );
    crate::runtime::main_thread(async {
        let exporter = crate::spawn(export());
        crate::yield_now().await;
        run("pooled", [plain, dynamic, large, formatted, burst]).await;
        exporter.kill();
    });
}
