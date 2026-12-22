//! Without the `tracing` feature.

use std::time::Duration;

use super::*;

crate::label! {
    enum Outcome { Served = "served", Failed = "failed" }
}

crate::metrics! {
    static HTTP: HttpMetrics {
        requests: Counter[outcome: Outcome] = "requests",
        open: Gauge = "open",
        latency: Histogram[outcome: Outcome] = "latency",
    }
}

/// Not even what a first use would.
#[test]
fn nothing_is_kept_nor_allocated() {
    #[cfg(not(miri))]
    let before = crate::allocator::count::get();
    HTTP.requests.add(1, Outcome::Served);
    HTTP.open.add(1);
    HTTP.open.set(3);
    HTTP.latency.record(Duration::from_secs(1), Outcome::Failed);
    read(|metric| panic!("{}", metric.name()));
    #[cfg(not(miri))]
    assert_eq!(crate::allocator::count::get(), before);
    assert_eq!(current().to_string(), "");
    const { assert!(!ENABLED) };
}
