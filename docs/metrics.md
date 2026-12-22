# Metrics

Counters, gauges and histograms, one set per worker. A trace tells why one request was slow; a metric counts them all, which [sampled](telemetry.md#keeping-fewer-traces) traces cannot.

They come with the `tracing` feature. Without it the declarations and the calls still compile, to nothing: no number is kept, nothing is allocated, and `slopio::metrics::current()` is empty. `slopio::metrics::ENABLED` tells which, to skip what only serves a metric, such as reading the clock.

## Declaring them

A label is an enum, and metrics are declared together:

```rust
slopio::label! {
    pub enum Route { Users = "/users/{id}", Orders = "/orders" }
}
slopio::label! {
    pub enum Outcome { Served = "served", Failed = "failed" }
}

slopio::metrics! {
    pub static HTTP: HttpMetrics {
        requests: Counter["http.route": Route, outcome: Outcome] = "http.server.requests",
        latency: Histogram["http.route": Route] = "http.server.request.duration",
        open: Gauge = "http.server.connections",
    }
}

HTTP.open.add(1);
HTTP.requests.add(1, Route::Users, Outcome::Served);
HTTP.latency.record(took, Route::Users);
```

- A `Counter` only goes up: `add`. A `Gauge` goes both ways: `add` and `set`.
- A `Histogram` takes durations: `record`. It counts how many fell in each of 104 buckets, from a microsecond to a minute, each 19% wider than the one before. That tells how long the fastest 99% took to within a bucket, with nothing to configure. What is shorter or longer is counted in the first or last one.
- A key is a name, or a string when it has a dot, as OpenTelemetry's own do.
- A metric takes up to four labels, each checked by the compiler.

**A label takes no value but those of its enum**, so an id or a path cannot become one. Those belong in an attribute of the span. A route is one when the router knows it at compile time, with a value such as `Other` for the rest.

## Reading them

`slopio::metrics::read` gives every metric of the calling worker with the series used so far, and `slopio::metrics::current()` prints them, a line each:

```text
http.server.requests{http.route="/users/{id}",outcome="served"} 1
http.server.request.duration{http.route="/users/{id}"} count=1 sum=12.000ms p50<13.139ms p95<13.139ms p99<13.139ms
http.server.connections 1
```

Each worker only sees its own; the whole is their sum. The `metrics` example prints them every few seconds.

## Cost

All series are known at compile time, so a metric is an array and counting is an addition: nothing is hashed, locked or shared. The first use on a worker allocates its struct, kept for as long as the process lives; nothing allocates after, but for each series of a histogram the first time it is used.

Memory is the product of the labels' values, 8 bytes each for a counter or a histogram and 16 for a gauge, on every worker. A series of a histogram takes 840 more once used. A metric of more than 4096 series does not compile.

## Exporting them

`OtlpCollector` in slopio-h2 sends them with the [spans](telemetry.md), on the same connection: all that the worker counted since it started, every ten seconds and once more as it stops. What counts is the last one received, so a lost one leaves a gap in a curve and no error in a total. Workers send in turn, each under its own `service.instance.id`, for the backend to add up.

## What is not there yet

A histogram only takes durations.
