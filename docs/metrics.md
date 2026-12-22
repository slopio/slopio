# Metrics

Counters and gauges, one set per worker. A trace tells why one request was slow; a metric counts them all, which [sampled](telemetry.md#keeping-fewer-traces) traces cannot.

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
        open: Gauge = "http.server.connections",
    }
}

HTTP.open.add(1);
HTTP.requests.add(1, Route::Users, Outcome::Served);
```

- A `Counter` only goes up: `add`. A `Gauge` goes both ways: `add` and `set`.
- A key is a name, or a string when it has a dot, as OpenTelemetry's own do.
- A metric takes up to four labels, each checked by the compiler.

**A label takes no value but those of its enum**, so an id or a path cannot become one. Those belong in an attribute of the span. A route is one when the router knows it at compile time, with a value such as `Other` for the rest.

## Reading them

`slopio::metrics::read` gives every metric of the calling worker with the series used so far, and `slopio::metrics::current()` prints them, a line each:

```text
http.server.requests{http.route="/users/{id}",outcome="served"} 1
http.server.connections 1
```

Each worker only sees its own; the whole is their sum. The `metrics` example prints them every few seconds.

## Cost

All series are known at compile time, so a metric is an array and counting is an addition: nothing is hashed, locked or shared. The first use on a worker allocates its struct, kept for as long as the process lives; nothing allocates after.

Memory is the product of the labels' values, 8 bytes each for a counter and 16 for a gauge, on every worker. A metric of more than 4096 series does not compile.

## What is not there yet

Histograms, and the export over OTLP: metrics can only be read from the program.
