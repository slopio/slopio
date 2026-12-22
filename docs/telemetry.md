# Telemetry

The runtime ships its own tracing: spans, events, W3C trace propagation and OpenTelemetry export, with no dependency on the `tracing` or `opentelemetry` crates. It is off unless you ask for it: the API is still there to call, and compiles to nothing.

## Turning it on

Telemetry is a Cargo feature. With it on, `main_thread_with` and `thread_per_core_with` print spans and events to stderr; `main_thread_traced`, `thread_per_core_traced` and `Topology::traced` take a closure that builds the collector instead, called once on each worker.

| Feature | What you get |
|---------|--------------|
| none | No spans, no events, no [metrics](metrics.md). The macros compile to nothing. |
| `tracing` | Spans and events, printed to stderr as they end. Metrics, for the program to read. |
| `tracing` + `local_debug_collector` | `LocalDebugCollector`: spans and events written as JSONL files, one file per worker, rotated by size and age, capped on disk. For reading traces locally without a backend. |
| `otlp` on slopio-h2 | `OtlpCollector`: spans exported over OTLP/gRPC to a backend such as Tempo or Jaeger. It lives in slopio-h2 because it needs an HTTP/2 client. |

```rust
let endpoint = "127.0.0.1:4317".parse().unwrap();
let service = OtlpService { name: "api".into(), version: None, host_name: None };
slopio::thread_per_core_traced::<Ring, _, _>(
    move || OtlpCollector::<Ring>::new(endpoint, &service),
    |ctx| Box::pin(worker(ctx)),
);
```

`OtlpService` becomes the resource the backend files spans under, with each worker's index as `service.instance.id`. `OtlpCollector` receives its responses into a buffer ring of yours, so the ring it names must be one the runtime was started with. Any type implementing `Collector` can be plugged in the same way.

The verbosity ceiling is also a feature, chosen at compile time: `up_to_error`, `up_to_warn`, `up_to_info`, `up_to_debug`, `up_to_trace` or `up_to_off`, with `_in_release` variants that apply to release builds only. Without any of them, debug builds emit everything and release builds emit `info` and up. A span or event above the ceiling is not filtered, it is removed by the compiler along with the code that formats its arguments.

## Spans and events

A `Span` is open from its creation to its drop, and is current only for the code you run in it:

```rust
use slopio::tracing::{self, Instrument, Level, Span};

// A future: current whenever it is polled, ended when it is over.
handle(stream).instrument(Span::new("request", Level::Info)).await;

// Synchronous code.
slopio::span!(Level::Debug, "parse").in_scope(|| parse(bytes));
```

**Holding a span does not make it current.** `let _span = info_span!("load");` times what follows, but spans opened there do not nest under it. There is deliberately no guard for that: held across an `await`, it would claim what other futures of the task record.

`Span::new` opens under the current span, or starts a trace; `Span::root` always starts one; `Span::under` hangs it under a `Context` you hold. Two futures polled by one task, each in its span, keep to their own. A task hangs its spans under the one it was spawned in, even once that one has ended.

An attribute set twice keeps the last value. Log with `info!`, `warn!`, `error!`, `debug!` and `trace!`. The event lands on the current span. Without one it is exported on its own, with the trace its task was spawned in. On the current span too: `tracing::attr`, `attr_str`, `event_with`, `set_ok` and `set_error`; the same are methods of `Span`, with `set_kind` and `link`.

## Propagation

A `Context` is a place in a trace. It prints as a W3C `traceparent` header value and parses from one, strictly. `Context::current()` is what to send, and `Span::under` the parsed context joins the caller's trace.

The flag it carries is honoured: a trace its caller keeps is kept here, and one its caller does not is not recorded here either, unless this service [chooses at the end](#keeping-fewer-traces). It is passed on as such.

## Keeping fewer traces

By default every trace is kept. `Sampling::AtStart` chooses as a trace starts, and all of its spans follow, across tasks and services:

```rust
tracing::set_sampling(Sampling::AtStart { one_in: 100 });
```

It can be called at any time, from any thread, on a signal or from an admin route for instance. The `sampling` example reads it again from a file on `SIGHUP`. Traces already started stay as they were chosen; `tracing::sampling()` is what to put back afterwards. A trace joined through `Span::under` follows its caller.

A trace that is not kept records nothing and passes its `Context` on. Its `warn!` and `error!` are still exported, on their own, with its trace id. An error only told through `set_error` is not.

`Sampling::AtEnd` also keeps the traces that turn out to matter, whole:

```rust
tracing::set_sampling(Sampling::AtEnd {
    one_in: 100,
    slower_than: Duration::from_millis(500),
});
```

One in 100 is kept from its start, as above. The others are recorded in memory, and exported if a warning, an error or a `set_error` is recorded in them, or if they last 500 ms or more; `Duration::MAX` leaves slowness out. This is decided when the last of their open spans ends, or as soon as a span ends with the answer known. Otherwise they are forgotten. A detached task whose spans are still open delays the decision, and one that opens more later follows it.

What is slow depends on the route. Once it is known, a handler can say so for the current trace:

```rust
tracing::set_slower_than(Duration::from_secs(10));
```

`Duration::MAX` is for a stream or a long poll, never slow. Say it early: a trace already found slow by the general setting stays kept.

- **Each worker of each service decides for its own part.** An error in one does not bring back what the others recorded. The services called while a trace is undecided are told it is not kept: with `AtEnd` too, they judge their own part.
- **The first span should be the request, not the connection.** What it holds is undecided for as long as it is open, and a connection open for long makes everything on it slow.
- **It costs as much as recording everything**, less the export. Per worker, 8 MiB of ended spans wait for a decision, and one trace takes no more than what is left for the others. What finds no room is counted as lost if its trace is kept.

Kept traces are a sample: they do not count requests.

## Writing a collector

`Collector::export` is given a `Batch`: `spans()`, `events()` for those outside any span, and `dropped()`. Dynamic text belongs to its span, so it is read through it, `span.str(text)`, and cannot be kept past the batch. What the collector and the tasks it spawns record is ignored: it would feed itself forever.

One that takes [metrics](metrics.md) too says how often in `metrics_every`, and is then called on `export_metrics`.

When the root future returns, the worker waits up to five seconds for the last spans to be exported. A span still open then, in a task left running, is not exported.

## When the export fails

What cannot be delivered is lost, and the runtime tells of it in two places, since the collector is the one place that cannot be told. On stderr, once for the process, as it starts failing, as it works again after ten seconds without a failure, and as the program stops if it never did:

```text
slopio: exporting traces fails, unreachable: 127.0.0.1:4317: Connection refused
slopio: exporting traces works again, having failed for 130.0s: 48210 lost
slopio: stopping, traces still not exported: 312 lost
```

And in the [metric](metrics.md) `slopio.export.lost`, by `signal` (`traces`, `logs`) and `reason`: `unreachable`, `refused`, `timeout`, `unsupported`, `behind` when more is recorded than the collector can follow, `stopped` for what was still waiting at the end. A counter is sent as a total, so the losses of an outage arrive with the first export after it.

A collector of yours takes part by calling `export_sent` and `export_lost`, from `slopio::tracing::collector`.

## Cost

Telemetry is designed so that you can leave it on in production at the `info` level.

- **Compile-time filtering.** Anything above the ceiling costs nothing, not even a branch.
- **No heap allocation per span.** A span holds its text in one buffer, and the worker opens exported spans again. Once warm, nothing is allocated.
- **Timestamps are free.** Spans and events use the runtime's cached clock, see [time](time.md): what begins and ends in one turn of the event loop lasts 0.
- **Export is off the hot path.** An ended span is queued on its worker and the exporter runs as an ordinary task on the same thread. Nothing blocks and no lock is taken.
- **Memory is bounded.** Per worker, 8 MiB of ended spans wait for the collector, and the newest are dropped past that. `Sampling::AtEnd` holds as much again. A span holds 128 attributes, 128 events, 128 links and 64 KiB of text. What is left out is counted and reported.

## What is not there yet

The OTLP exporter has one setting, the endpoint, over plaintext HTTP/2; a batch that fails or is unanswered after ten seconds is [lost](#when-the-export-fails), not sent again. It has no compression, no TLS, no authentication headers, and does not read the standard `OTEL_*` environment variables.
