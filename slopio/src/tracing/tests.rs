use std::fmt;
use std::future::poll_fn;
use std::task::{Context as TaskContext, Poll, Waker};

use super::data::{
    KEPT_ATTRIBUTES, KEPT_EVENTS, KEPT_TEXT, MAX_ATTRIBUTES, MAX_EVENT_ATTRIBUTES, MAX_EVENTS,
    MAX_TEXT,
};
use super::worker::{MAX_POOLED, MAX_WAITING, WORKER};
use super::*;

fn text(span: &SpanData, value: Value) -> &str {
    match value {
        Value::Str(s) => span.str(s),
        other => panic!("not text: {other:?}"),
    }
}

#[test]
fn a_span_reads_back_what_it_recorded() {
    let exporter = Exporter::install();
    let outer = Span::root("outer", Level::Info);
    let inner = Span::under(outer.context().unwrap(), "inner", Level::Info);
    // Interleaved: each call lands on the span it is made on.
    outer.attr_str("path", &String::from("/users/42"));
    inner.attr("rows", 3i64);
    let user = String::from("bob");
    inner.event_with(
        Level::Warn,
        format_args!("slow for {user}"),
        &[("db", "eu")],
    );
    inner.event(Level::Info, format_args!("done"));
    let outer_id = outer.context().unwrap().span;
    drop(outer);
    drop(inner);

    let batch = exporter.try_next().unwrap();
    let [outer, inner] = batch.spans().collect::<Vec<_>>()[..] else {
        panic!("two spans")
    };
    assert_eq!(text(outer, outer.attributes[0].value), "/users/42");
    assert!(outer.events.is_empty());
    assert_eq!(inner.parent, outer_id);
    assert_eq!(inner.trace_id, outer.trace_id);
    assert_eq!(inner.attributes.len(), 1);
    let [slow, done] = &inner.events[..] else {
        panic!("two events")
    };
    assert_eq!(inner.str(slow.message), "slow for bob");
    let [db] = inner.event_attributes(slow) else {
        panic!("one attribute")
    };
    assert_eq!((db.key, text(inner, db.value)), ("db", "eu"));
    assert_eq!(inner.str(done.message), "done");
    assert!(inner.event_attributes(done).is_empty());
}

#[test]
fn a_recycled_span_starts_empty_and_small() {
    let exporter = Exporter::install();
    let span = Span::root("large", Level::Info);
    for _ in 0..100 {
        span.attr_str("k", &"x".repeat(100));
        span.event_with(Level::Info, format_args!("e"), &[("k", "v")]);
    }
    let address = span.data;
    drop(span);
    drop(exporter.try_next());

    let span = Span::root("next", Level::Info);
    assert_eq!(span.data, address, "not recycled");
    span.recorder().unwrap().with(|data| {
        assert!(data.attributes.is_empty() && data.events.is_empty());
        assert!(data.event_attributes.is_empty() && data.text.is_empty());
        assert!(data.text.capacity() <= KEPT_TEXT);
        assert!(data.attributes.capacity() <= KEPT_ATTRIBUTES);
        assert!(data.events.capacity() <= KEPT_EVENTS);
    });
}

#[test]
fn text_past_the_limit_is_cut_on_a_character() {
    let span = Span::root("s", Level::Info);
    span.attr_str("a", &"x".repeat(MAX_TEXT - 1));
    span.attr_str("b", "é");
    span.event(Level::Info, format_args!("{}", String::from("late")));
    span.recorder().unwrap().with(|data| {
        assert_eq!(text(data, data.attributes[1].value), "");
        assert_eq!(data.str(data.events[0].message), "l");
    });
}

#[test]
fn the_pool_is_bounded_and_nothing_is_kept_without_an_exporter() {
    let spans: Vec<_> = (0..MAX_POOLED + 10)
        .map(|_| Span::root("s", Level::Info))
        .collect();
    drop(spans);
    WORKER.with_borrow(|w| {
        assert_eq!(w.pool.len(), MAX_POOLED);
        assert!(w.ended.is_empty());
    });
}

/// Polls `future` to its end, `between` running after each pending poll.
fn drive<F: Future>(future: F, mut between: impl FnMut()) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut cx = TaskContext::from_waker(Waker::noop());
    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(output) => return output,
            Poll::Pending => between(),
        }
    }
}

/// Pending `n` times.
async fn turns(mut n: u32) {
    poll_fn(|_| match n {
        0 => Poll::Ready(()),
        _ => {
            n -= 1;
            Poll::Pending
        }
    })
    .await
}

fn named<'a>(batch: &'a Batch, name: &str) -> &'a SpanData {
    batch.spans().find(|s| s.name == name).expect(name)
}

fn messages(span: &SpanData) -> Vec<&str> {
    span.events.iter().map(|e| span.str(e.message)).collect()
}

fn say(what: &str) {
    event(Level::Info, format_args!("{what}"));
}

/// Two futures polled by one task: each records on its own span, and
/// neither hangs under the other.
#[test]
fn concurrent_futures_keep_to_their_own_span() {
    let exporter = Exporter::install();
    let request = Span::root("request", Level::Info);
    let id = request.context().unwrap().span;
    let query = |name: &'static str, n: u32| {
        async move {
            say(name);
            turns(n).await;
            say(name);
        }
        .instrument(Span::new(name, Level::Info))
    };
    drive(
        async {
            let mut a = std::pin::pin!(query("a", 1));
            let mut b = std::pin::pin!(query("b", 3));
            let (mut a_done, mut b_done) = (false, false);
            poll_fn(|cx| {
                a_done = a_done || a.as_mut().poll(cx).is_ready();
                b_done = b_done || b.as_mut().poll(cx).is_ready();
                say("request");
                if a_done && b_done {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
        }
        .instrument(request),
        || assert_eq!(Context::current(), None),
    );

    let batch = exporter.try_next().unwrap();
    for name in ["a", "b"] {
        let span = named(&batch, name);
        assert_eq!(span.parent, id);
        assert_eq!(messages(span), [name, name]);
    }
    assert_eq!(messages(named(&batch, "request")), ["request"; 4]);
    // Ended when its future did, not when it was dropped with the other's.
    assert_eq!(batch.spans().next().unwrap().name, "a");
}

#[test]
fn scopes_nest_and_unwind() {
    let exporter = Exporter::install();
    say("nowhere");
    let outer = Span::new("outer", Level::Info);
    outer.in_scope(|| {
        let inner = Span::new("inner", Level::Info);
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            inner.in_scope(|| {
                say("in");
                std::panic::resume_unwind(Box::new(()));
            })
        }));
        assert!(unwound.is_err());
        drop(inner);
        say("out");
        attr("k", 1i64);
    });
    assert_eq!(Context::current(), None);
    drop(outer);

    let batch = exporter.try_next().unwrap();
    let (outer, inner) = (named(&batch, "outer"), named(&batch, "inner"));
    assert_eq!(messages(outer), ["out"]);
    assert_eq!(messages(inner), ["in"]);
    assert_eq!(outer.attributes.len(), 1);
    assert_eq!(inner.parent, outer.id);
}

/// Records on the current span while being formatted into it, enough to
/// move everything the outer event may point at.
struct Chatty;

impl fmt::Display for Chatty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<")?;
        for key in keys(50) {
            attr_str(key, "a display, at some length");
            event_with(Level::Info, format_args!("{}", 7), &[("k", "v")]);
        }
        f.write_str(">")
    }
}

#[test]
fn a_display_may_record_on_the_span_it_is_written_to() {
    let exporter = Exporter::install();
    let span = Span::root("s", Level::Info);
    span.in_scope(|| event_with(Level::Info, format_args!("{Chatty}"), &[("last", "one")]));
    drop(span);

    let batch = exporter.try_next().unwrap();
    let span = named(&batch, "s");
    assert_eq!((span.events.len(), span.attributes.len()), (51, 50));
    let last = &span.events[50];
    assert_eq!(span.str(last.message), "<>");
    assert_eq!(span.event_attributes(last)[0].key, "last");
    assert_eq!(span.str(span.events[0].message), "7");
}

#[test]
fn a_display_that_fills_the_span_leaves_no_room_for_its_event() {
    let span = Span::root("s", Level::Info);
    // 50 events each time, then the one they come from.
    span.in_scope(|| (0..3).for_each(|_| event(Level::Info, format_args!("{Chatty}"))));
    span.recorder().unwrap().with(|d| {
        assert_eq!(d.events.len(), MAX_EVENTS);
        assert_eq!(d.dropped_events as usize, 3 * 51 - MAX_EVENTS);
    });
}

/// Speaks when dropped.
struct Last;

impl Drop for Last {
    fn drop(&mut self) {
        say("dropped");
    }
}

#[test]
fn a_future_is_dropped_inside_its_span() {
    let exporter = Exporter::install();
    let held = |n| {
        async move {
            let _last = Last;
            turns(n).await;
        }
        .instrument(Span::root("s", Level::Info))
    };
    // Cancelled half way, never polled, then run to its end.
    let mut cancelled = Box::pin(held(1));
    let mut cx = TaskContext::from_waker(Waker::noop());
    assert!(cancelled.as_mut().poll(&mut cx).is_pending());
    drop(cancelled);
    drop(held(1));
    drive(held(1), || ());

    let batch = exporter.try_next().unwrap();
    let said: Vec<_> = batch.spans().map(messages).collect();
    assert_eq!(said, [vec!["dropped"], vec![], vec!["dropped"]]);
    assert_eq!(Context::current(), None);
}

#[cfg(feature = "simulation")]
#[test]
fn a_task_hangs_its_spans_under_the_one_it_was_spawned_in() {
    use crate::deterministic_testing::FakeRing;
    use crate::runtime::RuntimeInner;

    let (fake, _handle) = FakeRing::builder().virtual_time().build();
    RuntimeInner::simulated(fake).block_on::<(), _>(
        async {
            let exporter = Exporter::install();
            let request = Span::new("request", Level::Info);
            let id = request.context().unwrap();
            let (task, killed) = request.in_scope(|| {
                let task = crate::spawn(async {
                    say("between spans");
                    crate::yield_now().await;
                    let span = Span::new("task", Level::Info);
                    crate::spawn(async {}.instrument(Span::under(
                        span.context().unwrap(),
                        "grandchild",
                        Level::Info,
                    )))
                    .await;
                });
                let killed = crate::spawn(
                    async {
                        let _last = Last;
                        std::future::pending::<()>().await;
                    }
                    .instrument(Span::new("killed", Level::Info)),
                );
                (task, killed)
            });
            // The parent ends first: its tasks only kept where it was.
            drop(request);
            task.await;
            killed.kill();
            crate::yield_now().await;
            crate::yield_now().await;

            let batch = exporter.try_next().unwrap();
            assert!(batch.spans().all(|s| s.trace_id == id.trace_id));
            assert_eq!(named(&batch, "task").parent, id.span);
            assert_eq!(named(&batch, "grandchild").parent, named(&batch, "task").id);
            assert_eq!(messages(named(&batch, "killed")), ["dropped"]);
            assert!(named(&batch, "request").events.is_empty());
            let [loose] = &batch.events().collect::<Vec<_>>()[..] else {
                panic!("one loose event")
            };
            assert_eq!(loose.context, Some(id));
            assert_eq!(loose.data.str(loose.event.message), "between spans");
            assert_eq!(Context::current(), None);
        },
        |run| run(),
    );
}

#[test]
fn a_span_keeps_its_kind_status_and_links() {
    let exporter = Exporter::install();
    let remote: Context = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
        .parse()
        .unwrap();
    let span = Span::under(remote, "s", Level::Info);
    span.set_kind(SpanKind::Server);
    span.link(remote);
    span.in_scope(|| set_error(format_args!("code {}", 7)));
    drop(span);

    let batch = exporter.try_next().unwrap();
    let span = named(&batch, "s");
    assert_eq!((span.trace_id, span.parent), (remote.trace_id, remote.span));
    assert!(span.parent_is_remote);
    assert_eq!(span.kind, SpanKind::Server);
    assert_eq!(span.links, [remote]);
    let Status::Error(message) = span.status else {
        panic!("not an error")
    };
    assert_eq!(span.str(message), "code 7");
    drop(batch);

    // None of it stays for the next one.
    let span = Span::root("next", Level::Info);
    span.recorder().unwrap().with(|d| {
        assert!(!d.parent_is_remote && d.links.is_empty());
        assert_eq!(d.kind, SpanKind::Internal);
        assert!(matches!(d.status, Status::Unset));
    });
}

/// `n` distinct keys, slices of one text.
fn keys(n: usize) -> impl Iterator<Item = &'static str> {
    static TEXT: &str = match std::str::from_utf8(&[b'k'; 512]) {
        Ok(text) => text,
        Err(_) => unreachable!(),
    };
    (1..=n).map(|len| &TEXT[..len])
}

/// OTLP takes a key once.
#[test]
fn an_attribute_set_again_is_replaced_even_in_a_full_span() {
    let span = Span::root("s", Level::Info);
    keys(MAX_ATTRIBUTES).for_each(|key| span.attr(key, 1i64));
    span.attr_str("k", &String::from("again"));
    span.recorder().unwrap().with(|d| {
        assert_eq!((d.attributes.len(), d.dropped_attributes), (128, 0));
        let Value::Str(text) = d.attributes[0].value else {
            panic!("not replaced")
        };
        assert_eq!(d.str(text), "again");
    });
}

#[test]
fn what_a_span_has_no_room_for_is_counted() {
    let span = Span::root("s", Level::Info);
    let mut keys = keys(2 * (MAX_EVENTS + 5));
    for i in 0..MAX_EVENTS + 5 {
        span.attr(keys.next().unwrap(), i as i64);
        span.attr_str(keys.next().unwrap(), "v");
        span.event_with(Level::Info, format_args!("{i}"), &[("k", "v"); 10]);
    }
    span.recorder().unwrap().with(|d| {
        assert_eq!((d.attributes.len(), d.events.len()), (128, 128));
        assert_eq!(d.dropped_events, 5);
        assert_eq!(d.event_attributes.len(), MAX_EVENT_ATTRIBUTES);
        let recorded = 2 * (MAX_EVENTS + 5) + 10 * MAX_EVENTS;
        let kept = MAX_ATTRIBUTES + MAX_EVENT_ATTRIBUTES;
        assert_eq!(d.dropped_attributes as usize, recorded - kept);
        assert!(d.event_attributes(d.events.last().unwrap()).is_empty());
    });
}

#[test]
fn a_collector_that_falls_behind_loses_the_newest_and_is_told() {
    let exporter = Exporter::install();
    let large = "x".repeat(MAX_TEXT);
    let fit = MAX_WAITING / MAX_TEXT;
    for _ in 0..fit + 10 {
        Span::root("s", Level::Info).attr_str("k", &large);
    }
    say("too late");
    let batch = exporter.try_next().unwrap();
    let kept = batch.spans().count();
    assert!(kept < fit && kept > fit / 2, "kept {kept}");
    // The event is small enough to fit where a span did not.
    let recorded = kept + batch.events().count() + batch.dropped() as usize;
    assert_eq!(recorded, fit + 10 + 1);
    drop(batch);

    // Room again, and the count started over.
    drop(Span::root("next", Level::Info));
    let batch = exporter.try_next().unwrap();
    assert_eq!((batch.spans().count(), batch.dropped()), (1, 0));
}

#[test]
fn an_event_outside_any_span_is_exported_on_its_own() {
    say("nobody listens");
    let exporter = Exporter::install();
    let who = String::from("disk");
    event_with(Level::Error, format_args!("{who} full"), &[("path", "/")]);
    drop(Span::root("s", Level::Info));

    let batch = exporter.try_next().unwrap();
    assert_eq!(batch.spans().count(), 1);
    let events: Vec<_> = batch.events().collect();
    let [
        LooseEvent {
            context: None,
            event,
            data,
        },
    ] = events[..]
    else {
        panic!("one event, of no trace")
    };
    assert_eq!(data.str(event.message), "disk full");
    assert!(matches!(event.level, Level::Error));
    assert_eq!(text(data, data.event_attributes(event)[0].value), "/");
}

#[test]
fn a_context_crosses_as_a_traceparent() {
    let context = Span::root("s", Level::Info).context().unwrap();
    let read = context.to_string().parse();
    assert_eq!(
        read,
        Ok(Context {
            remote: true,
            ..context
        })
    );

    let (trace, span) = ("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331");
    let parse = |s: String| s.parse::<Context>();
    assert!(!parse(format!("00-{trace}-{span}-00")).unwrap().sampled);
    // Only the first bit says so.
    assert!(!parse(format!("00-{trace}-{span}-02")).unwrap().sampled);
    assert!(parse(format!("00-{trace}-{span}-03")).unwrap().sampled);
    assert!(parse(format!("01-{trace}-{span}-01-later")).is_ok());
    for invalid in [
        format!("00-{trace}-{span}-01-more"),
        format!("ff-{trace}-{span}-01"),
        format!("00-{trace}-{span}"),
        format!("00-{}-{span}-01", "0".repeat(32)),
        format!("00-{trace}-{}-01", "0".repeat(16)),
        format!("00-{}-{span}-01", trace.to_uppercase()),
        format!("00-+{}-{span}-01", &trace[1..]),
        "00-+1-2".to_string(),
        String::new(),
    ] {
        assert_eq!(parse(invalid.clone()), Err(InvalidTraceparent), "{invalid}");
    }
}

#[test]
fn an_unsampled_caller_is_followed_and_only_warnings_are_kept() {
    let _alone = sampling_alone(Sampling::All);
    let exporter = Exporter::install();
    let header = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00";
    let caller: Context = header.parse().unwrap();
    let span = Span::under(caller, "s", Level::Info);
    span.attr("k", 1i64);
    span.event(Level::Info, format_args!("dropped"));
    span.in_scope(|| {
        let child = Span::new("child", Level::Info);
        // What a third service gets.
        assert_eq!(child.context().unwrap().to_string(), header);
        child.in_scope(|| {
            say("dropped too");
            set_error(format_args!("nowhere to go"));
            event(Level::Warn, format_args!("kept {}", 1));
        });
    });
    span.event(Level::Error, format_args!("kept 2"));
    drop(span);

    let batch = exporter.try_next().unwrap();
    assert_eq!(batch.spans().count(), 0);
    let kept: Vec<_> = batch.events().collect();
    let texts: Vec<_> = kept.iter().map(|e| e.data.str(e.event.message)).collect();
    assert_eq!(texts, ["kept 1", "kept 2"]);
    assert!(kept.iter().all(|e| e.context == Some(caller)));
}

/// The setting is the process's. Here it only shows on an unsampled caller, so
/// the tests that have one hold this.
fn sampling_alone(sampling: Sampling) -> impl Drop {
    use std::sync::{Mutex, MutexGuard};

    static ALONE: Mutex<()> = Mutex::new(());
    struct Reset(#[allow(dead_code)] MutexGuard<'static, ()>);
    impl Drop for Reset {
        fn drop(&mut self) {
            set_sampling(Sampling::All);
        }
    }
    let guard = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    set_sampling(sampling);
    Reset(guard)
}

/// Keeps the roots of the tests running beside.
fn at_end(slower_than: std::time::Duration) -> Sampling {
    Sampling::AtEnd {
        one_in: 1,
        slower_than,
    }
}

fn unsampled_caller(trace: u128) -> Context {
    Context {
        trace_id: trace.into(),
        span: 1.into(),
        remote: true,
        sampled: false,
    }
}

#[test]
fn the_sampling_set_is_the_one_read() {
    use std::time::Duration;
    for slower_than in [Duration::ZERO, Duration::from_micros(500), Duration::MAX] {
        let _alone = sampling_alone(at_end(slower_than));
        assert_eq!(sampling(), at_end(slower_than));
    }
}

#[test]
fn a_held_trace_goes_whole_or_not_at_all() {
    let _alone = sampling_alone(at_end(std::time::Duration::MAX));
    let exporter = Exporter::install();
    for (trace, fails) in [(1, false), (2, true)] {
        let request = Span::under(unsampled_caller(trace), "request", Level::Info);
        // Not known to be kept: what the next service is told.
        assert!(!request.context().unwrap().sampled);
        request.in_scope(|| {
            drop(Span::new("first", Level::Info));
            say("detail");
            let second = Span::new("second", Level::Info);
            if fails {
                second.set_error(format_args!("broken"));
            }
        });
        drop(request);
    }
    let batch = exporter.try_next().unwrap();
    let names: Vec<_> = batch.spans().map(|s| s.name).collect();
    assert_eq!(names, ["first", "second", "request"]);
    assert!(batch.spans().all(|s| s.trace_id == 2.into()));
    assert_eq!(batch.spans().last().unwrap().events.len(), 1);
    assert!(exporter.try_next().is_none());
}

#[test]
fn a_trace_can_be_given_its_own_idea_of_slow() {
    use std::time::Duration;

    let exporter = Exporter::install();
    let request = |caller| {
        Span::under(caller, "request", Level::Info).in_scope(|| {
            // From a span further in, as a router would.
            Span::new("route", Level::Info).in_scope(|| {
                let slower_than = match sampling() {
                    s if s == at_end(Duration::ZERO) => Duration::MAX,
                    _ => Duration::ZERO,
                };
                set_slower_than(slower_than);
            });
        });
        exporter.try_next().map_or(0, |b| b.spans().count())
    };
    let _alone = sampling_alone(at_end(Duration::MAX));
    assert_eq!(request(unsampled_caller(1)), 2);
    set_sampling(at_end(Duration::ZERO));
    assert_eq!(request(unsampled_caller(2)), 0);
    // Not held: nothing to set, and nothing recorded.
    set_sampling(Sampling::All);
    assert_eq!(request(unsampled_caller(3)), 0);
    set_slower_than(Duration::ZERO);
}

#[test]
fn an_error_with_no_room_left_still_keeps_the_trace() {
    let _alone = sampling_alone(at_end(std::time::Duration::MAX));
    let exporter = Exporter::install();
    Span::under(unsampled_caller(1), "s", Level::Info).in_scope(|| {
        (0..200).for_each(|_| say("fill"));
        event(Level::Error, format_args!("one too many"));
    });
    assert_eq!(exporter.try_next().unwrap().spans().count(), 1);
}

#[test]
fn what_is_held_is_bounded_and_the_loss_told_only_if_kept() {
    let _alone = sampling_alone(at_end(std::time::Duration::MAX));
    let exporter = Exporter::install();
    let text = "x".repeat(60 * 1024);
    let fill = |request: &Span| {
        request.in_scope(|| {
            for _ in 0..300 {
                Span::new("child", Level::Info).attr_str("k", &text);
            }
        });
    };
    let first = Span::under(unsampled_caller(1), "first", Level::Info);
    fill(&first);
    // Another still finds room, and gives it all back.
    for trace in 2..20 {
        let other = Span::under(unsampled_caller(trace), "other", Level::Info);
        other.in_scope(|| drop(Span::new("child", Level::Info)));
        fill(&other);
    }
    assert!(exporter.try_next().is_none());

    let failed = Span::under(unsampled_caller(30), "failed", Level::Info);
    failed.in_scope(|| drop(Span::new("child", Level::Info)));
    failed.set_error(format_args!("broken"));
    drop(failed);
    let batch = exporter.try_next().unwrap();
    assert_eq!((batch.spans().count(), batch.dropped()), (2, 0));
    drop(batch);

    first.set_error(format_args!("broken"));
    drop(first);
    let batch = exporter.try_next().unwrap();
    let (sent, lost) = (batch.spans().count() as u64, batch.dropped());
    assert_eq!(sent + lost, 301);
    // Half of 8 MiB.
    assert!((50..70).contains(&sent), "{sent}");
}

#[test]
fn a_kept_trace_is_remembered_for_what_comes_late() {
    let _alone = sampling_alone(at_end(std::time::Duration::MAX));
    let exporter = Exporter::install();
    let request = Span::under(unsampled_caller(1), "request", Level::Info);
    let place = request.context().unwrap();
    request.set_error(format_args!("broken"));
    drop(request);
    // As a detached task would.
    let late = Span::under(place, "late", Level::Info);
    assert!(late.context().unwrap().sampled);
    drop(late);
    assert_eq!(exporter.try_next().unwrap().spans().count(), 2);

    for trace in 2..2000 {
        Span::under(unsampled_caller(trace), "other", Level::Info).set_error(format_args!("e"));
    }
    drop(exporter.try_next());
    drop(Span::under(place, "too late", Level::Info));
    assert!(exporter.try_next().is_none());
}

/// Spans opened under one exporter end under the next.
#[test]
fn a_held_span_outlives_its_exporter() {
    let _alone = sampling_alone(at_end(std::time::Duration::MAX));
    let exporter = Exporter::install();
    let old = Span::under(unsampled_caller(1), "old", Level::Info);
    drop(exporter);
    let exporter = Exporter::install();
    let new = Span::under(unsampled_caller(1), "new", Level::Info);
    drop(old);
    drop(new);
    assert!(exporter.try_next().is_none());
    assert!(WORKER.with_borrow(|w| !w.held.contains(1.into())));
}

#[cfg(feature = "simulation")]
mod exporting {
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    use std::time::Duration;

    use super::super::collector::{Failure, Signal, export_lost};
    use super::super::worker::FLUSH_TIMEOUT;
    use super::*;
    use crate::deterministic_testing::FakeRing;
    use crate::runtime::RuntimeInner;
    use crate::runtime::time::Sleep;

    fn simulated<F: Future>(root: F) -> F::Output {
        let (fake, _handle) = FakeRing::builder().virtual_time().build();
        RuntimeInner::simulated(fake).block_on::<(), _>(root, |run| run())
    }

    /// Takes `delay` per batch, and records spans of its own.
    struct Names {
        seen: Rc<RefCell<Vec<&'static str>>>,
        delay: Duration,
    }

    impl Collector for Names {
        async fn export(&mut self, batch: &Batch) {
            say("the collector talks");
            crate::spawn(async {
                say("so does its task");
                Span::new("export", Level::Info).in_scope(|| say("exported"));
            })
            .instrument(Span::new("batch", Level::Info))
            .await;
            assert_eq!(batch.events().count(), 0);
            if !self.delay.is_zero() {
                Sleep::during(self.delay).await;
            }
            self.seen.borrow_mut().extend(batch.spans().map(|s| s.name));
        }
    }

    #[test]
    fn the_last_spans_are_exported_and_the_collectors_own_are_not() {
        let seen = Rc::new(RefCell::new(Vec::new()));
        let names = Names {
            seen: seen.clone(),
            delay: Duration::from_millis(100),
        };
        let output = simulated(traced(names, async {
            drop(Span::new("first", Level::Info));
            Sleep::during(Duration::from_millis(50)).await;
            // While the first batch is on its way.
            drop(Span::new("second", Level::Info));
            async {}.instrument(Span::new("last", Level::Info)).await;
            7
        }));
        assert_eq!(output, 7);
        assert_eq!(seen.take(), ["first", "second", "last"]);
        WORKER.with_borrow(|w| assert!(!w.exporting && w.ended.is_empty()));
    }

    /// When it was given metrics, and the spans before each.
    struct Metrics {
        given: Rc<RefCell<Vec<(Duration, usize)>>>,
        started: std::time::SystemTime,
        spans: usize,
    }

    impl Collector for Metrics {
        async fn export(&mut self, batch: &Batch) {
            self.spans += batch.spans().count();
        }

        fn metrics_every(&self) -> Option<Duration> {
            Some(Duration::from_secs(10))
        }

        async fn export_metrics(&mut self) {
            let at = crate::runtime::now().duration_since(self.started).unwrap();
            self.given.borrow_mut().push((at, self.spans));
        }
    }

    #[test]
    fn metrics_are_asked_for_at_intervals_and_at_the_end() {
        let given = Rc::new(RefCell::new(Vec::new()));
        let seen = given.clone();
        simulated(async {
            let metrics = Metrics {
                given,
                started: crate::runtime::now(),
                spans: 0,
            };
            let root = async {
                // Spans all along do not put it off.
                for _ in 0..300 {
                    drop(Span::new("s", Level::Info));
                    Sleep::during(Duration::from_millis(100)).await;
                }
                drop(Span::new("last", Level::Info));
            };
            traced(metrics, root).await;
        });
        let seen = seen.take();
        let at: Vec<_> = seen.iter().map(|(at, _)| at.as_secs()).collect();
        assert_eq!(at, [6, 16, 26, 30]);
        assert_eq!(seen[3].1, 301, "the last ones come first");
    }

    /// Delivers nothing.
    struct Failing;

    impl Collector for Failing {
        async fn export(&mut self, batch: &Batch) {
            let count = batch.spans().count() as u64;
            export_lost(Signal::Traces, count, Failure::Refused, "in a test");
        }
    }

    #[test]
    fn what_is_lost_is_counted_by_reason() {
        simulated(traced(Failing, async {
            (0..3).for_each(|_| drop(Span::new("s", Level::Info)));
            Sleep::during(Duration::from_millis(50)).await;
            // More than the queue holds, before the collector runs.
            let text = "x".repeat(60 * 1024);
            for _ in 0..200 {
                Span::new("large", Level::Info).attr_str("k", &text);
            }
        }));
        let mut lost = std::collections::HashMap::new();
        crate::metrics::read(|metric| {
            assert_eq!(metric.name(), "slopio.export.lost");
            for point in metric.points() {
                let crate::metrics::Value::Counter(n) = point.value else {
                    panic!("not a counter")
                };
                let labels: Vec<_> = point.labels().collect();
                assert_eq!(labels[0], ("signal", "traces"));
                lost.insert(labels[1].1, n);
            }
        });
        assert_eq!(lost.len(), 2, "{lost:?}");
        assert!(lost["behind"] > 50);
        assert_eq!(lost["behind"] + lost["refused"], 203);
    }

    struct Stuck(Rc<Cell<bool>>);

    impl Collector for Stuck {
        async fn export(&mut self, _: &Batch) {
            std::future::pending().await
        }
    }

    impl Drop for Stuck {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    #[test]
    fn a_stuck_collector_holds_the_end_for_five_seconds() {
        let dropped = Rc::new(Cell::new(false));
        // Twice: the first leaves the thread able to export again.
        for _ in 0..2 {
            dropped.set(false);
            let waited = simulated(async {
                let start = crate::runtime::now();
                traced(Stuck(dropped.clone()), async {
                    drop(Span::new("s", Level::Info));
                })
                .await;
                crate::runtime::now().duration_since(start).unwrap()
            });
            assert!(waited >= FLUSH_TIMEOUT && waited < FLUSH_TIMEOUT * 2);
            assert!(dropped.get());
        }
        // What it held is lost, once each time.
        let text = crate::metrics::current().to_string();
        let lost = "slopio.export.lost{signal=\"traces\",reason=\"stopped\"} 2\n";
        assert_eq!(text, lost);
    }
}

#[cfg(not(miri))]
mod cost;
