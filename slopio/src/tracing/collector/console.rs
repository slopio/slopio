use std::fmt::{self, Write};

use super::Collector;
use crate::tracing::{Batch, Event, KeyValue, SpanData, SpanId, Status, Value};

/// Prints spans to stderr as they end, their events under them.
pub struct ConsoleCollector;

impl Collector for ConsoleCollector {
    async fn export(&mut self, batch: &Batch) {
        let mut out = String::new();
        // Writing to a `String` does not fail.
        let _ = print(&mut out, batch);
        eprint!("{out}");
    }
}

fn print(out: &mut String, batch: &Batch) -> fmt::Result {
    for span in batch.spans() {
        let took = span.end.duration_since(span.start).unwrap_or_default();
        let trace_id = u128::from_be_bytes(span.trace_id.to_bytes());
        write!(
            out,
            "[trace] {trace_id:032x} {:016x}",
            u64::from_be_bytes(span.id.to_bytes())
        )?;
        if span.parent != SpanId::INVALID {
            let parent = u64::from_be_bytes(span.parent.to_bytes());
            write!(out, " under {parent:016x}")?;
        }
        write!(out, " {} {} {took:?}", span.level.as_str(), span.name)?;
        attributes(out, span, &span.attributes)?;
        if let Status::Error(message) = span.status {
            write!(out, " failed: {}", span.str(message))?;
        }
        out.push('\n');
        for event in &span.events {
            out.push_str("    ");
            line(out, span, event)?;
        }
    }
    for loose in batch.events() {
        out.push_str("[event] ");
        if let Some(context) = loose.context {
            write!(out, "{context} ")?;
        }
        line(out, loose.data, loose.event)?;
    }
    if batch.dropped() > 0 {
        writeln!(out, "[trace] {} spans or events lost", batch.dropped())?;
    }
    Ok(())
}

fn line(out: &mut String, span: &SpanData, event: &Event) -> fmt::Result {
    write!(out, "{} {}", event.level.as_str(), span.str(event.message))?;
    attributes(out, span, span.event_attributes(event))?;
    out.push('\n');
    Ok(())
}

fn attributes(out: &mut String, span: &SpanData, attributes: &[KeyValue]) -> fmt::Result {
    for KeyValue { key, value } in attributes {
        match value {
            Value::Bool(v) => write!(out, " {key}={v}")?,
            Value::I64(v) => write!(out, " {key}={v}")?,
            Value::F64(v) => write!(out, " {key}={v}")?,
            Value::Str(v) => write!(out, " {key}={:?}", span.str(*v))?,
        }
    }
    Ok(())
}

#[cfg(all(test, feature = "tracing"))]
mod tests {
    use super::*;
    use crate::tracing::{Exporter, Level, Span};

    #[test]
    fn spans_print_whole_and_events_under_them() {
        let exporter = Exporter::install();
        let span = Span::root("load", Level::Info);
        span.attr_str("path", "/a \"b\"");
        span.event_with(Level::Warn, format_args!("slow"), &[("db", "eu")]);
        span.set_error(format_args!("code {}", 7));
        drop(span);
        crate::tracing::event(Level::Error, format_args!("alone"));

        let mut out = String::new();
        print(&mut out, &exporter.try_next().unwrap()).unwrap();
        let lines: Vec<_> = out.lines().collect();
        assert!(lines[0].starts_with("[trace] ") && lines[0].contains(" INFO load "));
        assert!(
            lines[0].ends_with(r#" path="/a \"b\"" failed: code 7"#),
            "{out}"
        );
        assert_eq!(lines[1], r#"    WARN slow db="eu""#);
        assert_eq!(lines[2..], ["[event] ERROR alone"]);
    }
}
