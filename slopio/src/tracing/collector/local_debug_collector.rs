use std::fs::{File, OpenOptions, read_dir};
use std::io::Write;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::tracing::collector::{Collector, Failure, Signal, export_lost, export_sent};
use crate::tracing::{
    Batch, Event, KeyValue, LooseEvent, SpanData, SpanId, SpanKind, Status, Value, thread_id,
};

// ─── Config ───────────────────────────────────────────────────────────────────

/// Configuration for the local-debug collector. Set once before starting the
/// runtime via [`set_local_debug_config`]; subsequent calls have no effect.
pub struct LocalDebugConfig {
    /// Directory where per-worker trace files are written. Created if missing.
    pub dir: PathBuf,
    /// Rotate the current file once it reaches this many bytes.
    pub max_file_size: u64,
    /// Rotate the current file after this elapsed time, regardless of size.
    pub rotate_every: Duration,
    /// Hard cap on total bytes on disk for this worker's files. Older files
    /// are pruned on rotation to stay under this cap. Always rounded up to at
    /// least `max_file_size` so the file we just rotated out isn't immediately
    /// reaped before the next one opens.
    pub per_worker_size_cap: u64,
    /// Prefix for trace filenames: `{prefix}-core{NNN}-{unix_seconds}.jsonl`.
    pub file_prefix: &'static str,
}

impl Default for LocalDebugConfig {
    fn default() -> Self {
        Self {
            dir: std::env::temp_dir().join("runtime-traces"),
            max_file_size: 64 * 1024 * 1024,
            rotate_every: Duration::from_secs(3600),
            per_worker_size_cap: 1024 * 1024 * 1024,
            file_prefix: "traces",
        }
    }
}

static LOCAL_DEBUG_CONFIG: OnceLock<LocalDebugConfig> = OnceLock::new();

/// Set the local-debug collector config. Call before runtime startup.
/// Has no effect if called more than once.
pub fn set_local_debug_config(config: LocalDebugConfig) {
    let _ = LOCAL_DEBUG_CONFIG.set(config);
}

fn local_debug_config() -> &'static LocalDebugConfig {
    LOCAL_DEBUG_CONFIG.get_or_init(LocalDebugConfig::default)
}

// ─── Collector ────────────────────────────────────────────────────────────────

/// Writes spans, and events outside any, as JSONL to per-worker files under [`LocalDebugConfig::dir`].
/// One file per worker thread, rotated by size or elapsed time. Older files
/// are pruned to stay under [`LocalDebugConfig::per_worker_size_cap`].
///
/// Intended for **local debugging**, not production: writes are synchronous
/// (`std::fs::File::write_all`), no fsync, no shipping pipeline.
pub struct LocalDebugCollector {
    thread_id: usize,
    file: Option<File>,
    current_size: u64,
    opened_at: Instant,
    encode_buf: Vec<u8>,
    config: &'static LocalDebugConfig,
}

impl Default for LocalDebugCollector {
    fn default() -> Self {
        let config = local_debug_config();
        if let Err(e) = std::fs::create_dir_all(&config.dir) {
            eprintln!(
                "LocalDebugCollector: failed to create {}: {}",
                config.dir.display(),
                e
            );
        }
        Self {
            thread_id: thread_id().unwrap_or(0),
            file: None,
            current_size: 0,
            opened_at: Instant::now(),
            encode_buf: Vec::with_capacity(8192),
            config,
        }
    }
}

impl Collector for LocalDebugCollector {
    async fn export(&mut self, batch: &Batch) {
        if self.needs_rotation() {
            self.rotate();
        }
        self.encode_buf.clear();
        for span in batch.spans() {
            encode_span(&mut self.encode_buf, span);
        }
        for event in batch.events() {
            encode_loose(&mut self.encode_buf, &event);
        }
        if batch.dropped() > 0 {
            let _ = writeln!(self.encode_buf, r#"{{"lost":{}}}"#, batch.dropped());
        }
        if self.encode_buf.is_empty() {
            return;
        }

        let written = self.write();
        for (signal, count) in [
            (Signal::Traces, batch.spans().count()),
            (Signal::Logs, batch.events().count()),
        ] {
            match &written {
                _ if count == 0 => {}
                Ok(()) => export_sent(signal),
                Err(e) => {
                    let why = format_args!("writing to {}: {e}", self.config.dir.display());
                    export_lost(signal, count as u64, Failure::Unreachable, why);
                }
            }
        }
    }
}

impl LocalDebugCollector {
    fn write(&mut self) -> std::io::Result<()> {
        let file = match &mut self.file {
            Some(file) => file,
            None => {
                let file = self.create()?;
                self.current_size = 0;
                self.opened_at = Instant::now();
                self.file.insert(file)
            }
        };
        file.write_all(&self.encode_buf)?;
        self.current_size += self.encode_buf.len() as u64;
        Ok(())
    }

    fn needs_rotation(&self) -> bool {
        self.file.is_some()
            && (self.current_size >= self.config.max_file_size
                || self.opened_at.elapsed() >= self.config.rotate_every)
    }

    fn rotate(&mut self) {
        self.file = None;
        self.prune_old_files();
    }

    fn create(&self) -> std::io::Result<File> {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let path = self.config.dir.join(format!(
            "{}-core{:03}-{}.jsonl",
            self.config.file_prefix, self.thread_id, ts
        ));
        OpenOptions::new().create(true).append(true).open(&path)
    }

    fn prune_old_files(&self) {
        let prefix = format!("{}-core{:03}-", self.config.file_prefix, self.thread_id);
        let mut entries: Vec<(PathBuf, u64, SystemTime)> = match read_dir(&self.config.dir) {
            Ok(rd) => rd
                .filter_map(|e| e.ok())
                .filter_map(|e| {
                    let path = e.path();
                    let name = path.file_name()?.to_str()?;
                    if !name.starts_with(&prefix) || !name.ends_with(".jsonl") {
                        return None;
                    }
                    let meta = e.metadata().ok()?;
                    let modified = meta.modified().ok()?;
                    Some((path, meta.len(), modified))
                })
                .collect(),
            Err(_) => return,
        };

        // Guard against silly configs: keep at least one full file's worth.
        let cap = self
            .config
            .per_worker_size_cap
            .max(self.config.max_file_size);
        let mut remaining: u64 = entries.iter().map(|(_, sz, _)| *sz).sum();
        if remaining <= cap {
            return;
        }

        entries.sort_by_key(|(_, _, mt)| *mt);
        for (path, size, _) in entries {
            if remaining <= cap {
                break;
            }
            if std::fs::remove_file(&path).is_ok() {
                remaining = remaining.saturating_sub(size);
            }
        }
    }
}

// ─── JSONL encoding ───────────────────────────────────────────────────────────

fn encode_span(out: &mut Vec<u8>, span: &SpanData) {
    let trace_id = u128::from_be_bytes(span.trace_id.to_bytes());
    let _ = write!(
        out,
        r#"{{"trace_id":"{trace_id:032x}","span_id":"{}""#,
        hex(span.id)
    );
    if span.parent != SpanId::INVALID {
        let _ = write!(out, r#","parent_span_id":"{}""#, hex(span.parent));
    }
    write_text(out, "name", span.name);
    write_text(out, "level", span.level.as_str());
    write_text(out, "kind", span_kind_str(span.kind));
    let _ = write!(
        out,
        r#","start_unix_nano":{},"end_unix_nano":{}"#,
        nanos(span.start),
        nanos(span.end)
    );
    match span.status {
        Status::Unset => {}
        Status::Ok => write_text(out, "status", "OK"),
        Status::Error(message) => {
            write_text(out, "status", "ERROR");
            write_text(out, "status_message", span.str(message));
        }
    }
    write_attributes(out, span, &span.attributes);
    write_list(out, "events", &span.events, |out, event| {
        out.push(b'{');
        encode_event(out, span, event);
        out.push(b'}');
    });
    write_list(out, "links", &span.links, |out, link| {
        let _ = write!(out, r#""{link}""#);
    });
    for (what, n) in [
        ("dropped_attributes", span.dropped_attributes),
        ("dropped_events", span.dropped_events),
        ("dropped_links", span.dropped_links),
    ] {
        if n > 0 {
            let _ = write!(out, r#","{what}":{n}"#);
        }
    }
    out.extend_from_slice(b"}\n");
}

fn encode_loose(out: &mut Vec<u8>, loose: &LooseEvent<'_>) {
    out.push(b'{');
    encode_event(out, loose.data, loose.event);
    if let Some(context) = loose.context {
        let trace_id = u128::from_be_bytes(context.trace_id.to_bytes());
        let _ = write!(
            out,
            r#","trace_id":"{trace_id:032x}","parent_span_id":"{}""#,
            hex(context.span)
        );
    }
    out.extend_from_slice(b"}\n");
}

/// The fields of an event, without the braces.
fn encode_event(out: &mut Vec<u8>, span: &SpanData, event: &Event) {
    let _ = write!(out, r#""time_unix_nano":{}"#, nanos(event.time));
    write_text(out, "message", span.str(event.message));
    write_text(out, "level", event.level.as_str());
    write_attributes(out, span, span.event_attributes(event));
}

fn write_attributes(out: &mut Vec<u8>, span: &SpanData, attributes: &[KeyValue]) {
    write_list(out, "attributes", attributes, |out, kv| {
        out.extend_from_slice(br#"{"key":""#);
        write_escaped(out, kv.key.as_bytes());
        out.extend_from_slice(br#"","value":"#);
        write_value(out, span, kv.value);
        out.push(b'}');
    });
}

/// `,"key":[...]`, nothing if `items` is empty.
fn write_list<T>(out: &mut Vec<u8>, key: &str, items: &[T], write: impl Fn(&mut Vec<u8>, &T)) {
    if items.is_empty() {
        return;
    }
    let _ = write!(out, r#","{key}":["#);
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        write(out, item);
    }
    out.push(b']');
}

/// `,"key":"text"`.
fn write_text(out: &mut Vec<u8>, key: &str, text: &str) {
    let _ = write!(out, r#","{key}":""#);
    write_escaped(out, text.as_bytes());
    out.push(b'"');
}

fn hex(id: SpanId) -> String {
    format!("{:016x}", u64::from_be_bytes(id.to_bytes()))
}

fn nanos(time: SystemTime) -> u128 {
    time.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos())
}

fn span_kind_str(kind: SpanKind) -> &'static str {
    match kind {
        SpanKind::Internal => "Internal",
        SpanKind::Server => "Server",
        SpanKind::Client => "Client",
        SpanKind::Producer => "Producer",
        SpanKind::Consumer => "Consumer",
    }
}

fn write_value(out: &mut Vec<u8>, span: &SpanData, v: Value) {
    match v {
        Value::Bool(b) => {
            let _ = write!(out, "{}", b);
        }
        Value::I64(i) => {
            let _ = write!(out, "{}", i);
        }
        // JSON has neither NaN nor infinities.
        Value::F64(f) if !f.is_finite() => out.extend_from_slice(b"null"),
        Value::F64(f) => {
            let _ = write!(out, "{}", f);
        }
        Value::Str(s) => {
            out.push(b'"');
            write_escaped(out, span.str(s).as_bytes());
            out.push(b'"');
        }
    }
}

fn write_escaped(out: &mut Vec<u8>, s: &[u8]) {
    for &b in s {
        match b {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            0..=0x1F => {
                let _ = write!(out, "\\u{:04x}", b);
            }
            _ => out.push(b),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tracing::{Exporter, Level, Span};

    #[test]
    fn a_span_and_a_loose_event_as_json_lines() {
        let exporter = Exporter::install();
        let span = Span::root("load", Level::Info);
        span.attr("ratio", f64::NAN);
        span.event_with(
            Level::Error,
            format_args!("disk \"{}\"", "a"),
            &[("k", "v")],
        );
        drop(span);
        crate::tracing::event(Level::Warn, format_args!("alone"));
        let batch = exporter.try_next().unwrap();

        let mut out = Vec::new();
        encode_span(&mut out, batch.spans().next().unwrap());
        let line = String::from_utf8(out).unwrap();
        for part in [
            r#""name":"load","level":"INFO","kind":"Internal""#,
            r#""attributes":[{"key":"ratio","value":null}]"#,
            r#""message":"disk \"a\"","level":"ERROR","attributes":[{"key":"k","value":"v"}]}]}"#,
        ] {
            assert!(line.contains(part), "{part} not in {line}");
        }

        let mut out = Vec::new();
        encode_loose(&mut out, &batch.events().next().unwrap());
        let line = String::from_utf8(out).unwrap();
        assert!(
            line.ends_with(",\"message\":\"alone\",\"level\":\"WARN\"}\n"),
            "{line}"
        );
    }
}
