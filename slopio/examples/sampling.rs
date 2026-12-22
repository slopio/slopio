//! TCP server that reads again, on `SIGHUP`, which of its traces to keep.
//!
//! echo "one_in=0 slower_than_ms=200" > /tmp/sampling
//! cargo run --release -p slopio --example sampling --features tracing -- 8080 /tmp/sampling
//!
//! Each connection sends one word, and only the traces worth it are printed:
//!
//! echo fast   | nc -N 127.0.0.1 8080    # nothing
//! echo slow   | nc -N 127.0.0.1 8080    # printed: over 200 ms
//! echo fail   | nc -N 127.0.0.1 8080    # printed: an error
//! echo report | nc -N 127.0.0.1 8080    # nothing: as slow, but known to be
//!
//! echo "one_in=1" > /tmp/sampling && pkill -HUP -x sampling    # now all are

use std::path::PathBuf;
use std::time::Duration;

use slopio::io_driver::operations::sockets::recv::socket_recv;
use slopio::net::{MultiAccept, SocketWrapper, send_all};
use slopio::runtime::signals::{Signal, request_shutdown, signals};
use slopio::runtime::time::Sleep;
use slopio::streams::StreamExt;
use slopio::tracing::{self, Instrument, Level, Sampling, Span};
use slopio::{RingOptions, Topology, spawn};

fn main() {
    let mut args = std::env::args().skip(1);
    let port: Option<u16> = args.next().and_then(|p| p.parse().ok());
    let (Some(port), Some(file)) = (port, args.next().map(PathBuf::from)) else {
        panic!("usage: sampling <port> <file>");
    };
    tracing::set_sampling(read(&file).expect("no sampling to start with"));

    let mut topology = Topology::new();
    topology.signals(&[Signal::Hup]);
    topology.per_core::<(), _, _>(RingOptions::default(), move |ctx| {
        let file = file.clone();
        async move {
            // The setting is the whole process's: one worker is enough.
            if ctx.thread_id == 0 {
                spawn(follow_signals(file));
            }
            let mut accept = MultiAccept::new(port).unwrap();
            while let Some(socket) = accept.next().await {
                let Ok(socket) = socket else { continue };
                spawn(serve(socket).instrument(Span::root("request", Level::Info)));
            }
        }
    });
    topology.run();
}

async fn follow_signals(file: PathBuf) {
    let mut signals = signals();
    while let Some(signal) = signals.next().await {
        if signal.is_shutdown() {
            // Ours to do, as we took the signals.
            return request_shutdown();
        }
        // A mistake in the file changes nothing.
        match read(&file) {
            Ok(sampling) => {
                tracing::set_sampling(sampling);
                eprintln!("now {sampling:?}");
            }
            Err(e) => eprintln!("still {:?}: {e}", tracing::sampling()),
        }
    }
}

/// `one_in=<n>`, and `slower_than_ms=<n>` to choose at the end too. Blocks the
/// worker, for a file this small.
fn read(file: &PathBuf) -> Result<Sampling, String> {
    let text = std::fs::read_to_string(file).map_err(|e| format!("{}: {e}", file.display()))?;
    let (mut one_in, mut slower_than) = (None, None);
    for setting in text.split_whitespace() {
        let wrong = || format!("cannot read {setting:?}");
        let (key, value) = setting.split_once('=').ok_or_else(wrong)?;
        let value: u32 = value.parse().map_err(|_| wrong())?;
        match key {
            "one_in" => one_in = Some(value),
            "slower_than_ms" => slower_than = Some(Duration::from_millis(value.into())),
            _ => return Err(wrong()),
        }
    }
    let one_in = one_in.ok_or("one_in is missing")?;
    Ok(match slower_than {
        Some(slower_than) => Sampling::AtEnd {
            one_in,
            slower_than,
        },
        None => Sampling::AtStart { one_in },
    })
}

async fn serve(socket: SocketWrapper) {
    let (Ok(read), buffer) = socket_recv(&socket, vec![0; 64]).await else {
        return;
    };
    let word = String::from_utf8_lossy(&buffer[..read]);
    let word = word.trim();
    tracing::attr_str("word", word);
    let work = Span::new("work", Level::Info);
    async {
        match word {
            "slow" => Sleep::during(Duration::from_millis(300)).await,
            "report" => {
                tracing::set_slower_than(Duration::from_secs(10));
                Sleep::during(Duration::from_millis(300)).await;
            }
            "fail" => tracing::set_error(format_args!("asked to fail")),
            _ => {}
        }
    }
    .instrument(work)
    .await;
    let _ = send_all(&socket, b"done\n").await;
}
