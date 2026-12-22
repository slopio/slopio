//! TCP server that counts what it is asked, each worker printing its own
//! numbers every five seconds once it has any.
//!
//! cargo run --release -p slopio --features tracing --example metrics -- 8080
//! echo hello | nc -N 127.0.0.1 8080
//! echo fail  | nc -N 127.0.0.1 8080

use std::time::{Duration, Instant};

use slopio::io_driver::operations::sockets::recv::socket_recv;
use slopio::net::{MultiAccept, SocketWrapper, send_all};
use slopio::runtime::time::Sleep;
use slopio::streams::StreamExt;
use slopio::{metrics, spawn, thread_per_core};

slopio::label! {
    enum Word { Hello = "hello", Fail = "fail", Other = "other" }
}

slopio::label! {
    enum Outcome { Served = "served", Failed = "failed" }
}

slopio::metrics! {
    static SERVER: ServerMetrics {
        requests: Counter[word: Word, outcome: Outcome] = "requests",
        received: Counter = "received.bytes",
        duration: Histogram[word: Word] = "duration",
        open: Gauge = "connections",
    }
}

fn main() {
    let port: u16 = std::env::args()
        .nth(1)
        .and_then(|p| p.parse().ok())
        .expect("usage: metrics <port>");

    thread_per_core(move |ctx| {
        Box::pin(async move {
            spawn(async move {
                loop {
                    Sleep::during(Duration::from_secs(5)).await;
                    let text = metrics::current().to_string();
                    if !text.is_empty() {
                        eprintln!("worker {}\n{text}", ctx.thread_id);
                    }
                }
            });
            let mut accept = MultiAccept::new(port).unwrap();
            while let Some(socket) = accept.next().await {
                let Ok(socket) = socket else { continue };
                spawn(async move {
                    SERVER.open.add(1);
                    serve(&socket).await;
                    SERVER.open.add(-1);
                });
            }
        })
    });
}

async fn serve(socket: &SocketWrapper) {
    let (Ok(read), buffer) = socket_recv(socket, vec![0; 64]).await else {
        return;
    };
    SERVER.received.add(read as u64);
    let started = Instant::now();
    let (word, outcome) = match buffer[..read].trim_ascii() {
        b"hello" => (Word::Hello, Outcome::Served),
        b"fail" => (Word::Fail, Outcome::Failed),
        _ => (Word::Other, Outcome::Served),
    };
    SERVER.requests.add(1, word, outcome);
    let _ = send_all(socket, b"done\n").await;
    SERVER.duration.record(started.elapsed(), word);
}
