//! Receiving through an incremental ring on a real kernel, with the runtime:
//! connections stream into the same buffers at once, every byte lands where
//! the accounting says it does, and every buffer comes back.

use std::collections::VecDeque;
use std::io::Write;
use std::net::TcpStream;

use slopio::buf_ring_memory::RingBuffer;
use slopio::bytes::Bytes;
use slopio::io_driver::BufRingSpec;
use slopio::io_driver::operations::sockets::SocketWrapper;
use slopio::io_driver::operations::sockets::multi_accept::MultiAccept;
use slopio::io_driver::operations::sockets::multi_recv::{Continuation, MultiRecv};
use slopio::streams::StreamExt;
use slopio::{main_thread_with, spawn};

use crate::common::Cv;

mod common;

slopio::define_buf_ring!(
    pub Whole,
    bgid = 0,
    buffer_size = 4096,
    ring_size = 16,
    pool_size = 64,
    incremental(min_left = 1)
);
slopio::define_buf_ring!(
    pub Floor,
    bgid = 1,
    buffer_size = 4096,
    ring_size = 16,
    pool_size = 64,
    incremental(min_left = 512)
);

const BYTES_PER_CLIENT: usize = 2 << 20;

/// What client `k` sends: a pattern no other client's matches at any offset.
fn payload(k: usize) -> Vec<u8> {
    (0..BYTES_PER_CLIENT)
        .map(|i| (i.wrapping_mul(7).wrapping_add(k * 101) % 251) as u8)
        .collect()
}

/// Write `data` in chunks of varying size, so reads land at every offset.
fn send_in_chunks(port: u16, data: Vec<u8>, seed: u64) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let mut state = seed;
    let mut at = 0;
    while at < data.len() {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let len = 1 + (state >> 33) as usize % 9000;
        let end = (at + len).min(data.len());
        stream.write_all(&data[at..end]).unwrap();
        at = end;
    }
}

/// Read one connection to EOF, copying every chunk out but keeping the last
/// few as views, so buffers stay pinned by chunks of both connections.
async fn drain<S: BufRingSpec>(socket: SocketWrapper) -> Vec<u8> {
    let mut recv = MultiRecv::<S>::new(socket);
    let mut got = Vec::with_capacity(BYTES_PER_CLIENT);
    let mut kept = VecDeque::new();
    while let Some(chunk) = recv.next().await {
        let chunk = match chunk {
            Ok(chunk) => Bytes::from(chunk),
            // The ring ran dry while views pinned it: let some go and go on.
            Err(e) if matches!(e.continuation(), Continuation::ContinueLater) => {
                kept.clear();
                continue;
            }
            Err(e) => panic!("receive failed: {e:?}"),
        };
        got.extend_from_slice(&chunk);
        kept.push_back(chunk);
        if kept.len() > 4 {
            kept.pop_front();
        }
    }
    got
}

/// Two clients stream into ring `S` at once; both arrive intact and every
/// buffer goes back.
fn two_streams<S: BufRingSpec>(port: u16) {
    let (listening, ready) = Cv::new();
    let server = std::thread::spawn(move || {
        main_thread_with::<S, _>(async move {
            let mut accept = MultiAccept::new(port).await.unwrap();
            listening.notify();
            let a = accept.next().await.unwrap().unwrap();
            let b = accept.next().await.unwrap().unwrap();
            let a = spawn(drain::<S>(a));
            let b = spawn(drain::<S>(b));
            let (a, b) = (a.await, b.await);
            let usage = S::usage();
            (a, b, usage.in_flight)
        })
    });
    ready.wait();
    let clients: Vec<_> = (0..2)
        .map(|k| std::thread::spawn(move || send_in_chunks(port, payload(k), k as u64 + 1)))
        .collect();
    for c in clients {
        c.join().unwrap();
    }
    let (a, b, in_flight) = server.join().unwrap();

    // Accept order is not send order: tell the streams apart by content.
    let (zero, one) = (payload(0), payload(1));
    let mut got = [a, b];
    if got[0].first() != zero.first() {
        got.swap(0, 1);
    }
    assert!(got[0] == zero, "stream 0 arrived corrupted");
    assert!(got[1] == one, "stream 1 arrived corrupted");
    assert_eq!(in_flight, 0, "a buffer never came back");
}

#[test]
fn two_connections_stream_through_shared_buffers() {
    two_streams::<Whole>(9211);
}

#[test]
fn a_min_left_ring_streams_or_the_kernel_says_why() {
    let probe = io_uring::IoUring::new(8).unwrap();
    if let Err(e) = RingBuffer::<4096, 4, 4, 512>::new(&probe, 0, 0) {
        assert_eq!(e.kind(), std::io::ErrorKind::Unsupported, "{e}");
        eprintln!("skipped: {e}");
        return;
    }
    two_streams::<Floor>(9212);
}
