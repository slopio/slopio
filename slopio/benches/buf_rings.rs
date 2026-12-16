//! What a receive costs through each kind of buffer ring, at the same memory
//! budget: whole 4K buffers, whole 64K buffers, and incremental 64K buffers.
//!
//! Clients and the server share the machine over loopback, so wall-clock
//! throughput says as much about the clients as about the server. The number
//! to read is the server thread's CPU time per byte received: with
//! `DEFER_TASKRUN` the kernel's side of every receive runs on that thread too.
//!
//! `cargo bench -p slopio --bench buf_rings`, optionally followed by the name
//! of one workload.

use std::cell::Cell;
use std::collections::VecDeque;
use std::io::Write;
use std::net::TcpStream;
use std::rc::Rc;
use std::time::{Duration, Instant};

use slopio::bytes::Bytes;
use slopio::io_driver::BufRingSpec;
use slopio::io_driver::operations::sockets::SocketWrapper;
use slopio::io_driver::operations::sockets::multi_accept::MultiAccept;
use slopio::io_driver::operations::sockets::multi_recv::{Continuation, MultiRecv};
use slopio::streams::StreamExt;
use slopio::{main_thread_with, spawn};

// Sixteen megabytes of buffers each.
slopio::define_buf_ring!(pub Fixed4K, bgid = 0, buffer_size = 4096, ring_size = 1024, pool_size = 4096);
slopio::define_buf_ring!(pub Fixed64K, bgid = 1, buffer_size = 65536, ring_size = 64, pool_size = 256);
slopio::define_buf_ring!(
    pub Inc64K,
    bgid = 2,
    buffer_size = 65536,
    ring_size = 64,
    pool_size = 256,
    incremental(min_left = 1)
);
slopio::define_buf_ring!(
    pub Inc64KFloor,
    bgid = 3,
    buffer_size = 65536,
    ring_size = 64,
    pool_size = 256,
    incremental(min_left = 2048)
);

const RUNS: usize = 3;

#[derive(Clone, Copy)]
struct Workload {
    name: &'static str,
    /// Connections that stream `bulk_bytes` each, in 64K writes.
    bulk_conns: usize,
    bulk_bytes: usize,
    /// Connections that send `small_msgs` messages of `small_size` bytes each.
    small_conns: usize,
    small_msgs: usize,
    small_size: usize,
    /// Chunks the reader keeps alive per connection, as a parser keeping
    /// headers would; zero drops every chunk once read.
    hold: usize,
}

impl Workload {
    fn conns(&self) -> usize {
        self.bulk_conns + self.small_conns
    }
    fn bytes(&self) -> usize {
        self.bulk_conns * self.bulk_bytes + self.small_conns * self.small_msgs * self.small_size
    }
}

const WORKLOADS: &[Workload] = &[
    Workload {
        name: "bulk",
        bulk_conns: 2,
        bulk_bytes: 256 << 20,
        small_conns: 0,
        small_msgs: 0,
        small_size: 0,
        hold: 0,
    },
    Workload {
        name: "small",
        bulk_conns: 0,
        bulk_bytes: 0,
        small_conns: 256,
        small_msgs: 2000,
        small_size: 128,
        hold: 0,
    },
    Workload {
        name: "mixed",
        bulk_conns: 1,
        bulk_bytes: 256 << 20,
        small_conns: 256,
        small_msgs: 1000,
        small_size: 128,
        hold: 0,
    },
    Workload {
        name: "small-held",
        bulk_conns: 0,
        bulk_bytes: 0,
        small_conns: 256,
        small_msgs: 2000,
        small_size: 128,
        hold: 8,
    },
];

#[derive(Default)]
struct Counters {
    bytes: Cell<u64>,
    chunks: Cell<u64>,
    enobufs: Cell<u64>,
    peak_out: Cell<usize>,
    touched: Cell<u64>,
}

#[derive(Clone, Copy)]
struct Stats {
    bytes: u64,
    chunks: u64,
    enobufs: u64,
    peak_out: usize,
    cpu: Duration,
    wall: Duration,
}

fn thread_cpu() -> Duration {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32)
}

async fn drain<S: BufRingSpec>(socket: SocketWrapper, hold: usize, counters: Rc<Counters>) {
    let mut recv = MultiRecv::<S>::new(socket);
    let mut kept = VecDeque::with_capacity(hold + 1);
    while let Some(chunk) = recv.next().await {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(e) if matches!(e.continuation(), Continuation::ContinueLater) => {
                counters.enobufs.set(counters.enobufs.get() + 1);
                kept.clear();
                continue;
            }
            Err(e) => panic!("receive failed: {e:?}"),
        };
        // Read one byte per cache line: the memory is touched, as a parser
        // would, without the reading costing more than the receiving.
        let data = chunk.as_ref();
        let mut sum = 0u64;
        for i in (0..data.len()).step_by(64) {
            sum = sum.wrapping_add(data[i] as u64);
        }
        counters
            .touched
            .set(counters.touched.get().wrapping_add(sum));
        counters.bytes.set(counters.bytes.get() + data.len() as u64);
        let chunks = counters.chunks.get() + 1;
        counters.chunks.set(chunks);
        if chunks % 64 == 0 {
            counters
                .peak_out
                .set(counters.peak_out.get().max(S::usage().in_flight));
        }
        if hold > 0 {
            kept.push_back(Bytes::from(chunk));
            if kept.len() > hold {
                kept.pop_front();
            }
        }
    }
}

fn serve<S: BufRingSpec>(port: u16, w: Workload, ready: std::sync::mpsc::Sender<()>) -> Stats {
    main_thread_with::<S, _>(async move {
        let counters = Rc::new(Counters::default());
        let mut accept = MultiAccept::new(port).await.unwrap();
        ready.send(()).unwrap();
        let (cpu, wall) = (thread_cpu(), Instant::now());
        let mut tasks = Vec::with_capacity(w.conns());
        for _ in 0..w.conns() {
            let socket = accept.next().await.unwrap().unwrap();
            tasks.push(spawn(drain::<S>(socket, w.hold, counters.clone())));
        }
        for task in tasks {
            task.await;
        }
        let stats = Stats {
            bytes: counters.bytes.get(),
            chunks: counters.chunks.get(),
            enobufs: counters.enobufs.get(),
            peak_out: counters.peak_out.get(),
            cpu: thread_cpu() - cpu,
            wall: wall.elapsed(),
        };
        std::hint::black_box(counters.touched.get());
        stats
    })
}

fn clients(port: u16, w: Workload) -> Vec<std::thread::JoinHandle<()>> {
    let mut threads = Vec::new();
    for _ in 0..w.bulk_conns {
        threads.push(std::thread::spawn(move || {
            let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
            let block = vec![0x5a; 64 << 10];
            let mut left = w.bulk_bytes;
            while left > 0 {
                let n = left.min(block.len());
                s.write_all(&block[..n]).unwrap();
                left -= n;
            }
        }));
    }
    if w.small_conns > 0 {
        threads.push(std::thread::spawn(move || {
            let mut streams: Vec<TcpStream> = (0..w.small_conns)
                .map(|_| {
                    let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
                    s.set_nodelay(true).unwrap();
                    s
                })
                .collect();
            let msg = vec![0xa5; w.small_size];
            for _ in 0..w.small_msgs {
                for s in &mut streams {
                    s.write_all(&msg).unwrap();
                }
            }
        }));
    }
    threads
}

fn run<S: BufRingSpec>(port: u16, w: Workload) -> Stats {
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || serve::<S>(port, w, ready_tx));
    ready_rx.recv().unwrap();
    for c in clients(port, w) {
        c.join().unwrap();
    }
    let stats = server.join().unwrap();
    assert_eq!(stats.bytes as usize, w.bytes(), "{}: bytes lost", w.name);
    stats
}

/// The run with the median CPU time out of `RUNS`.
fn measure<S: BufRingSpec>(port: &mut u16, w: Workload) -> Stats {
    let mut runs: Vec<Stats> = (0..RUNS)
        .map(|_| {
            *port += 1;
            run::<S>(*port, w)
        })
        .collect();
    runs.sort_by_key(|s| s.cpu);
    runs[RUNS / 2]
}

fn report(ring: &str, buffer: usize, s: Stats) {
    let mb = s.bytes as f64 / (1 << 20) as f64;
    println!(
        "  {ring:<14} {:>8.2} {:>9.0} {:>11.1} {:>8} {:>10.1}",
        s.cpu.as_nanos() as f64 / s.bytes as f64,
        mb / s.wall.as_secs_f64(),
        s.chunks as f64 / mb,
        s.enobufs,
        (s.peak_out * buffer) as f64 / (1 << 20) as f64,
    );
}

fn main() {
    let only = std::env::args().skip(1).find(|a| !a.starts_with('-'));
    let mut port = 9400;
    for w in WORKLOADS
        .iter()
        .filter(|w| only.as_deref().is_none_or(|o| o == w.name))
    {
        println!(
            "{} — {} connection(s), {} MB",
            w.name,
            w.conns(),
            w.bytes() >> 20
        );
        println!(
            "  {:<14} {:>8} {:>9} {:>11} {:>8} {:>10}",
            "ring", "cpu ns/B", "MB/s", "chunks/MB", "ENOBUFS", "peak MB out"
        );
        report("fixed 4K", 4096, measure::<Fixed4K>(&mut port, *w));
        report("fixed 64K", 65536, measure::<Fixed64K>(&mut port, *w));
        report("inc 64K", 65536, measure::<Inc64K>(&mut port, *w));
        report("inc 64K ml2K", 65536, measure::<Inc64KFloor>(&mut port, *w));
        println!();
    }
}
