//! The end of a runtime on a real kernel, with tasks still running.

use std::cell::Cell;
use std::net::{TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::rc::Rc;
use std::time::{Duration, Instant};

use slopio::io_driver::operations::sockets::connect::connect_tcp;
use slopio::io_driver::operations::sockets::recv::socket_recv;
use slopio::runtime::time::Sleep;
use slopio::{RuntimeOptions, main_thread, main_thread_with_options, spawn};

/// A listener that accepts one connection and never reads from it.
fn silent_peer() -> (std::net::SocketAddr, std::thread::JoinHandle<TcpStream>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    (
        addr,
        std::thread::spawn(move || listener.accept().unwrap().0),
    )
}

#[test]
fn a_task_parked_on_a_read_closes_its_socket_when_the_runtime_ends() {
    let (addr, peer) = silent_peer();
    let start = Instant::now();
    main_thread(async move {
        let socket = connect_tcp(addr).await.unwrap();
        spawn(async move { socket_recv(&socket, vec![0u8; 16]).await.0 });
        Sleep::during(Duration::from_millis(50)).await;
    });
    assert!(start.elapsed() < Duration::from_secs(1));

    let mut peer = peer.join().unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    let n = std::io::Read::read(&mut peer, &mut [0u8; 1]).expect("the socket stayed open");
    assert_eq!(n, 0);
}

/// The kernel keeps the buffer until the peer reads, which it never does.
#[test]
fn a_zero_copy_send_to_a_silent_peer_does_not_hold_the_runtime() {
    let (addr, peer) = silent_peer();
    let start = Instant::now();
    main_thread(async move {
        let socket = connect_tcp(addr).await.unwrap();
        spawn(async move { socket.send_zc(vec![7u8; 256 * 1024]).await.0 });
        Sleep::during(Duration::from_millis(50)).await;
    });
    let elapsed = start.elapsed();
    assert!(elapsed < Duration::from_secs(3), "held for {elapsed:?}");
    println!("ended after {elapsed:?}");
    assert!(peer.join().unwrap().as_raw_fd() >= 0);
}

#[test]
fn the_option_gives_a_task_time_to_finish() {
    let options = RuntimeOptions {
        shutdown_grace: Duration::from_secs(5),
        ..Default::default()
    };
    let finished = Rc::new(Cell::new(false));
    let f = finished.clone();
    let start = Instant::now();
    main_thread_with_options::<(), _>(options, async move {
        spawn(async move {
            Sleep::during(Duration::from_millis(200)).await;
            f.set(true);
        });
    });
    assert!(finished.get());
    assert!(start.elapsed() < Duration::from_secs(2));
}
