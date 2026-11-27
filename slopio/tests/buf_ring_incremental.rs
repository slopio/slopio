//! An incremental ring under the simulator: completions share the buffer at
//! the head, each written after the last, and the buffer goes back only once
//! the kernel has moved on from it and every holder has let go.
//!
//! Each run also ends with the ring's own check that nothing is owed on a
//! buffer nothing holds.

use slopio::bytes::Bytes;
use slopio::deterministic_testing::{FakeRing, ReadEvent, simulated_socket};
use slopio::io_driver::operations::sockets::SocketWrapper;
use slopio::io_driver::operations::sockets::multi_recv::MultiRecv;
use slopio::io_driver::{BorrowedBuffer, BufRingSpec};
use slopio::runtime::RuntimeInner;
use slopio::streams::StreamExt;

slopio::define_buf_ring!(
    Inc,
    bgid = 2,
    buffer_size = 16,
    ring_size = 4,
    incremental(min_left = 1)
);
slopio::define_buf_ring!(
    Wide,
    bgid = 3,
    buffer_size = 32,
    ring_size = 4,
    incremental(min_left = 8)
);

/// Buffers out of the ring and not given back yet.
fn out<S: BufRingSpec>() -> usize {
    S::usage().in_flight
}

/// Run `body` against sockets that each receive their chunks, one per read.
fn with_sockets<S: BufRingSpec, const N: usize>(
    reads: [&'static [&'static [u8]]; N],
    body: impl AsyncFnOnce([MultiRecv<S>; N]),
) {
    let (fake, handle) = FakeRing::builder().virtual_time().build();
    let sockets: [SocketWrapper; N] = std::array::from_fn(|_| simulated_socket());
    for (socket, chunks) in sockets.iter().zip(reads) {
        handle.on_multishot_read(socket.fd(), chunks.iter().map(|c| ReadEvent::data(*c)));
    }
    RuntimeInner::simulated(fake).block_on::<S, _>(
        async move { body(sockets.map(MultiRecv::<S>::new)).await },
        None,
        |run| run(),
    );
}

async fn next<S: BufRingSpec>(recv: &mut MultiRecv<S>) -> BorrowedBuffer<S> {
    recv.next().await.expect("a chunk").expect("no error")
}

/// Where a chunk sits in its buffer.
fn offset<S: BufRingSpec>(buf: &BorrowedBuffer<S>, first: &BorrowedBuffer<S>) -> usize {
    buf.as_ref().as_ptr() as usize - first.as_ref().as_ptr() as usize
}

#[test]
fn completions_fill_one_buffer_one_after_the_other() {
    with_sockets::<Inc, 1>([&[b"hello", b"world"]], async |[mut recv]| {
        let a = next(&mut recv).await;
        let b = next(&mut recv).await;
        assert_eq!(a.as_ref(), b"hello");
        assert_eq!(b.as_ref(), b"world");
        assert_eq!(a.bid(), b.bid(), "both in the buffer at the head");
        assert_eq!(offset(&b, &a), 5, "the second right after the first");
        assert_eq!(out::<Inc>(), 0, "the kernel still has room in it");
    });
}

#[test]
fn a_full_buffer_goes_back_once_its_last_holder_lets_go() {
    with_sockets::<Inc, 1>(
        [&[b"0123456789", b"abcdef", b"next"]],
        async |[mut recv]| {
            let a = next(&mut recv).await;
            let b = next(&mut recv).await;
            assert_eq!(a.bid(), b.bid());
            assert_eq!(out::<Inc>(), 1, "sixteen bytes: the buffer left the ring");

            let c = next(&mut recv).await;
            assert_ne!(c.bid(), a.bid(), "the kernel moved on to the next buffer");
            assert_eq!(c.as_ref(), b"next");

            drop(b);
            assert_eq!(out::<Inc>(), 1, "the first chunk still holds it");
            drop(a);
            assert_eq!(out::<Inc>(), 0);
        },
    );
}

#[test]
fn two_connections_share_the_buffer_at_the_head() {
    with_sockets::<Inc, 2>([&[b"from-a"], &[b"from-b!"]], async |[mut ra, mut rb]| {
        let a = next(&mut ra).await;
        let b = next(&mut rb).await;
        assert_eq!(a.as_ref(), b"from-a");
        assert_eq!(b.as_ref(), b"from-b!");
        assert_eq!(a.bid(), b.bid(), "one buffer for both connections");
        assert_eq!(offset(&b, &a), 6);
    });
}

#[test]
fn views_on_several_completions_hold_the_buffer_together() {
    with_sockets::<Inc, 1>([&[b"GET /", b" HTTP/1.1\r\n"]], async |[mut recv]| {
        let line = Bytes::from(next(&mut recv).await);
        let rest = Bytes::from(next(&mut recv).await);
        assert_eq!(out::<Inc>(), 1, "full: out of the ring, views still on it");

        let path = line.slice(4..);
        let version = rest.slice(1..9);
        drop(line);
        drop(rest);
        assert_eq!(path, "/");
        assert_eq!(version, "HTTP/1.1");

        let path = path
            .try_into_mut()
            .expect_err("another view is on the buffer");
        drop(version);
        let path = path
            .try_into_mut()
            .expect("the last view, the kernel done with it");
        assert_eq!(path, b"/"[..]);
        drop(path);
        assert_eq!(out::<Inc>(), 0);
    });
}

#[test]
fn a_view_cannot_be_mutated_while_the_kernel_still_writes_its_buffer() {
    with_sockets::<Inc, 1>([&[b"abc"]], async |[mut recv]| {
        let view = Bytes::from(next(&mut recv).await);
        let view = view
            .try_into_mut()
            .expect_err("the kernel still owes the rest of the buffer");
        assert_eq!(view, "abc");
    });
}

#[test]
fn min_left_retires_a_buffer_before_it_is_full() {
    with_sockets::<Wide, 1>(
        [&[b"0123456789abcdefghij", b"klmnop", b"next"]],
        async |[mut recv]| {
            let a = next(&mut recv).await;
            assert_eq!(out::<Wide>(), 0, "twelve bytes left, at least min_left");
            let b = next(&mut recv).await;
            assert_eq!(a.bid(), b.bid());
            assert_eq!(out::<Wide>(), 1, "six bytes left, under min_left: done");

            let c = next(&mut recv).await;
            assert_ne!(c.bid(), a.bid());
            drop((a, b));
            assert_eq!(out::<Wide>(), 0, "the six bytes nobody wrote are not owed");
        },
    );
}

#[test]
fn a_dropped_stream_gives_back_what_it_had_not_yielded() {
    with_sockets::<Inc, 1>([&[b"0123456789", b"abcdef", b"x"]], async |[mut recv]| {
        let a = next(&mut recv).await;
        // Let the other two completions land in the queue, then drop it.
        slopio::runtime::yield_now().await;
        drop(recv);
        drop(a);
        assert_eq!(out::<Inc>(), 0);
    });
}
