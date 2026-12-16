//! A `ConnectTcp` dropped between its steps, on the real kernel: no socket
//! left open. Alone in its binary, so no other test opens sockets meanwhile.

use std::future::{Future, poll_fn};
use std::net::TcpListener;
use std::task::Poll;

use slopio::io_driver::operations::sockets::connect::connect_tcp;
use slopio::runtime::{main_thread, yield_now};

/// The process's open sockets.
fn sockets() -> usize {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|e| std::fs::read_link(e.ok()?.path()).ok())
        .filter(|target| target.to_string_lossy().starts_with("socket:"))
        .count()
}

/// Poll `fut` `polls` times, one loop turn apart, then drop it. True if it
/// finished first.
async fn drop_after_polls<F: Future>(fut: F, polls: usize) -> bool {
    let mut fut = std::pin::pin!(fut);
    for i in 0..polls {
        if i > 0 {
            yield_now().await;
        }
        if poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx)))
            .await
            .is_ready()
        {
            return true;
        }
    }
    false
}

#[test]
fn a_connect_dropped_at_any_step_closes_its_socket() {
    // Never accepts: the handshake completes in its backlog all the same.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    main_thread(async move {
        let before = sockets();
        let mut finished = false;
        let mut polls = 0;
        while !finished {
            polls += 1;
            finished = drop_after_polls(connect_tcp(addr), polls).await;
            // Turns for the cancels, the late completions and the queued close.
            for _ in 0..4 {
                yield_now().await;
            }
            assert_eq!(sockets(), before, "dropped after {polls} polls");
        }
        assert!(polls > 1, "a connect takes more than one turn");
    });
}
