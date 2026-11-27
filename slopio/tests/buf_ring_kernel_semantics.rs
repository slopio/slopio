//! What the kernel does with a provided buffer on the completions the runtime
//! has to account for: an error, an EOF, the tail of an incremental buffer.
//!
//! Talks to io_uring directly, without the runtime, and reads the ring's
//! consumption head back from the kernel with `IORING_REGISTER_PBUF_STATUS`
//! (6.8). The head is the only thing that says whether a buffer really left
//! the ring; the CQE flags are what the kernel *claims*, and on some paths the
//! two disagree.
//!
//! A test whose kernel lacks the feature it needs says so on stderr and
//! passes; run with `--nocapture` to see which ones did.

use std::io::{self, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, RawFd};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::{Duration, Instant};

use io_uring::{IoUring, cqueue, opcode, squeue, types};
use slopio::buf_ring_memory::RingBuffer;

const IORING_REGISTER_PBUF_RING: libc::c_uint = 22;
const IORING_REGISTER_PBUF_STATUS: libc::c_uint = 26;
const IOU_PBUF_RING_INC: u16 = 2;
const IORING_CQE_F_BUF_MORE: u32 = 1 << 4;

const BGID: u16 = 0;
const BUFFER_SIZE: u32 = 4096;
const ENTRIES: u16 = 4;

/// `struct io_uring_buf_reg`. Before 7.1, `min_left` was part of `resv`,
/// which the kernel requires to be zero.
#[repr(C)]
struct BufReg {
    ring_addr: u64,
    ring_entries: u32,
    bgid: u16,
    flags: u16,
    min_left: u32,
    resv: [u32; 5],
}

/// `struct io_uring_buf_status`.
#[repr(C)]
struct BufStatus {
    buf_group: u32,
    head: u32,
    resv: [u32; 8],
}

/// `struct io_uring_buf`. The ring's tail lives in entry 0's `resv`.
#[repr(C)]
struct Entry {
    addr: u64,
    len: u32,
    bid: u16,
    resv: u16,
}

fn mmap(len: usize) -> *mut u8 {
    let p = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    assert_ne!(p, libc::MAP_FAILED, "mmap: {}", io::Error::last_os_error());
    p.cast()
}

/// A provided-buffer ring built by hand, so the registration flags and
/// `min_left` are ours to choose.
///
/// Neither mapping is ever unmapped: the kernel keeps writing into the buffers
/// for as long as a multishot is armed, and a test that panics halfway has no
/// orderly point at which that stops.
struct RawRing {
    entries: *mut Entry,
    buffers: *mut u8,
}

impl RawRing {
    fn register(ring: &IoUring, flags: u16, min_left: u32) -> io::Result<Self> {
        let entries = mmap(4096).cast::<Entry>();
        let buffers = mmap(ENTRIES as usize * BUFFER_SIZE as usize);
        let reg = BufReg {
            ring_addr: entries as u64,
            ring_entries: ENTRIES as u32,
            bgid: BGID,
            flags,
            min_left,
            resv: [0; 5],
        };
        let r = unsafe {
            libc::syscall(
                libc::SYS_io_uring_register,
                ring.as_raw_fd(),
                IORING_REGISTER_PBUF_RING,
                &reg as *const BufReg,
                1,
            )
        };
        if r != 0 {
            return Err(io::Error::last_os_error());
        }
        let raw = Self { entries, buffers };
        for bid in 0..ENTRIES {
            raw.publish(bid, bid);
        }
        Ok(raw)
    }

    /// Write buffer `bid` at ring position `tail` and publish it. Field by
    /// field: a whole-entry write would clobber the tail in entry 0.
    fn publish(&self, tail: u16, bid: u16) {
        unsafe {
            let e = self.entries.add((tail & (ENTRIES - 1)) as usize);
            (*e).addr = self.buffers.add(bid as usize * BUFFER_SIZE as usize) as u64;
            (*e).len = BUFFER_SIZE;
            (*e).bid = bid;
            let tail_ptr = std::ptr::addr_of_mut!((*self.entries).resv).cast::<AtomicU16>();
            (*tail_ptr).store(tail.wrapping_add(1), Ordering::Release);
        }
    }

    fn bytes(&self, bid: u16, offset: usize, len: usize) -> &[u8] {
        unsafe {
            std::slice::from_raw_parts(
                self.buffers
                    .add(bid as usize * BUFFER_SIZE as usize + offset),
                len,
            )
        }
    }
}

/// The ring as the runtime opens it.
fn new_ring() -> IoUring {
    IoUring::builder()
        .setup_coop_taskrun()
        .setup_single_issuer()
        .setup_defer_taskrun()
        .build(16)
        .expect("io_uring setup")
}

/// Where the kernel's consumption cursor stands. `None` before 6.8.
fn kernel_head(ring: &IoUring) -> Option<u16> {
    let mut status = BufStatus {
        buf_group: BGID as u32,
        head: 0,
        resv: [0; 8],
    };
    let r = unsafe {
        libc::syscall(
            libc::SYS_io_uring_register,
            ring.as_raw_fd(),
            IORING_REGISTER_PBUF_STATUS,
            &mut status as *mut BufStatus,
            1,
        )
    };
    (r == 0).then_some(status.head as u16)
}

fn head(ring: &IoUring) -> u16 {
    kernel_head(ring).expect("PBUF_STATUS worked a moment ago")
}

#[derive(Debug, Clone, Copy)]
struct Cqe {
    user_data: u64,
    result: i32,
    flags: u32,
}

impl Cqe {
    fn bid(self) -> Option<u16> {
        cqueue::buffer_select(self.flags)
    }
    fn buf_more(self) -> bool {
        self.flags & IORING_CQE_F_BUF_MORE != 0
    }
}

/// Run the ring until at least `n` completions have come back.
fn wait(ring: &mut IoUring, n: usize) -> Vec<Cqe> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut out = Vec::new();
    while out.len() < n {
        let ts = types::Timespec::new().nsec(50_000_000);
        let args = types::SubmitArgs::new().timespec(&ts);
        match ring.submitter().submit_with_args(1, &args) {
            Ok(_) => {}
            Err(e) if matches!(e.raw_os_error(), Some(libc::ETIME | libc::EINTR)) => {}
            Err(e) => panic!("io_uring_enter: {e}"),
        }
        out.extend(ring.completion().map(|c| Cqe {
            user_data: c.user_data(),
            result: c.result(),
            flags: c.flags(),
        }));
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {n} completion(s), got {out:?}"
        );
    }
    out
}

/// Gather completions until they carry `total` bytes between them.
fn wait_bytes(ring: &mut IoUring, total: usize) -> Vec<Cqe> {
    let mut out = Vec::new();
    while out
        .iter()
        .map(|c: &Cqe| c.result.max(0) as usize)
        .sum::<usize>()
        < total
    {
        out.extend(wait(ring, 1));
    }
    out
}

fn arm_recv_multi(ring: &mut IoUring, fd: RawFd, user_data: u64) {
    let sqe = opcode::RecvMulti::new(types::Fd(fd), BGID)
        .build()
        .user_data(user_data);
    unsafe { ring.submission().push(&sqe).expect("SQ full") };
    ring.submit().expect("submit");
}

/// A connected loopback pair, `(client, server)`.
fn tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    client.set_nodelay(true).unwrap();
    (client, server)
}

/// Close with a RST instead of a FIN.
fn reset(stream: TcpStream) {
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    let r = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            (&linger as *const libc::linger).cast(),
            size_of::<libc::linger>() as libc::socklen_t,
        )
    };
    assert_eq!(r, 0, "SO_LINGER: {}", io::Error::last_os_error());
    drop(stream);
}

/// A recv failed by a reset carries no buffer, and consumes none.
///
/// The runtime recycles whatever buffer a CQE with `result <= 0` names, and
/// counts it consumed in `process_cqe`. That is right only while the kernel
/// names no buffer it kept: reading `io_kbuf_commit`, a negative length
/// returns without moving the head, so a buffer reported on an error would
/// still be in the ring, and recycling it would publish it twice. This pins
/// down that the reset path never gets that far.
#[test]
fn error_completion_carries_no_buffer() {
    let mut ring = new_ring();
    let raw = RawRing::register(&ring, 0, 0).expect("register buf ring");
    if kernel_head(&ring).is_none() {
        eprintln!("skipped: no IORING_REGISTER_PBUF_STATUS (kernel < 6.8)");
        return;
    }

    let (mut client, server) = tcp_pair();
    arm_recv_multi(&mut ring, server.as_raw_fd(), 1);
    assert_eq!(head(&ring), 0);

    // A successful receive consumes its buffer: the head moves past it.
    client.write_all(b"hello").unwrap();
    let ok = wait(&mut ring, 1)[0];
    assert_eq!(ok.result, 5, "{ok:?}");
    assert_eq!(ok.bid(), Some(0), "{ok:?}");
    assert_eq!(raw.bytes(0, 0, 5), b"hello");
    assert_eq!(head(&ring), 1, "a successful receive consumes its buffer");

    reset(client);
    let err = wait(&mut ring, 1)[0];
    eprintln!(
        "error CQE: result {} flags {:#x} bid {:?}, head after: {}",
        err.result,
        err.flags,
        err.bid(),
        head(&ring)
    );
    assert_eq!(err.result, -libc::ECONNRESET, "{err:?}");
    assert!(!cqueue::more(err.flags), "an error ends the multishot");
    assert_eq!(
        err.bid(),
        None,
        "an error CQE names a buffer: check whether the head moved before the \
         runtime recycles it"
    );
    assert_eq!(head(&ring), 1, "an error consumed a buffer");

    // The untouched buffer serves the next receive, on another connection.
    let (mut client2, server2) = tcp_pair();
    arm_recv_multi(&mut ring, server2.as_raw_fd(), 2);
    client2.write_all(b"again").unwrap();
    let next = wait(&mut ring, 1)[0];
    assert_eq!(next.result, 5, "{next:?}");
    assert_eq!(next.bid(), Some(1), "{next:?}");
    assert_eq!(raw.bytes(1, 0, 5), b"again");
    assert_eq!(head(&ring), 2);
}

/// In incremental mode the kernel fills a buffer to its last byte before it
/// moves on, and an EOF leaves the buffer where it is.
#[test]
fn incremental_buffer_is_filled_to_the_last_byte() {
    let mut ring = new_ring();
    let raw = match RawRing::register(&ring, IOU_PBUF_RING_INC, 0) {
        Ok(raw) => raw,
        Err(e) if e.raw_os_error() == Some(libc::EINVAL) => {
            eprintln!("skipped: no IOU_PBUF_RING_INC (kernel < 6.12)");
            return;
        }
        Err(e) => panic!("register incremental buf ring: {e}"),
    };
    if kernel_head(&ring).is_none() {
        eprintln!("skipped: no IORING_REGISTER_PBUF_STATUS (kernel < 6.8)");
        return;
    }

    let (mut client, server) = tcp_pair();
    arm_recv_multi(&mut ring, server.as_raw_fd(), 1);

    // One byte short of the buffer: it stays at the head.
    client.write_all(&[1; BUFFER_SIZE as usize - 1]).unwrap();
    let first = wait_bytes(&mut ring, BUFFER_SIZE as usize - 1);
    eprintln!("first write: {first:?}");
    assert!(
        first.iter().all(|c| c.bid() == Some(0) && c.buf_more()),
        "{first:?}"
    );
    assert_eq!(head(&ring), 0, "a partly filled buffer stays at the head");

    // Ten more: one byte finishes buffer 0, nine start buffer 1.
    client.write_all(&[2; 10]).unwrap();
    let second = wait_bytes(&mut ring, 10);
    eprintln!("second write: {second:?}");
    assert_eq!(second.len(), 2, "{second:?}");
    assert_eq!(
        (second[0].result, second[0].bid()),
        (1, Some(0)),
        "{second:?}"
    );
    assert!(!second[0].buf_more(), "the last byte retires the buffer");
    assert_eq!(
        (second[1].result, second[1].bid()),
        (9, Some(1)),
        "{second:?}"
    );
    assert!(second[1].buf_more(), "{second:?}");
    assert_eq!(raw.bytes(0, BUFFER_SIZE as usize - 1, 1), &[2]);
    assert_eq!(raw.bytes(1, 0, 9), &[2; 9]);
    assert_eq!(head(&ring), 1);

    // EOF delivers nothing, so it cannot consume anything — whatever the flags
    // say. Before 3ecd3e03144b (in 7.0, not 6.18) the CQE also lacks
    // BUF_MORE, which is why the runtime should not go by it.
    client.shutdown(Shutdown::Write).unwrap();
    let eof = wait(&mut ring, 1)[0];
    eprintln!(
        "EOF CQE: flags {:#x} bid {:?} buf_more {}",
        eof.flags,
        eof.bid(),
        eof.buf_more()
    );
    assert_eq!(eof.result, 0, "{eof:?}");
    assert_eq!(head(&ring), 1, "an EOF consumed a buffer");
}

/// With `min_left` (7.1), the kernel retires a buffer once less than that is
/// left in it, instead of filling it to the last byte.
#[test]
fn incremental_buffer_retires_below_min_left() {
    const MIN_LEFT: u32 = 1024;
    // Tell "no incremental rings" from "no min_left": both are EINVAL.
    if let Err(e) = RawRing::register(&new_ring(), IOU_PBUF_RING_INC, 0) {
        eprintln!("skipped: no IOU_PBUF_RING_INC ({e})");
        return;
    }
    let mut ring2 = new_ring();
    let raw = match RawRing::register(&ring2, IOU_PBUF_RING_INC, MIN_LEFT) {
        Ok(raw) => raw,
        Err(e) if e.raw_os_error() == Some(libc::EINVAL) => {
            eprintln!("skipped: incremental rings work, but min_left is refused (kernel < 7.1)");
            return;
        }
        Err(e) => panic!("register with min_left: {e}"),
    };
    if kernel_head(&ring2).is_none() {
        eprintln!("skipped: no IORING_REGISTER_PBUF_STATUS (kernel < 6.8)");
        return;
    }
    eprintln!("min_left is supported");

    let (mut client, server) = tcp_pair();
    arm_recv_multi(&mut ring2, server.as_raw_fd(), 1);

    // 4096 - 3500 = 596 left, under MIN_LEFT: the buffer is done.
    client.write_all(&[3; 3500]).unwrap();
    let first = wait_bytes(&mut ring2, 3500);
    eprintln!("3500 bytes: {first:?}");
    let last = *first.last().unwrap();
    assert_eq!(last.bid(), Some(0), "{first:?}");
    assert!(
        !last.buf_more(),
        "596 bytes left, under min_left: {first:?}"
    );
    assert_eq!(head(&ring2), 1);

    client.write_all(&[4; 100]).unwrap();
    let next = wait(&mut ring2, 1)[0];
    assert_eq!((next.result, next.bid()), (100, Some(1)), "{next:?}");
    assert!(next.buf_more(), "{next:?}");
    assert_eq!(raw.bytes(1, 0, 100), &[4; 100]);
}

/// With the CQ full, the kernel parks completions on its overflow list, and
/// every later one goes there too, so they still reach userspace in the order
/// the buffers were committed: the order an incremental ring rebuilds its
/// offsets from. Checked with the runtime's own accounting, against a CQ of
/// two entries and six connections writing into one buffer.
#[test]
fn overflowed_completions_keep_the_commit_order() {
    const SOCKETS: usize = 6;
    // Declared first, dropped last: the kernel may still write into it until
    // the ring is gone.
    let rb;
    let mut ring = IoUring::builder()
        .setup_coop_taskrun()
        .setup_single_issuer()
        .setup_defer_taskrun()
        .setup_cqsize(2)
        .build(2)
        .expect("io_uring setup");
    rb = match RingBuffer::<BUFFER_SIZE, ENTRIES, { ENTRIES as u32 }, 1>::new(&ring, 0, BGID) {
        Ok(rb) => rb,
        Err(e) => {
            eprintln!("skipped: {e}");
            return;
        }
    };

    let mut pairs: Vec<(TcpStream, TcpStream)> = (0..SOCKETS).map(|_| tcp_pair()).collect();
    for (i, (_, server)) in pairs.iter().enumerate() {
        arm_recv_multi(&mut ring, server.as_raw_fd(), i as u64);
    }

    // Rounds of every client writing, each run through the kernel with
    // nothing reaped: past two, every completion overflows.
    for _ in 0..4 {
        for (i, (client, _)) in pairs.iter_mut().enumerate() {
            client.write_all(&[b'a' + i as u8; 100]).unwrap();
        }
        std::thread::sleep(Duration::from_millis(20));
        let ts = types::Timespec::new().nsec(20_000_000);
        let _ = ring
            .submitter()
            .submit_with_args(1, &types::SubmitArgs::new().timespec(&ts));
    }

    // Reap everything, flushing the overflow list as the CQ empties.
    let mut cqes = Vec::new();
    loop {
        let before = cqes.len();
        cqes.extend(ring.completion().map(|c| Cqe {
            user_data: c.user_data(),
            result: c.result(),
            flags: c.flags(),
        }));
        if cqes.len() == before {
            let ts = types::Timespec::new().nsec(50_000_000);
            match ring
                .submitter()
                .submit_with_args(1, &types::SubmitArgs::new().timespec(&ts))
            {
                Err(e) if e.raw_os_error() == Some(libc::ETIME) => break,
                _ => {}
            }
        }
    }
    eprintln!("{} completions through a CQ of 2", cqes.len());
    assert!(cqes.len() > 2, "nothing overflowed: {cqes:?}");

    // Each completion's bytes are where the accounting puts them, and are the
    // ones its connection sent.
    let mut delivered = 0;
    for c in &cqes {
        let Some(bid) = c.bid() else { continue };
        let offset = rb.consumed(bid, c.result, c.flags);
        if c.result <= 0 {
            continue;
        }
        let base = rb.ptr_for_bid(bid).unwrap();
        let data = unsafe {
            std::slice::from_raw_parts(base.as_ptr().add(offset as usize), c.result as usize)
        };
        let expected = b'a' + c.user_data as u8;
        assert!(
            data.iter().all(|&b| b == expected),
            "completion {c:?} placed at {offset} of buffer {bid} holds another \
             connection's bytes: the completions arrived out of commit order",
        );
        delivered += c.result as usize;
    }
    assert!(delivered > 0);
}

/// A recv the kernel hands to an io-wq worker — `IOSQE_ASYNC` here, a failed
/// poll arm under memory pressure in the runtime — commits its buffer when it
/// picks it, taking all the room left, before it knows how much it will read.
/// The buffer leaves the ring with most of it unwritten, and the completion
/// still carries only what was read.
#[test]
fn an_io_wq_recv_takes_the_rest_of_an_incremental_buffer() {
    let mut ring = new_ring();
    let raw = match RawRing::register(&ring, IOU_PBUF_RING_INC, 0) {
        Ok(raw) => raw,
        Err(e) => {
            eprintln!("skipped: no IOU_PBUF_RING_INC ({e})");
            return;
        }
    };
    if kernel_head(&ring).is_none() {
        eprintln!("skipped: no IORING_REGISTER_PBUF_STATUS (kernel < 6.8)");
        return;
    }

    let (mut client, server) = tcp_pair();
    client.write_all(b"hello").unwrap();
    std::thread::sleep(Duration::from_millis(20));
    let sqe = opcode::Recv::new(types::Fd(server.as_raw_fd()), std::ptr::null_mut(), 0)
        .buf_group(BGID)
        .build()
        .flags(squeue::Flags::BUFFER_SELECT | squeue::Flags::ASYNC)
        .user_data(1);
    unsafe { ring.submission().push(&sqe).expect("SQ full") };
    ring.submit().expect("submit");

    let c = wait(&mut ring, 1)[0];
    eprintln!(
        "io-wq recv: result {} bid {:?} buf_more {}, head after: {}",
        c.result,
        c.bid(),
        c.buf_more(),
        head(&ring)
    );
    assert_eq!((c.result, c.bid()), (5, Some(0)), "{c:?}");
    assert_eq!(raw.bytes(0, 0, 5), b"hello");
    assert_eq!(
        head(&ring),
        1,
        "the io-wq recv left its buffer at the head: it committed only what it read"
    );
    assert!(!c.buf_more(), "the buffer left the ring: {c:?}");
}
