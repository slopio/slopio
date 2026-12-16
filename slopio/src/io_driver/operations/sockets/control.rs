//! Socket control through the ring: options, names, shutdown, bind, listen,
//! and creating the socket itself.
//!
//! Nothing here makes a syscall on a descriptor. Every request is an SQE, so
//! it works unchanged on a registered (fixed-file) slot, which has no fd a
//! syscall could name.
//!
//! Kernel floor: `SOCKET`/`SHUTDOWN` (5.19/5.11), the `URING_CMD` socket
//! options (6.7), `BIND`/`LISTEN` (6.11) and `SOCKET_URING_OP_GETSOCKNAME`
//! (6.19). [`check_kernel`] verifies them when a ring is built.

use std::future::Future;
use std::io;
use std::mem;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};

use io_uring::{opcode, squeue, types::Fd};
use libc::{c_int, sockaddr_storage, socklen_t};

use super::{OpSocket, SocketWrapper};
use crate::io_driver::IO_DRIVER;
use crate::io_driver::operations::OneshotToken;
use crate::io_driver::sys::{decode_sockaddr, encode_sockaddr};

/// `SOCKET_URING_OP_GETSOCKNAME`, not yet in the `io-uring` crate's bindings.
const SOCKET_URING_OP_GETSOCKNAME: u32 = 5;

/// Memory an SQE points into. Boxed so it stays put while the future moves,
/// and handed to the driver if the future drops before the CQE.
pub(crate) enum Arg {
    None,
    Int(c_int),
    Linger(libc::linger),
    Addr {
        sa: sockaddr_storage,
        len: socklen_t,
    },
}

impl Arg {
    fn addr(addr: &SocketAddr) -> Self {
        let (sa, len) = encode_sockaddr(addr);
        Arg::Addr { sa, len }
    }

    fn empty_addr() -> Self {
        Arg::Addr {
            sa: unsafe { mem::zeroed() },
            len: mem::size_of::<sockaddr_storage>() as socklen_t,
        }
    }

    /// The value a `setsockopt` passes: pointer and length.
    fn option(&self) -> (*const libc::c_void, u32) {
        match self {
            Arg::Int(v) => ((v as *const c_int).cast(), mem::size_of::<c_int>() as u32),
            Arg::Linger(l) => (
                (l as *const libc::linger).cast(),
                mem::size_of::<libc::linger>() as u32,
            ),
            Arg::None | Arg::Addr { .. } => unreachable!("not a socket option value"),
        }
    }
}

/// One control request on a socket: the SQE, the memory it names, and a ref
/// to the socket that keeps the fd open until the CQE.
#[must_use = "futures do nothing unless polled"]
pub struct SocketCtl<T> {
    socket: Option<OpSocket>,
    arg: Option<Box<Arg>>,
    /// Built at construction, pointing into `arg`; submitted at first poll.
    entry: Option<squeue::Entry>,
    token: Option<OneshotToken>,
    finish: fn(i32, &Arg) -> io::Result<T>,
}

impl<T> SocketCtl<T> {
    fn new(
        socket: &SocketWrapper,
        arg: Arg,
        build: impl FnOnce(Fd, &Arg) -> squeue::Entry,
        finish: fn(i32, &Arg) -> io::Result<T>,
    ) -> Self {
        let op_socket = socket.share();
        let arg = Box::new(arg);
        let entry = build(Fd(op_socket.fd()), &arg);
        Self {
            socket: Some(op_socket),
            arg: Some(arg),
            entry: Some(entry),
            token: None,
            finish,
        }
    }
}

fn unit(result: i32, _: &Arg) -> io::Result<()> {
    check(result).map(drop)
}

fn check(result: i32) -> io::Result<i32> {
    if result < 0 {
        Err(io::Error::from_raw_os_error(-result))
    } else {
        Ok(result)
    }
}

fn name(result: i32, arg: &Arg) -> io::Result<SocketAddr> {
    check(result)?;
    let Arg::Addr { sa, .. } = arg else {
        unreachable!("getsockname writes an address")
    };
    decode_sockaddr(sa)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "unsupported address family"))
}

impl<T> Future for SocketCtl<T> {
    type Output = io::Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(entry) = self.entry.take() {
            self.token = Some(IO_DRIVER.with(|d| d.push_op(entry)));
        }
        match IO_DRIVER.with(|d| d.poll_op(&mut self.token, cx.waker())) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(meta) => {
                self.socket = None;
                let arg = self.arg.take().expect("polled after completion");
                Poll::Ready((self.finish)(meta.result, &arg))
            }
        }
    }
}

impl<T> Drop for SocketCtl<T> {
    fn drop(&mut self) {
        if let Some(token) = self.token.take() {
            let keep = self.arg.take().map(|a| a as Box<dyn std::any::Any>);
            let parked = self.socket.as_mut().map(OpSocket::park);
            IO_DRIVER.with(|d| d.cancel_single_op_keep(token, None, keep, parked));
        }
    }
}

/// `setsockopt(level, name, value)`.
pub(crate) fn set_option(
    socket: &SocketWrapper,
    level: c_int,
    name: c_int,
    value: Arg,
) -> SocketCtl<()> {
    SocketCtl::new(
        socket,
        value,
        |fd, arg| {
            let (ptr, len) = arg.option();
            opcode::SetSockOpt::new(fd, level as u32, name as u32, ptr, len).build()
        },
        unit,
    )
}

/// A getsockopt of an `int` at `SOL_SOCKET`, the only level the ring serves.
fn get_int_entry(fd: Fd, name: c_int, arg: &Arg) -> squeue::Entry {
    let Arg::Int(v) = arg else {
        unreachable!("an int option reads into an int")
    };
    opcode::GetSockOpt::new(
        fd,
        libc::SOL_SOCKET as u32,
        name as u32,
        (v as *const c_int).cast_mut().cast(),
        mem::size_of::<c_int>() as u32,
    )
    .build()
}

/// `getsockname`, or `getpeername` with `peer`.
pub(crate) fn socket_name(socket: &SocketWrapper, peer: bool) -> SocketCtl<SocketAddr> {
    SocketCtl::new(
        socket,
        Arg::empty_addr(),
        |fd, arg| name_entry(fd, arg, peer),
        name,
    )
}

fn name_entry(fd: Fd, arg: &Arg, peer: bool) -> squeue::Entry {
    let Arg::Addr { sa, len } = arg else {
        unreachable!("getsockname writes an address")
    };
    let addr = (sa as *const sockaddr_storage).cast_mut() as u64;
    let len = (len as *const socklen_t).cast_mut() as u64;
    // `addr3`, the first word of the command area, takes the length's address.
    let mut cmd = [0u8; 16];
    cmd[..8].copy_from_slice(&len.to_ne_bytes());
    let mut entry = opcode::UringCmd16::new(fd, SOCKET_URING_OP_GETSOCKNAME)
        .addr(Some(addr))
        .cmd(cmd)
        .build();
    // `optlen` picks the peer's name; the builder has no setter for it.
    // SAFETY: `Entry` is `repr(C)` over the kernel's 64-byte `io_uring_sqe`,
    // whose bytes 44..48 are the `u32` union holding `optlen`.
    unsafe {
        (&mut entry as *mut squeue::Entry)
            .cast::<u8>()
            .add(OPTLEN_OFFSET)
            .cast::<u32>()
            .write_unaligned(u32::from(peer));
    }
    entry
}

const OPTLEN_OFFSET: usize = 44;
const _: () = assert!(mem::size_of::<squeue::Entry>() == 64);

/// `shutdown(how)`.
pub(crate) fn shutdown(socket: &SocketWrapper, how: c_int) -> SocketCtl<()> {
    SocketCtl::new(
        socket,
        Arg::None,
        |fd, _| opcode::Shutdown::new(fd, how).build(),
        unit,
    )
}

/// `shutdown(how)` nobody awaits, for a handle being consumed. The op holds a
/// ref to the socket, so the close waits for it.
pub(crate) fn shutdown_detached(socket: SocketWrapper, how: c_int) {
    let entry = opcode::Shutdown::new(Fd(socket.fd()), how).build();
    // Outside a runtime there is no ring; the close that follows still ends the
    // connection.
    IO_DRIVER.try_with(|d| {
        if let Some(d) = d {
            d.push_detached_op(entry, None, socket.into_parked());
        }
    });
}

/// `listen(backlog)`.
pub(crate) fn listen(socket: &SocketWrapper, backlog: c_int) -> SocketCtl<()> {
    SocketCtl::new(
        socket,
        Arg::None,
        |fd, _| opcode::Listen::new(fd, backlog).build(),
        unit,
    )
}

/// `bind(addr)`.
pub(crate) fn bind(socket: &SocketWrapper, addr: &SocketAddr) -> SocketCtl<()> {
    SocketCtl::new(
        socket,
        Arg::addr(addr),
        |fd, arg| {
            let Arg::Addr { sa, len } = arg else {
                unreachable!()
            };
            opcode::Bind::new(fd, (sa as *const sockaddr_storage).cast(), *len).build()
        },
        unit,
    )
}

/// `connect(addr)`.
pub(crate) fn connect(socket: &SocketWrapper, addr: &SocketAddr) -> SocketCtl<()> {
    SocketCtl::new(
        socket,
        Arg::addr(addr),
        |fd, arg| {
            let Arg::Addr { sa, len } = arg else {
                unreachable!()
            };
            opcode::Connect::new(fd, (sa as *const sockaddr_storage).cast(), *len).build()
        },
        unit,
    )
}

/// Read `SO_INCOMING_CPU` without waiting for it: `done` gets the value (-1 if
/// the read failed) when the CQE lands. For metrics on the accept path, which
/// must not hold the accepted socket back.
pub(crate) fn incoming_cpu_detached(socket: &SocketWrapper, done: fn(c_int)) {
    struct Probe {
        arg: Arg,
        done: fn(c_int),
    }
    // Runs when the driver releases the op's memory: at its CQE.
    impl Drop for Probe {
        fn drop(&mut self) {
            let Arg::Int(v) = self.arg else {
                unreachable!()
            };
            (self.done)(v);
        }
    }
    let probe = Box::new(Probe {
        arg: Arg::Int(-1),
        done,
    });
    let entry = get_int_entry(Fd(socket.fd()), libc::SO_INCOMING_CPU, &probe.arg);
    IO_DRIVER.with(|d| d.push_detached_op(entry, Some(probe), socket.park()));
}

/// A socket of `domain`/`ty` (with its `SOCK_*` flags), made by the ring.
#[must_use = "futures do nothing unless polled"]
pub struct NewSocket {
    entry: Option<squeue::Entry>,
    token: Option<OneshotToken>,
}

pub(crate) fn new_socket(domain: c_int, ty: c_int, protocol: c_int) -> NewSocket {
    NewSocket {
        entry: Some(opcode::Socket::new(domain, ty, protocol).build()),
        token: None,
    }
}

/// A TCP socket for `addr`'s family: non-blocking unless `blocking`, close-on-exec.
pub(crate) fn tcp_socket(addr: &SocketAddr, blocking: bool) -> NewSocket {
    let mut ty = libc::SOCK_STREAM | libc::SOCK_CLOEXEC;
    if !blocking {
        ty |= libc::SOCK_NONBLOCK;
    }
    new_socket(family(addr), ty, libc::IPPROTO_TCP)
}

pub(crate) fn family(addr: &SocketAddr) -> c_int {
    match addr {
        SocketAddr::V4(_) => libc::AF_INET,
        SocketAddr::V6(_) => libc::AF_INET6,
    }
}

impl Future for NewSocket {
    type Output = io::Result<SocketWrapper>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(entry) = self.entry.take() {
            self.token = Some(IO_DRIVER.with(|d| d.push_op(entry)));
        }
        match IO_DRIVER.with(|d| d.poll_op(&mut self.token, cx.waker())) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(meta) => Poll::Ready(check(meta.result).map(SocketWrapper::from_fd)),
        }
    }
}

impl Drop for NewSocket {
    fn drop(&mut self) {
        // A socket that lands after the drop is closed, not leaked.
        if let Some(token) = self.token.take() {
            IO_DRIVER
                .with(|d| d.cancel_file_producing_op(token, crate::io_driver::NewFile::Fd, None));
        }
    }
}

/// Every opcode and socket command the runtime submits, checked once per ring
/// so a kernel without one fails at startup rather than on first use.
pub(crate) fn check_kernel(ring: &mut io_uring::IoUring) -> Result<(), String> {
    let mut probe = io_uring::Probe::new();
    ring.submitter()
        .register_probe(&mut probe)
        .map_err(|e| format!("IORING_REGISTER_PROBE failed: {e}"))?;
    let required = [
        ("SOCKET", opcode::Socket::CODE),
        ("BIND", opcode::Bind::CODE),
        ("LISTEN", opcode::Listen::CODE),
        ("SHUTDOWN", opcode::Shutdown::CODE),
        ("URING_CMD", opcode::UringCmd16::CODE),
    ];
    let missing: Vec<&str> = required
        .iter()
        .filter(|(_, code)| !probe.is_supported(*code))
        .map(|(name, _)| *name)
        .collect();
    if !missing.is_empty() {
        return Err(format!(
            "the kernel lacks IORING_OP_{}",
            missing.join(", IORING_OP_")
        ));
    }
    // Socket commands are not in the probe: ask one, on a throwaway socket.
    let run = |ring: &mut io_uring::IoUring, entry: squeue::Entry| -> io::Result<i32> {
        // SAFETY: everything the entry names outlives this synchronous wait.
        unsafe { ring.submission().push(&entry) }
            .map_err(|_| io::Error::other("submission queue full"))?;
        ring.submit_and_wait(1)?;
        let cqe = ring
            .completion()
            .next()
            .ok_or_else(|| io::Error::other("no completion"))?;
        Ok(cqe.result())
    };
    let fd = run(
        ring,
        opcode::Socket::new(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0).build(),
    )
    .map_err(|e| format!("probing socket commands: {e}"))?;
    if fd < 0 {
        return Err(format!(
            "IORING_OP_SOCKET failed: {}",
            io::Error::from_raw_os_error(-fd)
        ));
    }
    let arg = Arg::empty_addr();
    let name = run(ring, name_entry(Fd(fd), &arg, false));
    let close = run(ring, opcode::Close::new(Fd(fd)).build());
    match name.map_err(|e| format!("probing getsockname: {e}"))? {
        r if r >= 0 => {}
        r => {
            return Err(format!(
                "SOCKET_URING_OP_GETSOCKNAME failed ({}): it needs Linux 6.19 or later",
                io::Error::from_raw_os_error(-r)
            ));
        }
    }
    close.map_err(|e| format!("probing socket commands: {e}"))?;
    Ok(())
}
