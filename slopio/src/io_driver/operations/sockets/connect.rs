use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};

use super::SocketWrapper;
use super::control;

/// Connect to `addr`. Defaults: non-blocking fd, `TCP_NODELAY` on. Both are
/// adjustable through the builder methods before the first `.await`; a
/// blocking fd only through the unsafe [`ConnectTcp::blocking`].
pub fn connect_tcp(addr: SocketAddr) -> ConnectTcp {
    ConnectTcp {
        addr,
        nodelay: true,
        blocking: false,
        running: None,
    }
}

/// Every step goes through the ring: `SOCKET`, the options as `URING_CMD`
/// setsockopts, then `CONNECT`, each submitted once the one before completed.
#[must_use = "futures do nothing unless polled"]
pub struct ConnectTcp {
    addr: SocketAddr,
    nodelay: bool,
    blocking: bool,
    running: Option<Pin<Box<dyn Future<Output = io::Result<SocketWrapper>>>>>,
}

impl ConnectTcp {
    /// `TCP_NODELAY` on the connected socket. Default: on (no Nagle).
    pub fn nodelay(mut self, on: bool) -> Self {
        self.nodelay = on;
        self
    }

    /// Leave `SOCK_NONBLOCK` off the connected socket.
    ///
    /// # Safety
    ///
    /// The kernel may run an operation on a blocking socket in its worker
    /// threads (io-wq), and a receive there takes the whole head buffer of an
    /// incremental ring and can complete out of order: the ring's accounting
    /// would then hand out a buffer the kernel still writes into. The caller
    /// must never receive from this socket through an incremental ring.
    pub unsafe fn blocking(mut self) -> Self {
        self.blocking = true;
        self
    }

    async fn run(addr: SocketAddr, nodelay: bool, blocking: bool) -> io::Result<SocketWrapper> {
        let socket = control::tcp_socket(&addr, blocking).await?;
        if nodelay {
            socket.set_nodelay(true).await?;
        }
        control::connect(&socket, &addr).await?;
        Ok(socket)
    }
}

impl Future for ConnectTcp {
    type Output = io::Result<SocketWrapper>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (addr, nodelay, blocking) = (self.addr, self.nodelay, self.blocking);
        self.running
            .get_or_insert_with(|| Box::pin(Self::run(addr, nodelay, blocking)))
            .as_mut()
            .poll(cx)
    }
}
