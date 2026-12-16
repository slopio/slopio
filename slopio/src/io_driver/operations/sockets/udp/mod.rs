mod multi_recv;
mod recv;
mod send;
mod split;

pub use multi_recv::{UdpDatagram, UdpMultiRecv};
pub use recv::{UdpPacket, UdpRecvFrom};
pub use send::UdpSendTo;
pub use split::{UdpRecvHalf, UdpReuniteError, UdpSendHalf, UdpSocketOwner};

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

use crate::io_driver::ParkedFd;
use crate::io_driver::operations::sockets::{SocketWrapper, control};
use crate::io_driver::operations::{IoBuf, IoBufMut};

#[derive(Debug)]
pub struct UdpSocket {
    socket: SocketWrapper,
}

impl UdpSocket {
    pub async fn bind(port: u16) -> std::io::Result<Self> {
        Self::bind_addr(SocketAddr::from((Ipv4Addr::UNSPECIFIED, port))).await
    }

    pub async fn bind_v6(port: u16) -> std::io::Result<Self> {
        Self::bind_addr(SocketAddr::from((Ipv6Addr::UNSPECIFIED, port))).await
    }

    /// Socket, options and bind, each through the ring.
    pub async fn bind_addr(addr: SocketAddr) -> std::io::Result<Self> {
        let ty = libc::SOCK_DGRAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC;
        let socket = control::new_socket(control::family(&addr), ty, libc::IPPROTO_UDP).await?;
        socket.set_reuseport(true).await?;
        // Before bind, when the socket joins its reuseport group.
        if let Some(cpu) = crate::runtime::thread_options().and_then(|o| o.incoming_cpu()) {
            socket.set_incoming_cpu(cpu).await?;
        }
        control::bind(&socket, &addr).await?;
        Ok(Self { socket })
    }

    /// The bound address, including the kernel-chosen port when bound to 0.
    pub fn local_addr(&self) -> control::SocketCtl<SocketAddr> {
        self.socket.local_addr()
    }

    pub fn fd(&self) -> i32 {
        self.socket.fd()
    }

    pub(crate) fn park(&self) -> ParkedFd {
        self.socket.park()
    }

    pub fn recv_from<B: IoBufMut>(&self, buf: B) -> UdpRecvFrom<B> {
        UdpRecvFrom::new(self.socket.share(), buf)
    }

    pub fn send_to<B: IoBuf>(&self, buf: B, dest: SocketAddr) -> UdpSendTo<B> {
        UdpSendTo::new(self.socket.share(), buf, dest)
    }
}
