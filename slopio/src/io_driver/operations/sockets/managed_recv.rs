use std::{
    marker::PhantomData,
    pin::Pin,
    ptr::null,
    task::{Context, Poll},
};

use io_uring::{cqueue::buffer_select, opcode, types::Fd};

use crate::io_driver::{
    BorrowedBuffer, BufRingSpec, IO_DRIVER, OpMetadata,
    operations::{
        OneshotToken,
        sockets::{OpSocket, SocketWrapper},
    },
};

/// One recv into a buffer picked from ring `S`. Resolves to `Ok(None)` once
/// the peer has closed its side.
pub struct ManagedRecv<S: BufRingSpec> {
    id: Option<OneshotToken>,
    socket: OpSocket,
    _spec: PhantomData<S>,
}

pub fn socket_managed_recv<S: BufRingSpec>(socket: &SocketWrapper) -> ManagedRecv<S> {
    ManagedRecv::from_socket(socket)
}

impl<S: BufRingSpec> ManagedRecv<S> {
    fn from_socket(socket: &SocketWrapper) -> Self {
        // A one-shot recv the kernel cannot park on poll (apoll allocation
        // failed, or 128 wakeups found nothing) runs in io-wq, which commits
        // the rest of the head buffer up front and can post its completion
        // after later ones: offsets would no longer follow completion order.
        const {
            assert!(
                S::MIN_LEFT == 0,
                "a one-shot recv may run in io-wq, which takes the whole head buffer out \
                 of order: receive from an incremental ring with MultiRecv"
            );
        }
        Self {
            id: None,
            socket: socket.share(),
            _spec: PhantomData,
        }
    }

    fn register_to_driver(&mut self) {
        let entry = opcode::Recv::new(Fd(self.socket.fd()), null::<u8>() as _, 0)
            .buf_group(S::BGID)
            .build()
            .flags(io_uring::squeue::Flags::BUFFER_SELECT);
        let token = IO_DRIVER.with(|d| d.push_buffered_op(entry, S::BGID));
        self.id = Some(token);
    }

    fn parse_completion(&self, event: OpMetadata) -> std::io::Result<Option<BorrowedBuffer<S>>> {
        if event.result <= 0 {
            // The flag alone says a buffer was consumed; give back what it delivered.
            if let Some(bid) = buffer_select(event.flags) {
                S::release(bid, event.result.max(0) as u32);
            }
            if event.result == 0 {
                return Ok(None);
            }
            return Err(std::io::Error::from_raw_os_error(-event.result));
        }
        let len = event.result as usize;
        let buffer_id = buffer_select(event.flags).unwrap();
        Ok(Some(S::make_buffer(buffer_id, event.buf_offset, len)))
    }
}

impl<S: BufRingSpec> Unpin for ManagedRecv<S> {}

impl<S: BufRingSpec> Future for ManagedRecv<S> {
    type Output = std::io::Result<Option<BorrowedBuffer<S>>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.id.is_none() {
            self.register_to_driver();
        }

        let waker = cx.waker();

        match IO_DRIVER.with(|d| d.poll_op(&mut self.id, waker)) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(io_result) => Poll::Ready(self.parse_completion(io_result)),
        }
    }
}

impl<S: BufRingSpec> Drop for ManagedRecv<S> {
    fn drop(&mut self) {
        if let Some(token) = self.id.take() {
            let parked = Some(self.socket.park());
            IO_DRIVER.with(|d| d.cancel_single_op_keep(token, Some(S::BGID), None, parked))
        }
    }
}
