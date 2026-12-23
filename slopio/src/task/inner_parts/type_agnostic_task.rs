use std::{ptr::NonNull, task::Waker};

use crate::runtime::TASK_LIST;
use crate::task::inner_parts::Metadata;

#[derive(Debug)]
pub struct TypeAgnosticTask {
    ptr: NonNull<Metadata>,
}

impl Copy for TypeAgnosticTask {}

impl Clone for TypeAgnosticTask {
    fn clone(&self) -> Self {
        *self
    }
}

impl TypeAgnosticTask {
    #[must_use]
    pub fn new(ptr: NonNull<Metadata>) -> Self {
        Self { ptr }
    }

    fn header(&self) -> &Metadata {
        unsafe { self.ptr.as_ref() }
    }

    pub fn detach(self) {
        let vtable = self.header().vtable;
        unsafe { (vtable.detach)(self.ptr) }
    }

    /// Marks the task killed and queues it; the scheduler drops and frees it on the next pop.
    #[cold]
    pub fn kill(self) {
        let header = self.header();
        header.killed.set(true);
        header.detached_mode.set(true);
        if header.queued.get() {
            return;
        }
        header.queued.set(true);
        TASK_LIST.with(|ctx| ctx.push(self));
    }

    /// Drops the future now, for a task just popped from the queue. A handle to
    /// it stays valid, and never completes.
    #[cold]
    pub fn reap(self) {
        self.header().killed.set(true);
        self.poll();
    }

    pub fn poll(self) {
        // Copied out: the task may be freed by its own poll.
        let (ptr, vtable) = (self.ptr, self.header().vtable);
        let poll = move || unsafe { (vtable.poll)(ptr) };
        #[cfg(feature = "tracing")]
        crate::tracing::in_task(self.header().place, poll);
        #[cfg(not(feature = "tracing"))]
        poll();
    }

    ///# Safety
    pub unsafe fn get_ouput(self, dst: *mut (), waker: &Waker) {
        let vtable = self.header().vtable;
        unsafe { (vtable.get_output)(self.ptr, dst, waker) };
    }
}
