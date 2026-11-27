//! Who owns the memory behind a view, and how its references are counted.

use std::alloc::{self, Layout};
use std::cell::Cell;
use std::ptr::{self, NonNull};

use crate::buf_ring_memory::{SlotRef, recycle_slot};

/// Null for static memory, a `Header` for a heap block, a `SlotRef` tagged with
/// `RING_TAG` for a buffer-ring slot.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Origin(*mut ());

const RING_TAG: usize = 1;

/// Prefix of every heap block; the data follows it.
#[repr(C)]
struct Header {
    refs: Cell<usize>,
    cap: usize,
}

const DATA_OFFSET: usize = size_of::<Header>();

enum Kind {
    Static,
    Heap(NonNull<Header>),
    Ring(NonNull<SlotRef>),
}

fn heap_layout(cap: usize) -> Layout {
    DATA_OFFSET
        .checked_add(cap)
        .and_then(|size| Layout::from_size_align(size, align_of::<Header>()).ok())
        .expect("capacity overflow")
}

impl Origin {
    pub(super) const STATIC: Origin = Origin(ptr::null_mut());

    /// A new heap block of `cap` data bytes, held once.
    pub(super) fn alloc(cap: usize) -> (Origin, NonNull<u8>) {
        let layout = heap_layout(cap);
        let header = unsafe { alloc::alloc(layout) }.cast::<Header>();
        let Some(header) = NonNull::new(header) else {
            alloc::handle_alloc_error(layout)
        };
        unsafe {
            header.write(Header {
                refs: Cell::new(1),
                cap,
            })
        };
        (Origin(header.as_ptr().cast()), data_of(header))
    }

    /// A view on a buffer-ring slot. The caller has already counted it on the
    /// slot: one view weighs one.
    pub(super) fn ring(slot: NonNull<SlotRef>) -> Origin {
        Origin(slot.as_ptr().cast::<()>().map_addr(|a| a | RING_TAG))
    }

    fn kind(self) -> Kind {
        if self.0.is_null() {
            Kind::Static
        } else if self.0.addr() & RING_TAG != 0 {
            Kind::Ring(unsafe { NonNull::new_unchecked(self.0.map_addr(|a| a & !RING_TAG).cast()) })
        } else {
            Kind::Heap(unsafe { NonNull::new_unchecked(self.0.cast()) })
        }
    }

    /// One more view on the same memory.
    #[inline]
    pub(super) fn retain(self) {
        match self.kind() {
            Kind::Static => {}
            Kind::Heap(h) => {
                let refs = unsafe { &h.as_ref().refs };
                if refs.get() == usize::MAX {
                    std::process::abort();
                }
                refs.set(refs.get() + 1);
            }
            Kind::Ring(s) => unsafe { s.as_ref() }.hold(1),
        }
    }

    /// One view fewer; the last one frees the block or recycles the slot.
    #[inline]
    pub(super) fn release(self) {
        match self.kind() {
            Kind::Static => {}
            Kind::Heap(h) => {
                let header = unsafe { h.as_ref() };
                let left = header.refs.get() - 1;
                header.refs.set(left);
                if left == 0 {
                    let layout = heap_layout(header.cap);
                    unsafe { alloc::dealloc(h.as_ptr().cast(), layout) };
                }
            }
            Kind::Ring(s) => {
                let slot = unsafe { s.as_ref() };
                if slot.let_go(1) {
                    recycle_slot(slot);
                }
            }
        }
    }

    pub(super) fn is_unique(self) -> bool {
        match self.kind() {
            Kind::Static => false,
            Kind::Heap(h) => unsafe { h.as_ref() }.refs.get() == 1,
            // Nothing else owes on the buffer: no other view, no completion
            // that has not been turned into one, and the kernel done with it.
            Kind::Ring(s) => unsafe { s.as_ref() }.pending() == 1,
        }
    }

    /// Data start and capacity of a heap block no other view holds.
    pub(super) fn unique_heap(self) -> Option<(NonNull<u8>, usize)> {
        match self.kind() {
            Kind::Heap(h) => {
                let header = unsafe { h.as_ref() };
                (header.refs.get() == 1).then(|| (data_of(h), header.cap))
            }
            _ => None,
        }
    }

    /// Reallocate a block to `cap` data bytes, keeping its contents.
    ///
    /// # Safety
    /// `self` is a heap block no other view holds.
    pub(super) unsafe fn grow(self, cap: usize) -> (Origin, NonNull<u8>) {
        let Kind::Heap(h) = self.kind() else {
            unreachable!("grow on a block that is not on the heap")
        };
        let old = heap_layout(unsafe { h.as_ref() }.cap);
        let new = heap_layout(cap);
        let header = unsafe { alloc::realloc(h.as_ptr().cast(), old, new.size()) }.cast::<Header>();
        let Some(header) = NonNull::new(header) else {
            alloc::handle_alloc_error(new)
        };
        unsafe { (*header.as_ptr()).cap = cap };
        (Origin(header.as_ptr().cast()), data_of(header))
    }
}

fn data_of(header: NonNull<Header>) -> NonNull<u8> {
    unsafe { header.cast::<u8>().add(DATA_OFFSET) }
}
