use std::{
    cell::{Cell, UnsafeCell},
    marker::PhantomData,
    mem::MaybeUninit,
    ptr::NonNull,
    sync::atomic::Ordering,
};

pub mod buffer;
mod buffer_pool;
mod mapped_ring;

use io_uring::{IoUring, types::BufRingEntry};

use crate::buf_ring_memory::{buffer::Buffer, buffer_pool::BufferPool, mapped_ring::MmapedRing};

type BufferId = u16;

/// What is still owed on one buffer before it can go back to its ring.
///
/// Every holder of the buffer counts for a weight, and gives back exactly the
/// weight it took; the buffer is free once nothing is owed. The kernel holds
/// the bytes it has not written yet — all of them while the buffer is
/// published — a received [`BorrowedBuffer`](crate::io_driver::BorrowedBuffer)
/// holds the bytes it carries, and each [`Bytes`](crate::bytes::Bytes) view on
/// the buffer holds one.
///
/// 8-aligned, so a `Bytes` can keep a tag in the low bit of a pointer to it.
#[doc(hidden)]
#[repr(C, align(8))]
pub struct SlotRef {
    pending: Cell<u32>,
    bid: u16,
    bgid: u8,
}

impl SlotRef {
    pub(crate) fn pending(&self) -> u32 {
        self.pending.get()
    }

    /// A new holder of weight `n`.
    #[inline]
    pub(crate) fn hold(&self, n: u32) {
        let Some(pending) = self.pending.get().checked_add(n) else {
            std::process::abort();
        };
        self.pending.set(pending);
    }

    /// A holder of weight `n` lets go. True once nothing is owed any more: the
    /// buffer is then free, and the caller recycles it.
    #[inline]
    pub(crate) fn let_go(&self, n: u32) -> bool {
        if n == 0 {
            return false;
        }
        let Some(left) = self.pending.get().checked_sub(n) else {
            panic!(
                "buffer {} of group {}: {n} given back, only {} owed. Something \
                 gave back what it never held, or gave it back twice.",
                self.bid,
                self.bgid,
                self.pending.get(),
            );
        };
        self.pending.set(left);
        left == 0
    }

    /// A holder of weight `from` becomes one of weight `to`, which is not zero.
    #[inline]
    pub(crate) fn reweigh(&self, from: u32, to: u32) {
        debug_assert!(to > 0);
        self.hold(to);
        self.let_go(from);
    }
}

/// How a slot reaches its ring once it is free, for a holder that kept only a
/// pointer to the slot.
#[derive(Clone, Copy)]
struct Recycler {
    /// The ring's first slot, to tell it from another ring on the same bgid.
    slots: *const SlotRef,
    recycle: fn(BufferId),
}

thread_local! {
    static RECYCLERS: [Cell<Option<Recycler>>; 4] = const { [const { Cell::new(None) }; 4] };
}

/// Give a free slot back to its ring.
pub(crate) fn recycle_slot(slot: &SlotRef) {
    let recycler = RECYCLERS
        .with(|rings| rings[slot.bgid as usize].get())
        .expect("a ring slot outlived its ring");
    let first = std::ptr::from_ref(slot).wrapping_sub(slot.bid as usize);
    assert!(
        std::ptr::eq(first, recycler.slots),
        "bgid {} was taken by another ring while a view still held one of its slots",
        slot.bgid,
    );
    (recycler.recycle)(slot.bid);
}

/// Flags for the anonymous mappings a buffer ring is made of.
///
/// `MAP_POPULATE` prefaults the pages, so the first buffer handed out does not
/// take a fault. It is only a hint about when the memory is paged in, never
/// about what the mapping is — so a simulated build drops it and gets the same
/// ring, which is what lets Miri run the simulation suites: it accepts nothing
/// beyond a bare `MAP_PRIVATE|MAP_ANONYMOUS`.
pub(crate) const MAP_FLAGS: rustix::mm::MapFlags = if cfg!(feature = "simulation") {
    rustix::mm::MapFlags::PRIVATE
} else {
    rustix::mm::MapFlags::PRIVATE.union(rustix::mm::MapFlags::POPULATE)
};

/// Helper to get the current tail value from a ring buffer
unsafe fn get_tail(ring_ptr: *const BufRingEntry) -> u16 {
    unsafe {
        let tail_ptr = BufRingEntry::tail(ring_ptr) as *const std::sync::atomic::AtomicU16;
        (*tail_ptr).load(Ordering::Acquire)
    }
}

/// Helper to set the tail value on a ring buffer
///
/// Takes `*mut` where reading takes `*const`, because the write has to inherit
/// write permission from whatever the caller derived the pointer from. Handed a
/// pointer that came through a shared reborrow, the store is undefined
/// behaviour whatever the tail itself allows.
unsafe fn set_tail(ring_ptr: *mut BufRingEntry, new_tail: u16) {
    unsafe {
        let tail_ptr =
            BufRingEntry::tail(ring_ptr).cast_mut() as *const std::sync::atomic::AtomicU16;
        (*tail_ptr).store(new_tail, Ordering::Release);
    }
}

/// Sets up a ring entry at the given tail position
unsafe fn setup_ring_entry<const BUFFER_SIZE: u32, const RING_SIZE: u16>(
    ring_ptr: *mut BufRingEntry,
    tail: u16,
    addr: u64,
    bid: u16,
) {
    unsafe {
        let idx = (tail as usize) & ((RING_SIZE - 1) as usize);
        let entry = ring_ptr.add(idx);
        (*entry).set_addr(addr);
        (*entry).set_len(BUFFER_SIZE);
        (*entry).set_bid(bid);
    }
}

/// A provided-buffer ring of `RING_SIZE` entries over a pool of `POOL_SIZE`
/// buffers.
///
/// The kernel only ever sees `RING_SIZE` buffers at once; the rest wait in a
/// userspace stack. A released buffer goes straight into the ring when it has
/// a hole, onto the stack otherwise, and [`refill`](Self::refill) tops the
/// ring up from the top of it.
///
/// A stack, because the last buffer released is the one still in cache. A
/// queue hands the ring the buffer that has waited longest instead, so under
/// load every buffer takes its turn and the working set is the whole pool,
/// whatever `RING_SIZE` says.
///
/// The ring's consumption cursor is private to the kernel, so whoever reaps
/// the completions reports each consumed buffer through
/// [`note_consumed`](Self::note_consumed). A late report only delays a refill;
/// a report that never comes leaks a ring entry.
pub struct RingBuffer<const BUFFER_SIZE: u32, const RING_SIZE: u16, const POOL_SIZE: u32> {
    buffer_pool: UnsafeCell<BufferPool<BUFFER_SIZE, POOL_SIZE>>,
    mapped_ring: UnsafeCell<MmapedRing>,
    id: u16,
    /// Buffers published and not yet reported consumed: never below what the ring really holds.
    in_kernel: Cell<u16>,
    /// Free buffers the ring had no room for, last released on top.
    reserve: UnsafeCell<Vec<BufferId>>,
    /// What is owed on each buffer, by bid. A free buffer — in the ring or in
    /// the reserve — owes `BUFFER_SIZE`, the kernel's whole share.
    slots: Box<[SlotRef]>,
    /// How many entries have been handed out, for a ring consumed in
    /// userspace.
    ///
    /// The shared ring carries only a tail, written when a buffer is published
    /// or recycled; a kernel keeps its consumption cursor privately and never
    /// exposes it. So does whoever takes its place — see [`take`](Self::take).
    /// Unused when the ring is registered, since then the kernel keeps its own.
    consumed: Cell<u16>,
}

impl<const BUFFER_SIZE: u32, const RING_SIZE: u16, const POOL_SIZE: u32>
    RingBuffer<BUFFER_SIZE, RING_SIZE, POOL_SIZE>
{
    const RESERVE_CAPACITY: usize = POOL_SIZE as usize - RING_SIZE as usize;

    pub fn group_id(&self) -> u16 {
        self.id
    }

    pub fn new(ring: &IoUring, flags: u16, buffer_group_id: u16) -> std::io::Result<Self> {
        Self::build(buffer_group_id, |slice| unsafe {
            ring.submitter().register_buf_ring_with_flags(
                slice.as_ptr() as _,
                RING_SIZE as _,
                buffer_group_id,
                flags,
            )
        })
    }

    /// The same ring, without publishing it to the kernel.
    ///
    /// Registration is the *only* thing a buffer ring needs a live io_uring
    /// for: the ring itself and its buffer pool are ordinary anonymous
    /// mappings, and every other operation — handing out pointers by `bid`,
    /// recycling, the tail updates — is plain userspace memory traffic. Skip
    /// the registration and the identical structure serves a simulated ring,
    /// which reads the tail and fills buffers exactly as the kernel would.
    pub fn new_unregistered(buffer_group_id: u16) -> std::io::Result<Self> {
        Self::build(buffer_group_id, |_| Ok(()))
    }

    fn build(
        buffer_group_id: u16,
        register: impl FnOnce(&[MaybeUninit<BufRingEntry>]) -> std::io::Result<()>,
    ) -> std::io::Result<Self> {
        assert!(BUFFER_SIZE.is_power_of_two());
        assert!(RING_SIZE.is_power_of_two());
        assert!(POOL_SIZE >= RING_SIZE as u32, "pool smaller than its ring");
        assert!(POOL_SIZE <= 1 << 16, "buffer ids are 16 bits");

        let mut mmaped_ring: MmapedRing = MmapedRing::build(RING_SIZE as _)?;
        let slice = mmaped_ring.as_slice();

        register(slice)?;

        let bp = BufferPool::<BUFFER_SIZE, POOL_SIZE>::new()?;
        Self::publish_first(slice, &bp);

        Ok(RingBuffer {
            buffer_pool: UnsafeCell::new(bp),
            mapped_ring: UnsafeCell::new(mmaped_ring),
            id: buffer_group_id,
            in_kernel: Cell::new(RING_SIZE),
            reserve: UnsafeCell::new(Self::first_reserve()),
            slots: (0..POOL_SIZE)
                .map(|bid| SlotRef {
                    pending: Cell::new(BUFFER_SIZE),
                    bid: bid as u16,
                    bgid: buffer_group_id as u8,
                })
                .collect(),
            consumed: Cell::new(0),
        })
    }

    /// Let holders that kept only a pointer to a slot give it back here, through
    /// `recycle`, which reaches this ring by its spec. Called on every install,
    /// since another ring may have taken the bgid on this thread in between.
    pub fn register_recycler(&self, recycle: fn(BufferId)) {
        RECYCLERS.with(|rings| {
            rings[self.id as usize].set(Some(Recycler {
                slots: self.slots.as_ptr(),
                recycle,
            }))
        });
    }

    /// The slot that counts what is owed on buffer `bid`. It never moves.
    pub fn slot(&self, bid: BufferId) -> NonNull<SlotRef> {
        NonNull::from(&self.slots[bid as usize])
    }

    /// Fill every ring entry with buffers `0..RING_SIZE`, in order.
    fn publish_first(
        slice: &mut [MaybeUninit<BufRingEntry>],
        bp: &BufferPool<BUFFER_SIZE, POOL_SIZE>,
    ) {
        for (bid, slot) in slice.iter_mut().enumerate() {
            let entry = slot.write(unsafe { std::mem::zeroed() });
            entry.set_addr(bp.ptr_for_bid(bid as _) as _);
            entry.set_bid(bid as u16);
            entry.set_len(BUFFER_SIZE);
        }

        unsafe {
            set_tail(slice.as_mut_ptr().cast::<BufRingEntry>(), RING_SIZE);
        }
    }

    /// The buffers past the ring. Lowest id on top: none is warmer than
    /// another yet, and this hands them out in order.
    fn first_reserve() -> Vec<BufferId> {
        (RING_SIZE as u32..POOL_SIZE)
            .rev()
            .map(|bid| bid as u16)
            .collect()
    }

    /// Put an unregistered ring back as it was built, buffers zeroed, so a
    /// simulation can run again on this thread. Panics if a buffer is still out.
    #[cfg(feature = "simulation")]
    pub fn reset(&self) {
        let out = self.in_flight();
        assert!(
            out == 0,
            "buffer group {}: {out} buffer(s) still out when the run ended",
            self.id,
        );
        // SAFETY: nothing is out, so no consumer holds the ring, the reserve
        // or any buffer.
        let (ring, bp) = unsafe { (&mut *self.mapped_ring.get(), &*self.buffer_pool.get()) };
        for bid in 0..POOL_SIZE {
            unsafe {
                bp.ptr_for_bid(bid as _)
                    .write_bytes(0, BUFFER_SIZE as usize)
            };
        }
        Self::publish_first(ring.as_slice(), bp);
        for slot in self.slots.iter() {
            assert_eq!(
                slot.pending(),
                BUFFER_SIZE,
                "buffer {} of group {}: free, but {} bytes owed instead of the whole buffer",
                slot.bid,
                self.id,
                slot.pending(),
            );
        }
        *unsafe { &mut *self.reserve.get() } = Self::first_reserve();
        self.in_kernel.set(RING_SIZE);
        self.consumed.set(0);
    }

    /// Take the next buffer the ring has published, the way a kernel would.
    ///
    /// For a ring nobody registered: something has to play the consumer, and
    /// the entries say where each buffer is and which id it carries.
    ///
    /// `None` once the ring is drained — every buffer handed out and none
    /// recycled — which is the `-ENOBUFS` a real ring reports.
    pub fn take(&self) -> Option<(BufferId, std::ptr::NonNull<u8>)> {
        let ring = unsafe { &*self.mapped_ring.get() };
        let ring_ptr = ring.inner().as_ptr();
        let tail = unsafe { get_tail(ring_ptr) };
        let head = self.consumed.get();

        let outstanding = tail.wrapping_sub(head);
        assert!(
            outstanding <= RING_SIZE,
            "buffer group {}: {outstanding} buffers published into a ring of {RING_SIZE}. \
             A buffer was recycled twice, and the second push overwrote an entry that was \
             still live — two operations now share one buffer.",
            self.id,
        );
        assert!(
            outstanding <= self.in_kernel.get(),
            "buffer group {}: ring holds {outstanding} buffers, accounted {}",
            self.id,
            self.in_kernel.get(),
        );
        if outstanding == 0 {
            return None;
        }

        let idx = (head as usize) & ((RING_SIZE - 1) as usize);
        // SAFETY: `idx` is masked into the mapping, which holds `RING_SIZE`
        // initialized entries from `build` onwards.
        let entry = unsafe { &*ring_ptr.add(idx) };
        let (bid, addr) = (entry.bid(), entry.addr());

        self.consumed.set(head.wrapping_add(1));
        std::ptr::NonNull::new(addr as *mut u8).map(|ptr| (bid, ptr))
    }

    pub fn get_buffer(&self, bid: BufferId, len: usize) -> Option<Buffer<BUFFER_SIZE>> {
        let inner = unsafe { &*self.buffer_pool.get() };
        if len > BUFFER_SIZE as usize {
            return None;
        }
        inner.get(bid).map(|ptr| Buffer {
            bid,
            ptr,
            len,
            _not_send_sync: PhantomData,
        })
    }

    /// Resolve a buffer id to its raw pointer. Returns `None` if `bid` is
    /// out of range for this ring.
    pub fn ptr_for_bid(&self, bid: BufferId) -> Option<std::ptr::NonNull<u8>> {
        let inner = unsafe { &*self.buffer_pool.get() };
        inner.get(bid)
    }

    /// Account a completion that carried buffer `bid`, with `result`.
    ///
    /// The kernel is done with the buffer: it left the ring, and the kernel
    /// gives up the bytes it did not write. The ones it wrote now belong to the
    /// completion, until whoever ends up holding them lets them go.
    pub fn consumed(&self, bid: BufferId, result: i32) {
        self.note_consumed();
        let written = (result.max(0) as u32).min(BUFFER_SIZE);
        self.release(bid, BUFFER_SIZE - written);
    }

    /// A holder of `n` bytes of buffer `bid` lets them go; the buffer goes back
    /// once nothing is owed on it.
    pub fn release(&self, bid: BufferId, n: u32) {
        if self.slots[bid as usize].let_go(n) {
            self.recycle_bid(bid);
        }
    }

    /// Report one buffer consumed by the kernel: a completion carried its id.
    pub fn note_consumed(&self) {
        let in_kernel = self.in_kernel.get();
        assert!(
            in_kernel > 0,
            "buffer group {}: a buffer was consumed from a ring accounted empty",
            self.id,
        );
        self.in_kernel.set(in_kernel - 1);
    }

    /// Top the ring up from the reserve. Returns how many buffers went in.
    pub fn refill(&self) -> u16 {
        let reserve = unsafe { &mut *self.reserve.get() };
        let in_kernel = self.in_kernel.get();
        let count = ((RING_SIZE - in_kernel) as usize).min(reserve.len()) as u16;
        if count == 0 {
            return 0;
        }
        let pool = unsafe { &*self.buffer_pool.get() };
        let ring_ptr = unsafe { &*self.mapped_ring.get() }.inner().as_ptr();
        unsafe {
            let tail = get_tail(ring_ptr);
            let kept = reserve.len() - count as usize;
            for (offset, bid) in reserve.drain(kept..).rev().enumerate() {
                setup_ring_entry::<BUFFER_SIZE, RING_SIZE>(
                    ring_ptr,
                    tail.wrapping_add(offset as u16),
                    pool.ptr_for_bid(bid) as u64,
                    bid,
                );
            }
            set_tail(ring_ptr, tail.wrapping_add(count));
        }
        self.in_kernel.set(in_kernel + count);
        count
    }

    /// Buffers published to the kernel and not yet reported consumed.
    pub fn in_kernel(&self) -> u16 {
        self.in_kernel.get()
    }

    /// Free buffers waiting in the reserve.
    pub fn reserved(&self) -> usize {
        unsafe { &*self.reserve.get() }.len()
    }

    /// Buffers neither in the ring nor in the reserve: held by a consumer, or
    /// consumed and not yet reported.
    pub fn in_flight(&self) -> usize {
        POOL_SIZE as usize - self.in_kernel.get() as usize - self.reserved()
    }

    /// Give a buffer back, once: into the ring if it has a hole, else the reserve.
    pub fn recycle_buffer(&self, buffer: &Buffer<BUFFER_SIZE>) {
        self.recycle_bid(buffer.bid);
    }

    /// [`recycle_buffer`](Self::recycle_buffer) by id, for holders that only kept the bid.
    pub fn recycle_bid(&self, bid: BufferId) {
        // Free again: the kernel's whole share is owed once more.
        self.slots[bid as usize].pending.set(BUFFER_SIZE);
        let pool = unsafe { &*self.buffer_pool.get() };
        let ptr = pool.get(bid).expect("invalid bid");
        let in_kernel = self.in_kernel.get();

        if in_kernel == RING_SIZE {
            let reserve = unsafe { &mut *self.reserve.get() };
            assert!(
                reserve.len() < Self::RESERVE_CAPACITY,
                "buffer group {}: buffer {bid} released with every buffer already free. \
                 It was recycled twice.",
                self.id,
            );
            reserve.push(bid);
            return;
        }

        let ring_ptr = unsafe { &*self.mapped_ring.get() }.inner().as_ptr();
        unsafe {
            let tail = get_tail(ring_ptr);
            setup_ring_entry::<BUFFER_SIZE, RING_SIZE>(ring_ptr, tail, ptr.as_ptr() as u64, bid);
            set_tail(ring_ptr, tail.wrapping_add(1));
        }
        self.in_kernel.set(in_kernel + 1);
    }
}
