use std::{
    cell::{Cell, UnsafeCell},
    collections::VecDeque,
    os::fd::{AsRawFd, RawFd},
    rc::Rc,
    sync::Arc,
    task::Waker,
    time::Duration,
};

#[cfg(feature = "simulation")]
use crate::deterministic_testing::FakeRing;
#[cfg(feature = "simulation")]
use crate::deterministic_testing::FakeRingHandle;
use crate::runtime::peers::PeerTable;
use crate::runtime::signals::Signal;

use crate::{
    io_driver::{
        completion_events::{
            CompletionEvent, Event, MultiProcessResult, SingleProcessResult, process_multi,
            process_single,
        },
        operations::{MultishotToken, OneshotToken},
    },
    scoped_thread_local,
};
use io_uring::{
    IoUring, opcode, squeue,
    types::{Fd, Napi, SubmitArgs, Timespec},
};
use slab::Slab;
mod buf_ring;
mod completion_events;
mod fixed_buf_pool;
mod message;
pub mod operations;
mod ring_options;
pub(crate) mod sys;
mod user_data;

pub(crate) use user_data::{
    IO_MULTI, IO_OS_SIGNAL, IO_REPLY_SIGNAL, MsgPtrUserData, PeerUserData, TAG_IGNORED, TAG_IO,
    TAG_MESSAGE, TAG_MSG_PTR, UserData,
};

pub use message::{Endpoint, ErasedMessage, Header, Message};

pub use buf_ring::{
    BorrowedBuffer, BufRingProvider, BufRingSet, BufRingSpec, BufRingUsage, install_buf_ring,
    reinstall_buf_ring, reset_buf_ring,
};
pub use fixed_buf_pool::{FixedSendBufPool, PooledBuf, SLAB_BUF_INDEX};
pub use ring_options::RingOptions;

pub const DEFAULT_QUEUE_SIZE: usize = 32;

/// How the driver reaches one installed buffer ring, whose storage is a
/// thread-local keyed by the spec type.
#[derive(Clone, Copy)]
pub(crate) struct BufRingHooks {
    /// A CQE carried one of the ring's buffers: `(bid, result, flags)`, and
    /// where in the buffer its bytes start comes back.
    pub consumed: fn(u16, i32, u32) -> u32,
    /// Move reserve buffers into the ring's holes.
    pub refill: fn(),
    /// Give back bytes a completion delivered: `(bid, len)`.
    pub release: fn(u16, u32),
}

pub struct IODriver {
    ring: UnsafeCell<Ring>,
    slab: UnsafeCell<OneshotSlab>,
    multishot_slab: UnsafeCell<MultishotSlab>,
    shutting_down: Cell<bool>,
    /// Installed buffer rings, indexed by bgid — the ring bits of a CQE's
    /// `user_data`. Consumption is accounted here on every `F_BUFFER` CQE;
    /// `release` is the cancel-path fallback, where the spec type is erased.
    buf_rings: UnsafeCell<[Option<BufRingHooks>; UserData::MAX_RINGS as usize]>,
    /// Shared, process-wide registry of every worker's ring/event fds. Used
    /// to target MSG_RING at peer rings. `None` under `main_thread`.
    peers: Option<Arc<PeerTable>>,
    /// Messages delivered by peers via MSG_RING, drained by `recv_from_peer`.
    peer_inbox: UnsafeCell<PeerInbox>,
    /// Heap-allocated, type-erased messages delivered by peers via MSG_RING,
    /// drained by `recv_msg_from_peer`.
    msg_inbox: UnsafeCell<MsgInbox>,
    /// OS signals posted to this worker over MSG_RING, drained by the
    /// worker's [`Signals`](crate::runtime::signals::Signals) stream.
    signal_inbox: UnsafeCell<SignalInbox>,
    /// Slots this worker reserved for replies to requests it sent. A peer's
    /// reply names its slot in `receiver.slab`; delivery routes it here and
    /// wakes the awaiting future instead of the generic `msg_inbox`.
    reply_slab: UnsafeCell<Slab<ReplySlot>>,
    /// Fds whose last ref dropped, awaiting a close SQE at the next submit.
    /// Deferred because a ref parked in a slab keepalive drops mid-CQ-
    /// processing, where pushing an SQE would alias the ring borrow.
    pending_closes: UnsafeCell<Vec<ClosingHandle>>,
    /// Multishot user_data whose pause cancel was decided mid-CQ-processing,
    /// pushed once the ring borrow of that loop has ended.
    pending_pause_cancels: UnsafeCell<Vec<u64>>,
}

impl Drop for IODriver {
    fn drop(&mut self) {
        for handle in self.pending_closes.get_mut().drain(..) {
            handle.close_without_ring();
        }
    }
}

/// A reserved slot awaiting the reply to a request this worker sent out. Its
/// index rides in the request's `sender.slab` and comes back in the reply's
/// `receiver.slab`.
enum ReplySlot {
    /// No reply yet; wake this waker (if any) when it lands.
    Waiting(Option<Waker>),
    /// The reply arrived and is parked here until the awaiting future takes it.
    Delivered(ErasedMessage),
    /// A pointer-free wakeup landed: the peer answered by naming this slot
    /// instead of sending it a payload. Carries the CQE `res` as a status.
    Signalled(i32),
    /// The awaiting future was dropped, but a reply may still be racing toward
    /// this slot. The slot stays reserved — so its index is not handed to a new
    /// request — until that late reply lands.
    ///
    /// `Some(glue)` for a message-kind request: it is the only carrier of the
    /// concrete payload type, which the driver otherwise cannot recover to drop
    /// the `Arc`. `None` for a signal-kind one — a wakeup owns nothing, so
    /// absorbing it is just releasing the slot.
    Cancelled(Option<fn(ErasedMessage)>),
}

/// A message received from another worker via MSG_RING.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerMessage {
    /// Caller-defined 62-bit payload (from the SQE `user_data`).
    pub payload: u64,
    /// Secondary payload (from the CQE `res`).
    pub data: i32,
}

#[derive(Default)]
struct PeerInbox {
    queue: VecDeque<PeerMessage>,
    waker: Option<Waker>,
    /// A receive future is parked here; the inbox has a single consumer.
    parked: bool,
}

/// Signals for this worker's [`Signals`](crate::runtime::signals::Signals)
/// stream. Only queued while one exists: with none, a signal gets the
/// runtime's default (see [`IODriver::deliver_os_signal`]).
#[derive(Default)]
struct SignalInbox {
    /// Each signal at most once, like the kernel's own pending set: a burst of
    /// `SIGHUP`s the handler has not caught up with is one `SIGHUP`.
    queue: VecDeque<Signal>,
    waker: Option<Waker>,
    /// A `Signals` stream exists on this worker.
    subscribed: bool,
    /// It is parked here; the inbox has a single consumer.
    parked: bool,
}

#[derive(Default)]
struct MsgInbox {
    queue: VecDeque<ErasedMessage>,
    waker: Option<Waker>,
    /// A receive future is parked here; the inbox has a single consumer.
    parked: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct MultishotCompletionEvent {
    pub result: i32,
    pub flags: u32,
    /// Where the completion's bytes start in its provided buffer.
    pub buf_offset: u32,
}

#[derive(Debug)]
struct MultiOpQueue {
    inner: VecDeque<MultishotCompletionEvent>,
    pause_threshold: usize,
}

enum QueueInsertEvent {
    Ok,
    TooFull,
    WasEmpty,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MultiPollResult {
    Pending,
    Ready,
    NeedsResubmit,
}

impl MultiOpQueue {
    fn new(pause_threshold: usize) -> Self {
        Self {
            inner: VecDeque::with_capacity(pause_threshold + 10),
            pause_threshold,
        }
    }

    fn has_content(&self) -> bool {
        !self.inner.is_empty()
    }

    fn push(&mut self, element: MultishotCompletionEvent) -> QueueInsertEvent {
        self.inner.push_back(element);
        match self.inner.len() {
            1 => QueueInsertEvent::WasEmpty,
            k if k > self.pause_threshold => QueueInsertEvent::TooFull,
            _ => QueueInsertEvent::Ok,
        }
    }

    fn pop(&mut self) -> Option<MultishotCompletionEvent> {
        self.inner.pop_front()
    }
}

/// The placeholder `mem::take` leaves behind in a state transition: never
/// pushed to, so it must not allocate.
impl Default for MultiOpQueue {
    fn default() -> Self {
        Self {
            inner: VecDeque::new(),
            pause_threshold: DEFAULT_QUEUE_SIZE,
        }
    }
}

enum MultiOpState {
    Init {
        fd: i32,
        queue_size: usize,
    },
    Sent {
        waker: Waker,
        // woken_up: bool,
        fd: i32,
        queue: MultiOpQueue,
        /// Set when a CQE without `IORING_CQE_F_MORE` was queued: the kernel
        /// op terminated on its own (EOF, error) and no further CQE will
        /// arrive for this token. Cancellation must then reap the slab entry
        /// directly instead of waiting for a CQE that will never come.
        last_cqe: bool,
    },
    TringToPause {
        waker: Waker,
        fd: i32,
        queue: MultiOpQueue,
        last_cqe: bool,
    },
    Paused {
        waker: Waker,
        fd: i32,
        queue: MultiOpQueue,
    },
    Cancelled {
        bgid: u16,
        last_cqe: bool,
        /// Memory the kernel may still touch (e.g. a UDP `msghdr` Box) for
        /// in-flight CQEs after cancel is submitted. Dropped when the slab
        /// entry is reaped on `CancelComplete`.
        #[allow(dead_code)]
        keepalive: Option<CancelKeepalive>,
        /// Holds the fd open until the cancel's terminal CQE.
        #[allow(dead_code)]
        parked_fd: Option<ParkedFd>,
    },
    /// Cancelled multishot accept. Separate from `Cancelled` because for
    /// accept-style ops `event.result >= 0` means "a freshly-accepted fd",
    /// not a buffer index. The driver closes these fds as they arrive
    /// instead of trying to recycle them as buffers.
    AcceptCancelled {
        last_cqe: bool,
        /// Parked listener ref: dropped at the terminal CQE, posting the close.
        #[allow(dead_code)]
        parked_fd: Option<ParkedFd>,
    },
}

impl MultiOpState {
    fn transition_init_to_sent(&mut self, waker: &Waker) {
        if let MultiOpState::Init { fd, queue_size } = self {
            *self = MultiOpState::Sent {
                waker: waker.clone(),
                fd: *fd,
                queue: MultiOpQueue::new(*queue_size),
                last_cqe: false,
            };
        }
    }
    /// The kernel op is over, by our pause-cancel or on its own; resubmit re-arms it.
    fn transition_to_paused(&mut self) {
        if let MultiOpState::TringToPause {
            waker, fd, queue, ..
        }
        | MultiOpState::Sent {
            waker, fd, queue, ..
        } = self
        {
            *self = MultiOpState::Paused {
                waker: waker.clone(),
                fd: *fd,
                queue: std::mem::take(queue),
            }
        }
    }

    fn transition_paused_to_sent(&mut self, new_waker: &Waker) {
        if let MultiOpState::Paused { fd, queue, .. } = self {
            *self = MultiOpState::Sent {
                waker: new_waker.clone(),
                fd: *fd,
                queue: std::mem::take(queue),
                // A fresh SQE is about to be submitted for this token.
                last_cqe: false,
            };
        }
    }

    fn transition_to_trying_to_pause(&mut self) {
        match self {
            MultiOpState::Init { .. } => unreachable!("pause a non init ?"),
            MultiOpState::Sent {
                waker,
                fd,
                queue,
                last_cqe,
            } => {
                *self = Self::TringToPause {
                    waker: waker.clone(),
                    fd: *fd,
                    queue: std::mem::take(queue),
                    last_cqe: *last_cqe,
                };
            }
            MultiOpState::TringToPause { .. } => unreachable!("already"),
            MultiOpState::Paused { .. } => unreachable!("paused ops get no CQE"),
            MultiOpState::Cancelled { .. } => {}
            MultiOpState::AcceptCancelled { .. } => {}
        }
    }

    fn wake(&self) {
        match self {
            MultiOpState::Init { .. } => {}
            MultiOpState::Sent { waker, .. } => {
                waker.wake_by_ref();
            }
            MultiOpState::Paused { waker, .. } => {
                waker.wake_by_ref();
            }
            MultiOpState::TringToPause { waker, .. } => {
                waker.wake_by_ref();
            }
            MultiOpState::Cancelled { .. } => {}
            MultiOpState::AcceptCancelled { .. } => {}
        }
    }
}

impl Ring {
    /// A ring backed by the simulator rather than the kernel.
    #[cfg(feature = "simulation")]
    fn simulated(fake: FakeRing) -> Self {
        Self {
            inner: RingBackend::Fake(fake),
            overflow: VecDeque::new(),
            pending: 0,
            wakeup_timeout: Timespec::new(),
            timed_wait: false,
        }
    }

    /// `sq_cpu` pins the SQ thread under `sqpoll`.
    fn new(options: RingOptions, sq_cpu: Option<u32>) -> Self {
        if let Err(e) = options.check() {
            panic!("invalid ring options {options:?}: {e}");
        }
        let mut builder = IoUring::builder();
        builder.setup_single_issuer();
        if options.defer_taskrun {
            builder.setup_defer_taskrun();
        }
        if options.coop_taskrun {
            builder.setup_coop_taskrun();
        }
        // Lets `has_deferred_completions` see task work without a syscall; needs one of the two.
        if options.defer_taskrun || options.coop_taskrun {
            builder.setup_taskrun_flag();
        }
        if options.sqpoll {
            let idle = u32::try_from(options.sqpoll_idle.as_millis()).unwrap_or(u32::MAX);
            builder.setup_sqpoll(idle);
            if let Some(cpu) = sq_cpu {
                builder.setup_sqpoll_cpu(cpu);
            }
        }
        let mut ring = builder
            .build(4096)
            .unwrap_or_else(|e| panic!("io_uring setup failed for {options:?}: {e}"));
        // No fallback: a missing op would otherwise fail on first use, mid-run.
        if let Err(e) = operations::sockets::control::check_kernel(&mut ring) {
            panic!("slopio needs a newer kernel: {e}");
        }
        if options.fixed_files > 0 {
            register_file_table(&ring, options.fixed_files);
        }
        // Dynamic tracking: the kernel polls the queues of the sockets the
        // ring uses, learnt as it uses them.
        if let Some(busy_poll) = options.napi_busy_poll {
            let micros = u32::try_from(busy_poll.as_micros()).unwrap_or(u32::MAX);
            let mut napi = Napi::new()
                .set_busy_poll_timeout(micros)
                .set_prefer_busy_poll(options.napi_prefer_busy_poll);
            ring.submitter()
                .register_napi(&mut napi)
                .unwrap_or_else(|e| {
                    panic!("NAPI busy polling, Linux 6.9 or later, failed for {options:?}: {e}")
                });
        }

        Self {
            inner: RingBackend::Uring(ring),
            overflow: VecDeque::new(),
            pending: 0,
            wakeup_timeout: Timespec::new(),
            timed_wait: false,
        }
    }

    fn is_sqpoll(&self) -> bool {
        match &self.inner {
            RingBackend::Uring(ring) => ring.params().is_setup_sqpoll(),
            #[cfg(feature = "simulation")]
            RingBackend::Fake(_) => false,
        }
    }
}

/// Reserve `slots` empty entries in `ring`'s file table, or panic naming the limit.
fn register_file_table(ring: &IoUring, slots: u32) {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a valid out-pointer for the call's duration.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } == 0
        && u64::from(slots) > limit.rlim_cur
    {
        panic!(
            "fixed_files = {slots}, above this process's RLIMIT_NOFILE of {}: \
             lower it, or raise the limit (`ulimit -n`, systemd `LimitNOFILE=`)",
            limit.rlim_cur
        );
    }
    ring.submitter()
        .register_files_sparse(slots)
        .unwrap_or_else(|e| panic!("registering a file table of {slots} slots failed: {e}"));
}

impl Default for Ring {
    fn default() -> Self {
        Self::new(RingOptions::default(), None)
    }
}

scoped_thread_local!(pub static IO_DRIVER: IODriver);

impl Default for IODriver {
    fn default() -> Self {
        Self::around(Ring::default())
    }
}

impl IODriver {
    pub(crate) fn new(options: RingOptions, sq_cpu: Option<u32>) -> Self {
        Self::around(Ring::new(options, sq_cpu))
    }

    /// A driver around `ring`, everything above it fresh.
    ///
    /// Spelled out field by field rather than `..Default::default()`, because
    /// that would build a whole second driver — and with it a real io_uring —
    /// only to drop it on the floor.
    fn around(ring: Ring) -> Self {
        Self {
            ring: UnsafeCell::new(ring),
            slab: Default::default(),
            multishot_slab: Default::default(),
            shutting_down: Default::default(),
            buf_rings: UnsafeCell::new([None; UserData::MAX_RINGS as usize]),
            peers: Default::default(),
            peer_inbox: Default::default(),
            signal_inbox: Default::default(),
            msg_inbox: Default::default(),
            reply_slab: Default::default(),
            pending_closes: Default::default(),
            pending_pause_cancels: Default::default(),
        }
    }

    /// A driver over a simulated ring.
    ///
    /// Everything above the ring — slabs, wakers, the multishot state machine,
    /// buffer recycling — is exactly what `Default` builds for production, so a
    /// test exercises the real driver rather than a variant of it.
    #[cfg(feature = "simulation")]
    pub(crate) fn simulated(fake: FakeRing) -> Self {
        Self::around(Ring::simulated(fake))
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn is_simulated(&self) -> bool {
        matches!(unsafe { &*self.ring.get() }.inner, RingBackend::Fake(_))
    }

    pub fn shutdown(&self) -> bool {
        self.shutting_down.get()
    }

    fn process_cqe(&self, mut completion_event: CompletionEvent) {
        let index = completion_event.slab_index;
        let ring = completion_event.ring;
        // The one place a consumed buffer is counted, whatever state the slot
        // is in, and in the order the kernel posted the completions: that order
        // is what places each one's bytes in a shared buffer.
        if let Event::MultiShot(data) | Event::SingleShot(data) = &mut completion_event.event
            && let Some(bid) = io_uring::cqueue::buffer_select(data.flags)
        {
            data.buf_offset =
                (self.buf_ring_hooks(ring as u16).consumed)(bid, data.result, data.flags);
        }
        match completion_event.event {
            Event::MultiShot(cqe_data) => {
                let slab = unsafe { &mut *self.multishot_slab.get() };
                let slab_entry = unsafe { slab.get_unchecked_mut_raw(index) };

                match process_multi(
                    slab_entry,
                    MultishotCompletionEvent {
                        result: cqe_data.result,
                        flags: cqe_data.flags,
                        buf_offset: cqe_data.buf_offset,
                    },
                    UserData::token(index as u64, ring as u16),
                ) {
                    MultiProcessResult::Queued => {}
                    MultiProcessResult::WakeConsumer => {}
                    // Deferred: the CQ loop still holds the ring.
                    MultiProcessResult::PauseRequired(token) => unsafe {
                        (*self.pending_pause_cancels.get())
                            .push(UserData::multi(token).into_bits());
                    },
                    MultiProcessResult::FullyPaused => {}
                    MultiProcessResult::CancelComplete => {
                        slab.remove_raw(index);
                    }
                    MultiProcessResult::AcceptCancelComplete => {
                        slab.remove_raw(index);
                    }
                    MultiProcessResult::CancelledRecycling {
                        buffer_id,
                        bgid,
                        len,
                    } => {
                        self.release_by_bgid(bgid, buffer_id, len);
                        // Check if cancel is now complete
                        if let MultiOpState::Cancelled { last_cqe, .. } = slab_entry
                            && *last_cqe
                        {
                            slab.remove_raw(index);
                        }
                    }
                    // A multishot slot only gets CQEs while the kernel owes it some.
                    MultiProcessResult::InvalidState(msg) => {
                        panic!("multishot slot {index}: {msg}")
                    }
                }
            }
            Event::SingleShot(cqe_data) => {
                let slab = unsafe { &mut *self.slab.get() };
                let slab_entry = unsafe { slab.get_unchecked_mut_raw(index) };

                match process_single(slab_entry, cqe_data) {
                    SingleProcessResult::Completed => {}
                    SingleProcessResult::CancelComplete => {
                        slab.remove_raw(index);
                    }
                    SingleProcessResult::CancelledFd(handle) => {
                        self.close(handle);
                        slab.remove_raw(index);
                    }
                    SingleProcessResult::LinkCompleted => {
                        slab.remove_raw(index);
                    }
                    // Single-shot ops submit at first poll, so a CQE never finds Init.
                    SingleProcessResult::InvalidState(msg) => {
                        panic!("single-shot slot {index}: {msg}")
                    }
                    SingleProcessResult::CancelledRecycling { id, bgid, len } => {
                        self.release_by_bgid(bgid, id, len);
                        slab.remove_raw(index);
                    }
                }
            }
            Event::PeerMessage { payload, data } => {
                // No slab entry — `index` is unused for peer messages.
                self.deliver_peer_message(payload, data);
            }
            Event::TypedMessage(msg) => {
                // No slab entry — we own the erased allocation and hand it off.
                self.route_msg(msg);
            }
            Event::ReplySignal { status } => {
                // `index` is the reply slot the peer named; nothing is owned.
                self.route_signal(index as u32, status);
            }
            Event::OsSignal { signo } => {
                // No slab entry — the signal number is the whole message.
                self.deliver_os_signal(signo);
            }
        }
    }

    pub(crate) fn with<R>(&self, f: impl FnOnce() -> R) -> R {
        IO_DRIVER.set(self, f)
    }

    /// Install every ring in `R` against this driver's io_uring instance,
    /// registering each spec's recycler into the cancel-fallback table.
    /// Must be called exactly once per worker thread, before any IO op that
    /// uses provided buffers is submitted.
    pub(crate) fn init_buf_rings<R: BufRingSet>(&self) {
        let ring_inner = unsafe { &*self.ring.get() };
        R::init_all(ring_inner.handle());
        R::register_fallbacks(self);
    }

    /// Register a set of pre-allocated buffers with the kernel for use with
    /// `*Fixed` opcodes. The caller is responsible for keeping the memory
    /// referenced by `iovecs` valid until the ring is dropped or
    /// [`unregister_fixed_buffers`](Self::unregister_fixed_buffers) is called.
    ///
    /// # Safety
    /// Each `iov_base`/`iov_len` must point to memory that stays valid for
    /// the registration's lifetime.
    pub(crate) unsafe fn register_fixed_buffers(
        &self,
        iovecs: &[libc::iovec],
    ) -> std::io::Result<()> {
        let ring_inner = unsafe { &*self.ring.get() };
        match &ring_inner.inner {
            RingBackend::Uring(ring) => unsafe { ring.submitter().register_buffers(iovecs) },
            // Nothing to tell: a simulated ring reads the same memory the
            // caller already owns, registered or not.
            #[cfg(feature = "simulation")]
            RingBackend::Fake(_) => Ok(()),
        }
    }

    /// Tell the kernel to drop its references to the previously-registered
    /// fixed buffer set. Safe to call without a prior registration.
    pub(crate) fn unregister_fixed_buffers(&self) -> std::io::Result<()> {
        let ring_inner = unsafe { &*self.ring.get() };
        match &ring_inner.inner {
            RingBackend::Uring(ring) => ring.submitter().unregister_buffers(),
            #[cfg(feature = "simulation")]
            RingBackend::Fake(_) => Ok(()),
        }
    }

    pub(crate) fn register_buf_ring(&self, bgid: u16, hooks: BufRingHooks) {
        let rings = unsafe { &mut *self.buf_rings.get() };
        let slot = &mut rings[bgid as usize];
        assert!(slot.is_none(), "two buffer rings share bgid {bgid}");
        *slot = Some(hooks);
    }

    fn buf_ring_hooks(&self, bgid: u16) -> &BufRingHooks {
        let rings = unsafe { &*self.buf_rings.get() };
        rings[bgid as usize]
            .as_ref()
            .unwrap_or_else(|| panic!("no buffer ring installed for bgid {bgid}"))
    }

    /// Give back `len` bytes of buffer `bid` to the ring identified by `bgid`. Used by
    /// cancel cleanup, which doesn't carry the spec type through the slab.
    pub(crate) fn release_by_bgid(&self, bgid: u16, bid: u16, len: u32) {
        (self.buf_ring_hooks(bgid).release)(bid, len);
    }

    /// Top every ring up from its reserve, right before the kernel gets to run.
    fn refill_buf_rings(&self) {
        let rings = unsafe { &*self.buf_rings.get() };
        for hooks in rings.iter().flatten() {
            (hooks.refill)();
        }
    }

    /// Number of multishot slab entries currently held by the driver.
    /// Diagnostic accessor, used by leak regression tests.
    pub fn multishot_ops_in_flight(&self) -> usize {
        let slab = unsafe { &*self.multishot_slab.get() };
        slab.len()
    }

    /// Ops whose owner is gone but whose terminal completion has not come
    /// back: the kernel may still touch the memory or the fd each one holds.
    pub(crate) fn cancelled_in_flight(&self) -> usize {
        let single = unsafe { &*self.slab.get() }
            .0
            .iter()
            .filter(|(_, op)| {
                matches!(
                    op,
                    SingleOpState::Cancelled { .. } | SingleOpState::CancelledOpen { .. }
                )
            })
            .count();
        let multi = unsafe { &*self.multishot_slab.get() }
            .0
            .iter()
            .filter(|(_, op)| {
                matches!(
                    op,
                    MultiOpState::Cancelled { .. } | MultiOpState::AcceptCancelled { .. }
                )
            })
            .count();
        single + multi
    }

    pub(crate) fn push_multishot_op(
        &self,
        entry: squeue::Entry,
        fd: i32,
        queue_size: usize,
    ) -> MultishotToken {
        self.push_buffered_multishot_op(entry, fd, queue_size, 0)
    }

    /// [`push_multishot_op`](Self::push_multishot_op) for an op that selects
    /// its buffers from ring `bgid`.
    pub(crate) fn push_buffered_multishot_op(
        &self,
        mut entry: squeue::Entry,
        fd: i32,
        queue_size: usize,
        bgid: u16,
    ) -> MultishotToken {
        let slab = unsafe { &mut *self.multishot_slab.get() };
        let ring_inner = unsafe { &mut *self.ring.get() };
        let token = slab.insert(MultiOpState::Init { fd, queue_size }, bgid);
        entry.set_user_data(UserData::multi(token.raw()).into_bits());
        ring_inner.add(&entry);
        token
    }

    pub(crate) fn push_anon_op(&self, entry: squeue::Entry) {
        let ring_inner = unsafe { &mut *self.ring.get() };
        ring_inner.add(&entry)
    }

    /// Attach the shared peer table to this driver. Called once at
    /// construction by [`RuntimeInner::with_peers`](crate::runtime::RuntimeInner::with_peers).
    pub(crate) fn attach_peers(&mut self, peers: Arc<PeerTable>) {
        self.peers = Some(peers);
    }

    /// Raw fd of the underlying io_uring, usable as a MSG_RING target from
    /// other threads (the fd table is shared process-wide).
    pub(crate) fn ring_fd(&self) -> RawFd {
        let ring = unsafe { &*self.ring.get() };
        match &ring.inner {
            RingBackend::Uring(ring) => ring.as_raw_fd(),
            #[cfg(feature = "simulation")]
            RingBackend::Fake(ring) => ring.ring_fd(),
        }
    }

    /// Publish our ring fd into the shared table, then rendezvous on the
    /// startup barrier. No-op when no peer table is attached (`main_thread`).
    pub(crate) fn publish_self(&self, thread_id: usize) {
        if let Some(peers) = &self.peers {
            peers.publish(thread_id, self.ring_fd());
        }
    }

    /// Post a MSG_RING to peer `thread_id`: looks up its ring fd in the shared
    /// table and pushes the op onto our own ring. The peer receives a
    /// [`PeerMessage`] carrying `payload` and `data` in its inbox.
    pub(crate) fn send_to_peer(&self, thread_id: usize, data: i32, payload: u64) {
        let peers = self
            .peers
            .as_ref()
            .expect("send_to_peer called outside a multi-threaded runtime");
        let fd = peers
            .slot(thread_id)
            .ring_fd()
            .expect("peer ring fd unpublished; the startup barrier guarantees it");
        self.push_msg_ring(fd, data, PeerUserData::message(payload).into_bits());
    }

    /// Wake reply slot `slot` on peer `thread_id` without allocating anything:
    /// the slot index travels in the `user_data` and `status` in the CQE `res`.
    ///
    /// The counterpart of [`send_erased_to_peer`](Self::send_erased_to_peer)
    /// for a reply that carries no payload — because the requester already
    /// holds it. Nothing is owned by the wire, so a wakeup aimed at a slot that
    /// no longer exists is simply dropped.
    pub(crate) fn send_signal_to_peer(&self, thread_id: usize, slot: u32, status: i32) {
        let peers = self
            .peers
            .as_ref()
            .expect("send_signal_to_peer called outside a multi-threaded runtime");
        let fd = peers
            .slot(thread_id)
            .ring_fd()
            .expect("peer ring fd unpublished; the startup barrier guarantees it");
        self.push_msg_ring(fd, status, UserData::reply_signal(slot as u64).into_bits());
    }

    /// Post a heap-allocated, type-erased message to peer `thread_id`. The
    /// strong reference held by `msg` passes to the wire: the pointer travels in
    /// the receiver's `user_data`, and the peer reclaims that reference in its
    /// message inbox. Whether it is the *last* reference depends on what the
    /// sender kept — see [`Message::erase`].
    ///
    /// # Safety
    /// Same contract as [`Message::erase`]: any clone of the original `Arc`
    /// still alive makes the payload shared with `thread_id`, which must be
    /// sound for its type.
    pub(crate) unsafe fn send_erased_to_peer(&self, thread_id: usize, msg: ErasedMessage) {
        let peers = self
            .peers
            .as_ref()
            .expect("send_msg_to_peer called outside a multi-threaded runtime");
        let fd = peers
            .slot(thread_id)
            .ring_fd()
            .expect("peer ring fd unpublished; the startup barrier guarantees it");
        self.push_msg_ring(fd, 0, MsgPtrUserData::for_msg(msg.into_raw()).into_bits());
    }

    /// Low-level MSG_RING: deliver a CQE on `target_ring_fd` carrying `data`
    /// and `peer_user_data`. Our own send completion is marked ignored.
    fn push_msg_ring(&self, target_ring_fd: RawFd, data: i32, peer_user_data: u64) {
        let entry = opcode::MsgRingData::new(Fd(target_ring_fd), data, peer_user_data, None)
            .build()
            .user_data(UserData::ignored_only().into_bits());
        self.push_anon_op(entry);
    }

    /// Ask every loop on this worker that watches the shutdown flag to stop.
    pub(crate) fn request_shutdown(&self) {
        self.shutting_down.replace(true);
    }

    /// Hand an OS signal to this worker's `Signals` stream, or apply the
    /// default when it has none: `SIGTERM` and `SIGINT` raise the shutdown
    /// flag, anything else is dropped. A worker that subscribes decides for
    /// itself, so the runtime does nothing behind its back.
    fn deliver_os_signal(&self, signo: i32) {
        let Some(signal) = Signal::from_number(signo) else {
            // The signal thread only forwards signals of the declared set.
            debug_assert!(false, "signal {signo} is not one slopio handles");
            return;
        };
        let inbox = unsafe { &mut *self.signal_inbox.get() };
        if inbox.subscribed {
            if !inbox.queue.contains(&signal) {
                inbox.queue.push_back(signal);
            }
            if let Some(waker) = inbox.waker.take() {
                waker.wake();
            }
        } else if signal.is_shutdown() {
            self.request_shutdown();
        }
    }

    /// A `Signals` stream was created on this worker.
    ///
    /// Panics if one already exists: each signal goes to one consumer, and two
    /// handlers each seeing half of them would be a silent bug.
    pub(crate) fn subscribe_signals(&self) {
        let inbox = unsafe { &mut *self.signal_inbox.get() };
        assert!(
            !inbox.subscribed,
            "a Signals stream already exists on this worker; it has a single consumer"
        );
        inbox.subscribed = true;
    }

    /// The `Signals` stream is gone. Signals it had not taken yet are
    /// dropped, and later ones get the runtime's default again.
    pub(crate) fn unsubscribe_signals(&self, parked: &mut bool) {
        let inbox = unsafe { &mut *self.signal_inbox.get() };
        unpark(&mut inbox.parked, &mut inbox.waker, parked);
        inbox.subscribed = false;
        inbox.queue.clear();
    }

    /// Poll for the next signal of this worker's `Signals` stream.
    pub(crate) fn poll_signal_inbox(
        &self,
        waker: &Waker,
        parked: &mut bool,
    ) -> std::task::Poll<Signal> {
        let inbox = unsafe { &mut *self.signal_inbox.get() };
        match inbox.queue.pop_front() {
            Some(signal) => {
                unpark(&mut inbox.parked, &mut inbox.waker, parked);
                std::task::Poll::Ready(signal)
            }
            None => {
                park(
                    &mut inbox.parked,
                    &mut inbox.waker,
                    parked,
                    waker,
                    "signal inbox",
                );
                std::task::Poll::Pending
            }
        }
    }

    /// Push an inbound peer message and wake any pending `recv_from_peer`.
    fn deliver_peer_message(&self, payload: u64, data: i32) {
        let inbox = unsafe { &mut *self.peer_inbox.get() };
        inbox.queue.push_back(PeerMessage { payload, data });
        if let Some(waker) = inbox.waker.take() {
            waker.wake();
        }
    }

    /// Poll for the next peer message. Returns `Ready` immediately if the
    /// inbox is non-empty; otherwise registers `waker` and returns `Pending`.
    ///
    /// `parked` is the calling future's own flag. Panics if another future is
    /// already parked: the inbox has a single consumer.
    pub(crate) fn poll_peer_inbox(
        &self,
        waker: &Waker,
        parked: &mut bool,
    ) -> std::task::Poll<PeerMessage> {
        let inbox = unsafe { &mut *self.peer_inbox.get() };
        match inbox.queue.pop_front() {
            Some(msg) => {
                unpark(&mut inbox.parked, &mut inbox.waker, parked);
                std::task::Poll::Ready(msg)
            }
            None => {
                park(
                    &mut inbox.parked,
                    &mut inbox.waker,
                    parked,
                    waker,
                    "peer inbox",
                );
                std::task::Poll::Pending
            }
        }
    }

    /// A `recv_from_peer` future is gone: free the inbox for the next consumer.
    pub(crate) fn leave_peer_inbox(&self, parked: &mut bool) {
        let inbox = unsafe { &mut *self.peer_inbox.get() };
        unpark(&mut inbox.parked, &mut inbox.waker, parked);
    }

    /// Route an inbound typed message. If it names an existing reply slot
    /// (`receiver.slab`), hand it to that slot and wake the awaiting future;
    /// otherwise fall back to the generic inbox drained by
    /// `recv_msg_from_peer`. A named-but-missing slot (the awaiter was
    /// dropped) also falls back rather than leaking silently.
    fn route_msg(&self, msg: ErasedMessage) {
        if let Some(slab_index) = msg.header().receiver.slab {
            let slab = unsafe { &mut *self.reply_slab.get() };
            if let Some(slot) = slab.get_mut(slab_index as usize) {
                match slot {
                    ReplySlot::Waiting(waker) => {
                        let waker = waker.take();
                        *slot = ReplySlot::Delivered(msg);
                        if let Some(waker) = waker {
                            waker.wake();
                        }
                    }
                    ReplySlot::Cancelled(Some(drop_glue)) => {
                        // The awaiter walked away and left this glue behind: free
                        // the late reply in its concrete type and release the
                        // slot, now safe to reuse.
                        let drop_glue = *drop_glue;
                        slab.remove(slab_index as usize);
                        drop_glue(msg);
                    }
                    ReplySlot::Cancelled(None) => {
                        // Signal-kind slot: no glue was stashed because a wakeup
                        // owns nothing, so this message cannot be freed here.
                        debug_assert!(false, "message delivered to a signal reply slot");
                        self.push_msg_inbox(msg);
                    }
                    ReplySlot::Delivered(_) | ReplySlot::Signalled(_) => {
                        debug_assert!(false, "second reply delivered to one slot");
                        self.push_msg_inbox(msg);
                    }
                }
                return;
            }
        }
        self.push_msg_inbox(msg);
    }

    /// Route an inbound pointer-free wakeup to the reply slot it names.
    ///
    /// There is no generic-inbox fallback, and there needs to be none: a wakeup
    /// carries no payload, so a slot that is gone (or was never reserved) leaves
    /// nothing to leak or misdeliver — dropping it is complete.
    fn route_signal(&self, slot: u32, status: i32) {
        let slab = unsafe { &mut *self.reply_slab.get() };
        let Some(entry) = slab.get_mut(slot as usize) else {
            return;
        };
        match entry {
            ReplySlot::Waiting(waker) => {
                let waker = waker.take();
                *entry = ReplySlot::Signalled(status);
                if let Some(waker) = waker {
                    waker.wake();
                }
            }
            ReplySlot::Cancelled(_) => {
                // The awaiter walked away; the slot was held only so its index
                // could not be reused while this wakeup was in flight. Nothing
                // is owned, so releasing it is all there is to do.
                slab.remove(slot as usize);
            }
            ReplySlot::Delivered(_) | ReplySlot::Signalled(_) => {
                debug_assert!(false, "second reply delivered to one slot");
            }
        }
    }

    /// Append a typed message to the generic inbox and wake any pending
    /// `recv_msg_from_peer`.
    fn push_msg_inbox(&self, msg: ErasedMessage) {
        let inbox = unsafe { &mut *self.msg_inbox.get() };
        inbox.queue.push_back(msg);
        if let Some(waker) = inbox.waker.take() {
            waker.wake();
        }
    }

    /// Reserve a reply slot for a request about to go out. The returned index
    /// is what the request carries in `sender.slab`; the peer echoes it back in
    /// the reply's `receiver.slab`.
    pub(crate) fn reserve_reply_slot(&self) -> u32 {
        let slab = unsafe { &mut *self.reply_slab.get() };
        let index = slab.insert(ReplySlot::Waiting(None));
        index.try_into().expect("reply slab index exceeds u32")
    }

    /// Poll a reserved reply slot: `Ready` once the peer's reply has landed
    /// (removing the slot), otherwise parks `waker` and returns `Pending`.
    pub(crate) fn poll_reply_slot(
        &self,
        index: u32,
        waker: &Waker,
    ) -> std::task::Poll<ErasedMessage> {
        let slab = unsafe { &mut *self.reply_slab.get() };
        match slab.get_mut(index as usize) {
            Some(ReplySlot::Delivered(_)) => {
                let ReplySlot::Delivered(msg) = slab.remove(index as usize) else {
                    unreachable!("slot was Delivered")
                };
                std::task::Poll::Ready(msg)
            }
            Some(slot @ ReplySlot::Waiting(_)) => {
                *slot = ReplySlot::Waiting(Some(waker.clone()));
                std::task::Poll::Pending
            }
            Some(ReplySlot::Signalled(_)) => {
                unreachable!("a signal answered a slot awaiting a message")
            }
            Some(ReplySlot::Cancelled(_)) => {
                unreachable!("polled a reply slot after its future was cancelled")
            }
            None => panic!("polled a reply slot that no longer exists"),
        }
    }

    /// Poll a reserved reply slot for a pointer-free wakeup: `Ready(status)`
    /// once the peer has signalled it (removing the slot), otherwise parks
    /// `waker` and returns `Pending`.
    ///
    /// The signal-kind counterpart of
    /// [`poll_reply_slot`](Self::poll_reply_slot). A slot is answered one way or
    /// the other for the whole of its life — which side it is on is fixed by the
    /// requester's choice of API — so a message landing here is a protocol
    /// error, and unlike the type cast it replaces, it is *caught* rather than
    /// silently reinterpreted.
    pub(crate) fn poll_reply_signal(&self, index: u32, waker: &Waker) -> std::task::Poll<i32> {
        let slab = unsafe { &mut *self.reply_slab.get() };
        match slab.get_mut(index as usize) {
            Some(ReplySlot::Signalled(_)) => {
                let ReplySlot::Signalled(status) = slab.remove(index as usize) else {
                    unreachable!("slot was Signalled")
                };
                std::task::Poll::Ready(status)
            }
            Some(slot @ ReplySlot::Waiting(_)) => {
                *slot = ReplySlot::Waiting(Some(waker.clone()));
                std::task::Poll::Pending
            }
            Some(ReplySlot::Delivered(_)) => {
                unreachable!("a message answered a slot awaiting a signal")
            }
            Some(ReplySlot::Cancelled(_)) => {
                unreachable!("polled a reply slot after its future was cancelled")
            }
            None => panic!("polled a reply slot that no longer exists"),
        }
    }

    /// Release a reply slot whose awaiting future was dropped.
    ///
    /// If a reply had already been delivered but never taken, free it now via
    /// `drop_glue` (which knows the concrete type) and remove the slot. If no
    /// reply has arrived yet, keep the slot reserved as `Cancelled`, stashing
    /// `drop_glue` so the eventual late reply is freed — and the slot released —
    /// in [`route_msg`](Self::route_msg). Holding the
    /// slot occupied until then stops its index from being reused while a reply
    /// is still in flight toward it.
    pub(crate) fn abandon_reply_slot(&self, index: u32, drop_glue: fn(ErasedMessage)) {
        let slab = unsafe { &mut *self.reply_slab.get() };
        match slab.get_mut(index as usize) {
            Some(ReplySlot::Delivered(_)) => {
                let ReplySlot::Delivered(msg) = slab.remove(index as usize) else {
                    unreachable!("slot was Delivered")
                };
                drop_glue(msg);
            }
            Some(slot @ ReplySlot::Waiting(_)) => {
                *slot = ReplySlot::Cancelled(Some(drop_glue));
            }
            Some(ReplySlot::Signalled(_)) => {
                // Nothing to free: a wakeup owns nothing.
                slab.remove(index as usize);
            }
            Some(ReplySlot::Cancelled(_)) => {
                debug_assert!(false, "reply slot abandoned twice");
            }
            None => {}
        }
    }

    /// Release a signal-kind reply slot whose awaiting future was dropped.
    ///
    /// The signal-kind counterpart of
    /// [`abandon_reply_slot`](Self::abandon_reply_slot), and simpler for the
    /// same reason throughout: a wakeup carries no allocation, so an already
    /// delivered one is discarded by releasing the slot, and no drop glue has to
    /// be stashed for a late one. The slot is still kept as `Cancelled` while a
    /// wakeup may be racing toward it, so its index cannot be reused and resolve
    /// somebody else's future.
    pub(crate) fn abandon_signal_slot(&self, index: u32) {
        let slab = unsafe { &mut *self.reply_slab.get() };
        match slab.get_mut(index as usize) {
            Some(ReplySlot::Signalled(_)) => {
                slab.remove(index as usize);
            }
            Some(slot @ ReplySlot::Waiting(_)) => {
                *slot = ReplySlot::Cancelled(None);
            }
            Some(ReplySlot::Delivered(_)) => {
                debug_assert!(false, "message parked in a signal reply slot");
            }
            Some(ReplySlot::Cancelled(_)) => {
                debug_assert!(false, "reply slot abandoned twice");
            }
            None => {}
        }
    }

    /// Poll for the next typed message. Returns `Ready` immediately if the
    /// inbox is non-empty; otherwise registers `waker` and returns `Pending`.
    ///
    /// `parked` is the calling future's own flag. Panics if another future is
    /// already parked: the inbox has a single consumer.
    pub(crate) fn poll_msg_inbox(
        &self,
        waker: &Waker,
        parked: &mut bool,
    ) -> std::task::Poll<ErasedMessage> {
        let inbox = unsafe { &mut *self.msg_inbox.get() };
        match inbox.queue.pop_front() {
            Some(msg) => {
                unpark(&mut inbox.parked, &mut inbox.waker, parked);
                std::task::Poll::Ready(msg)
            }
            None => {
                park(
                    &mut inbox.parked,
                    &mut inbox.waker,
                    parked,
                    waker,
                    "message inbox",
                );
                std::task::Poll::Pending
            }
        }
    }

    /// A `recv_msg_from_peer` future is gone: free the inbox for the next consumer.
    pub(crate) fn leave_msg_inbox(&self, parked: &mut bool) {
        let inbox = unsafe { &mut *self.msg_inbox.get() };
        unpark(&mut inbox.parked, &mut inbox.waker, parked);
    }

    pub(crate) fn push_op(&self, entry: squeue::Entry) -> OneshotToken {
        self.push_buffered_op(entry, 0)
    }

    /// [`push_op`](Self::push_op) for an op that selects its buffer from ring `bgid`.
    pub(crate) fn push_buffered_op(&self, mut entry: squeue::Entry, bgid: u16) -> OneshotToken {
        let slab = unsafe { &mut *self.slab.get() };
        let ring_inner = unsafe { &mut *self.ring.get() };
        let token = slab.insert(SingleOpState::Init, bgid);
        entry.set_user_data(UserData::single(token.raw()).into_bits());
        ring_inner.add(&entry);
        token
    }

    /// [`push_op`](Self::push_op) for an op on a descriptor the runtime does
    /// not vouch for, because the caller named it: the entry of an `Op`, a
    /// pidfd. `EBADF` is then an answer about the request and reaches the
    /// future as an error; for every other op it means a descriptor was
    /// closed under an op, and the driver panics.
    pub(crate) fn push_caller_fd_op(&self, mut entry: squeue::Entry) -> OneshotToken {
        let slab = unsafe { &mut *self.slab.get() };
        let ring_inner = unsafe { &mut *self.ring.get() };
        let token = slab.insert(SingleOpState::Init, 0).caller_fd();
        entry.set_user_data(UserData::single(token.raw()).into_bits());
        ring_inner.add(&entry);
        token
    }

    pub(crate) fn push_wakeup_timeout(&self, duration: Duration) {
        let ring_inner = unsafe { &mut *self.ring.get() };
        ring_inner.wakeup_timeout = Timespec::from(duration);
        // The SQ thread may read the sqe after the next push overwrote the timespec: the enter waits instead.
        if ring_inner.is_sqpoll() {
            ring_inner.timed_wait = true;
            return;
        }
        let entry = io_uring::opcode::Timeout::new(&ring_inner.wakeup_timeout)
            .count(1)
            .build()
            .user_data(UserData::ignored_only().into_bits());
        // The simulated ring is handed the duration rather than left to read it
        // back out of the sqe: in one process that is an integer-to-pointer
        // round trip with no exposed provenance, which Miri rejects. A real
        // ring reads the timespec across a syscall boundary and is unaffected.
        #[cfg(feature = "simulation")]
        ring_inner.note_wakeup_timeout(duration);
        ring_inner.add(&entry);
    }

    fn poll_op_multishot(
        &self,
        token: &MultishotToken,
        waker: &Waker,
        poller_queue: &mut MultiOpQueue,
    ) -> MultiPollResult {
        let slab = unsafe { &mut *self.multishot_slab.get() };
        let multishot_op = unsafe { slab.get_unchecked_mut(token) };
        match multishot_op {
            MultiOpState::Init { .. } => {
                multishot_op.transition_init_to_sent(waker);
                MultiPollResult::Pending
            }
            MultiOpState::Sent {
                queue: provision,
                waker: existant_waker,
                last_cqe,
                ..
            } => {
                if provision.has_content() {
                    std::mem::swap(poller_queue, provision);
                    MultiPollResult::Ready
                } else if *last_cqe {
                    // Ended on its own (EOF, error) and fully drained: no CQE will
                    // ever wake this waker, so the consumer must re-arm or stop.
                    multishot_op.transition_to_paused();
                    MultiPollResult::NeedsResubmit
                } else {
                    existant_waker.clone_from(waker);
                    MultiPollResult::Pending
                }
            }
            MultiOpState::TringToPause {
                waker: existant_waker,
                queue: provision,
                ..
            } => {
                if provision.has_content() {
                    std::mem::swap(poller_queue, provision);
                    MultiPollResult::Ready
                } else {
                    existant_waker.clone_from(waker);
                    MultiPollResult::Pending
                }
            }
            MultiOpState::Paused { queue, .. } => {
                std::mem::swap(poller_queue, queue);
                MultiPollResult::NeedsResubmit
            }
            MultiOpState::Cancelled { .. } => MultiPollResult::Pending,
            MultiOpState::AcceptCancelled { .. } => MultiPollResult::Pending,
        }
    }

    /// Polls the op in `slot`, emptied once it is Ready: a finished op cannot be polled again.
    pub(crate) fn poll_op(
        &self,
        slot: &mut Option<OneshotToken>,
        waker: &Waker,
    ) -> std::task::Poll<OpMetadata> {
        let token = slot.as_ref().expect("op polled after completion");
        let slab = unsafe { &mut *self.slab.get() };
        let entry = unsafe { slab.get_unchecked_mut(token) };
        let mut to_delete = None;
        let res = match entry {
            SingleOpState::Init => {
                *entry = SingleOpState::Sent(waker.clone());
                std::task::Poll::Pending
            }
            SingleOpState::Sent(existing) => {
                existing.clone_from(waker);
                std::task::Poll::Pending
            }
            SingleOpState::Notif {
                waker: existing, ..
            } => {
                existing.clone_from(waker);
                std::task::Poll::Pending
            }
            SingleOpState::Ended(e) => {
                to_delete = slot.take();
                std::task::Poll::Ready(*e)
            }
            _ => {
                unreachable!("this should never get polled")
            }
        };
        if let Some(token) = to_delete {
            slab.remove(&token);
        }
        res
    }

    /// Completions the kernel holds back until the next enter, or already in the CQ.
    pub(crate) fn has_deferred_completions(&self) -> bool {
        let ring = unsafe { &mut *self.ring.get() };
        match &mut ring.inner {
            RingBackend::Uring(ring) => {
                ring.submission().taskrun() || !ring.completion().is_empty()
            }
            #[cfg(feature = "simulation")]
            RingBackend::Fake(_) => false,
        }
    }

    pub(crate) fn has_pending_sqes(&self) -> bool {
        let ring = unsafe { &*self.ring.get() };
        ring.pending > 0 || !unsafe { &*self.pending_closes.get() }.is_empty()
    }

    pub(crate) fn submit(&self) {
        self.refill_buf_rings();
        self.flush_pending_closes();
        let ring = unsafe { &mut *self.ring.get() };
        ring.pending = 0;
        match &mut ring.inner {
            RingBackend::Uring(_) => self.enter_uring(0, false),
            #[cfg(feature = "simulation")]
            RingBackend::Fake(ring) => ring.submit(),
        }
    }

    pub(crate) fn submit_and_wait(&self) {
        self.refill_buf_rings();
        self.flush_pending_closes();
        let ring = unsafe { &mut *self.ring.get() };
        ring.pending = 0;
        let timed = std::mem::take(&mut ring.timed_wait);
        match &mut ring.inner {
            RingBackend::Uring(_) => self.enter_uring(1, timed),
            #[cfg(feature = "simulation")]
            RingBackend::Fake(ring) => ring.submit_and_wait(),
        }
    }

    /// Under SQPOLL, waits until the SQ thread has read every submitted SQE:
    /// once the ring is dropped, those it has not read are lost.
    pub(crate) fn wait_sq_drained(&self) {
        let ring = unsafe { &mut *self.ring.get() };
        if let RingBackend::Uring(uring) = &mut ring.inner
            && uring.params().is_setup_sqpoll()
        {
            while !uring.submission().is_empty() {
                // Wakes the SQ thread if it fell asleep.
                let _ = uring.submit();
                std::thread::yield_now();
            }
        }
    }

    /// Enters until the kernel has every SQE, overflow included. Runs at the
    /// scheduler's safe points only, so it may process completions.
    fn enter_uring(&self, mut want: usize, timed: bool) {
        loop {
            let ring = unsafe { &mut *self.ring.get() };
            let RingBackend::Uring(uring) = &mut ring.inner else {
                unreachable!()
            };
            let timeout = timed.then_some(&ring.wakeup_timeout);
            match Ring::enter_once(uring, &mut ring.overflow, want, timeout) {
                Ok(true) => {}
                Ok(false) => {
                    // Completions processed below may have queued more, all submitted now.
                    ring.pending = 0;
                    return;
                }
                // Transient (CQ overflow, request allocation): the drained CQEs are the events to wake on.
                Err(Busy) => {
                    want = 0;
                    self.drain_completions();
                }
            }
        }
    }

    pub(crate) fn process_completion_queue(&self) {
        self.drain_completions();
        let cancels = unsafe { &mut *self.pending_pause_cancels.get() };
        for raw in cancels.drain(..) {
            self.send_multiop_cancel_event(raw);
        }
    }

    fn drain_completions(&self) {
        let ring = unsafe { &mut *self.ring.get() };
        match &mut ring.inner {
            RingBackend::Uring(ring) => {
                for c_event in ring.completion() {
                    let decoded = CompletionEvent::from_parts(
                        c_event.user_data(),
                        c_event.result(),
                        c_event.flags(),
                    );
                    if let Some(completion_event) = decoded {
                        self.process_cqe(completion_event);
                    }
                }
            }
            #[cfg(feature = "simulation")]
            RingBackend::Fake(ring) => {
                while let Some(c_event) = ring.pop_completion() {
                    let decoded = CompletionEvent::from_parts(
                        c_event.user_data,
                        c_event.result,
                        c_event.flags,
                    );
                    if let Some(completion_event) = decoded {
                        self.process_cqe(completion_event);
                    }
                }
            }
        }
    }

    /// Cancel a single-shot operation, transferring ownership of `keepalive`
    /// to the driver. The kernel may still be reading from memory referenced
    /// by the in-flight SQE; `keepalive` is dropped only when the cancelled
    /// op's CQE arrives.
    pub(crate) fn cancel_single_op_keep(
        &self,
        token: OneshotToken,
        bgid: Option<u16>,
        keepalive: Option<Box<dyn std::any::Any>>,
        parked_fd: Option<ParkedFd>,
    ) {
        let slab = unsafe { &mut *self.slab.get() };
        // The CQE beat the drop: nothing to cancel, but a buffer it delivered must go back.
        if let Some(SingleOpState::Ended(meta)) = slab.get_mut(&token) {
            let meta = *meta;
            slab.remove(&token);
            if let (Some(bgid), Some(bid)) = (bgid, io_uring::cqueue::buffer_select(meta.flags)) {
                self.release_by_bgid(bgid, bid, meta.result.max(0) as u32);
            }
            return;
        }
        self.send_singleop_cancel_event(&token);
        *slab.get_mut(&token).unwrap() = SingleOpState::Cancelled {
            bgid,
            keepalive: keepalive.map(CancelKeepalive),
            parked_fd,
        };
    }

    /// Submit an op nobody awaits: its CQE only releases `keepalive` and
    /// `parked_fd`. Holding the fd ref until then is what orders it before the
    /// close, which a later SQE could not: the kernel may run this one in its
    /// worker threads (`SHUTDOWN` always goes there), after a close queued
    /// behind it, and on an fd number reused by then.
    pub(crate) fn push_detached_op(
        &self,
        entry: squeue::Entry,
        keepalive: Option<Box<dyn std::any::Any>>,
        parked_fd: ParkedFd,
    ) {
        let token = self.push_op(entry);
        let slab = unsafe { &mut *self.slab.get() };
        *slab.get_mut(&token).unwrap() = SingleOpState::Cancelled {
            bgid: None,
            keepalive: keepalive.map(CancelKeepalive),
            parked_fd: Some(parked_fd),
        };
    }

    /// Cancel an op whose successful result is a new file of kind `new`
    /// (`openat`, `socket`): one that lands after the drop is closed instead
    /// of leaked.
    pub(crate) fn cancel_file_producing_op(
        &self,
        token: OneshotToken,
        new: NewFile,
        keepalive: Option<Box<dyn std::any::Any>>,
    ) {
        let slab = unsafe { &mut *self.slab.get() };
        if let Some(SingleOpState::Ended(meta)) = slab.get_mut(&token) {
            let result = meta.result;
            slab.remove(&token);
            if result >= 0 {
                self.close(ClosingHandle::new(new, result as u32));
            }
            return;
        }
        self.send_singleop_cancel_event(&token);
        *slab.get_mut(&token).unwrap() = SingleOpState::CancelledOpen {
            new,
            keepalive: keepalive.map(CancelKeepalive),
        };
    }

    /// Submit an async cancel SQE for `token`.
    fn send_singleop_cancel_event(&self, token: &OneshotToken) {
        let raw = token.raw();
        let ring_inner = unsafe { &mut *self.ring.get() };
        let cancel_op = opcode::AsyncCancel::new(raw)
            .build()
            .user_data(UserData::cancel_echo(raw).into_bits());
        ring_inner.add(&cancel_op);
    }

    /// Queue a fire-and-forget close of an fd or a slot, flushed at the next
    /// submit.
    pub(crate) fn close(&self, handle: ClosingHandle) {
        unsafe { (*self.pending_closes.get()).push(handle) };
    }

    /// Turn queued closes into `IORING_OP_CLOSE` SQEs with ignored CQEs.
    fn flush_pending_closes(&self) {
        let pending = unsafe { &mut *self.pending_closes.get() };
        if pending.is_empty() {
            return;
        }
        let ring = unsafe { &mut *self.ring.get() };
        for handle in pending.drain(..) {
            let entry = handle
                .close_entry()
                .user_data(UserData::ignored_only().into_bits());
            ring.add(&entry);
        }
    }

    /// Cancel a multishot op, transferring ownership of `keepalive` to the
    /// driver. The kernel may still write to memory referenced by the op
    /// (e.g. a UDP recvmsg's msghdr) until the cancelled CQE arrives;
    /// `keepalive` is dropped only at that point.
    pub(crate) fn cancel_multishot_op_keep(
        &self,
        token: MultishotToken,
        bgid: u16,
        keepalive: Option<Box<dyn std::any::Any>>,
        parked_fd: Option<ParkedFd>,
    ) {
        let slab = unsafe { &mut *self.multishot_slab.get() };
        let Some(entry) = slab.get_mut(&token) else {
            return;
        };

        // If the kernel op already terminated, no CQE will ever arrive for
        // this token again: an `AsyncCancel` would complete with -ENOENT on
        // its own (suppressed) user_data, and a `Cancelled` entry would wait
        // forever — leaking the slab slot and the keepalive on every
        // peer-closed connection. Reap directly instead, mirroring the
        // oneshot `Ended` fast path. This covers `Sent` after a terminal CQE
        // (EOF/error) and `Paused` (pausing works by cancelling, so a paused
        // op is already fully stopped in the kernel).
        if matches!(
            entry,
            MultiOpState::Sent { last_cqe: true, .. } | MultiOpState::Paused { .. }
        ) {
            let old = slab.remove(&token);
            self.recycle_multiop_queue(old, bgid);
            return;
        }

        // Already cancelled: replacing the entry would reset its completion
        // flags and orphan it.
        if matches!(
            entry,
            MultiOpState::Cancelled { .. } | MultiOpState::AcceptCancelled { .. }
        ) {
            return;
        }

        // A pause already has a cancel SQE in flight; don't submit a second.
        let pause_cancel_in_flight = matches!(entry, MultiOpState::TringToPause { .. });

        // Recycle kernel buffers from the old state's queue before dropping it.
        let old = std::mem::replace(
            entry,
            MultiOpState::Cancelled {
                bgid,
                last_cqe: false,
                keepalive: keepalive.map(CancelKeepalive),
                parked_fd,
            },
        );
        self.recycle_multiop_queue(old, bgid);
        if !pause_cancel_in_flight {
            self.send_multiop_cancel_event(UserData::multi(token.raw()).into_bits());
        }
    }

    /// Cancel a multishot accept. The driver transitions the slab entry to
    /// `AcceptCancelled`, closes any already-accepted fds still queued from
    /// before cancel, and submits the cancel SQE. Subsequent accept CQEs
    /// arriving during the cancel window have their fds closed in
    /// `process_multi`'s `AcceptCancelled` arm.
    pub(crate) fn cancel_multishot_op_accept(
        &self,
        token: MultishotToken,
        parked_fd: Option<ParkedFd>,
    ) {
        let slab = unsafe { &mut *self.multishot_slab.get() };
        let Some(entry) = slab.get_mut(&token) else {
            return;
        };

        // Same terminal-op fast path as `cancel_multishot_op_keep`: no CQE
        // will arrive for an already-terminated op, so reap directly.
        if matches!(
            entry,
            MultiOpState::Sent { last_cqe: true, .. } | MultiOpState::Paused { .. }
        ) {
            let old = slab.remove(&token);
            self.close_queued_fds(old);
            return;
        }

        if matches!(
            entry,
            MultiOpState::Cancelled { .. } | MultiOpState::AcceptCancelled { .. }
        ) {
            return;
        }

        let pause_cancel_in_flight = matches!(entry, MultiOpState::TringToPause { .. });

        let old = std::mem::replace(
            entry,
            MultiOpState::AcceptCancelled {
                last_cqe: false,
                parked_fd,
            },
        );
        // Close any fds the kernel queued before we cancelled.
        self.close_queued_fds(old);
        if !pause_cancel_in_flight {
            self.send_multiop_cancel_event(UserData::multi(token.raw()).into_bits());
        }
    }

    fn close_queued_fds(&self, state: MultiOpState) {
        let mut queue = match state {
            MultiOpState::Sent { queue, .. }
            | MultiOpState::TringToPause { queue, .. }
            | MultiOpState::Paused { queue, .. } => queue,
            _ => return,
        };
        while let Some(event) = queue.pop() {
            if event.result >= 0 {
                self.close(ClosingHandle::Fd(event.result));
            }
        }
    }

    fn recycle_multiop_queue(&self, state: MultiOpState, bgid: u16) {
        let mut queue = match state {
            MultiOpState::Sent { queue, .. }
            | MultiOpState::TringToPause { queue, .. }
            | MultiOpState::Paused { queue, .. } => queue,
            _ => return,
        };
        while let Some(event) = queue.pop() {
            // The flag alone says a buffer was consumed, whatever the result.
            if let Some(buffer_id) = io_uring::cqueue::buffer_select(event.flags) {
                self.release_by_bgid(bgid, buffer_id, event.result.max(0) as u32);
            }
        }
    }

    pub(crate) fn send_multiop_cancel_event(&self, raw: u64) {
        let ring_inner = unsafe { &mut *self.ring.get() };
        let cancel_op = opcode::AsyncCancel::new(raw)
            .build()
            .user_data(UserData::cancel_echo(raw).into_bits());
        ring_inner.add(&cancel_op);
    }

    /// Stop a multishot op at its consumer's request, keeping what it read:
    /// the pause's cancel, without a queue having filled. Completions queue
    /// until the terminal one, which leaves the op `Paused` for the consumer
    /// to drain and not re-arm.
    pub(crate) fn stop_multishot(&self, token: &MultishotToken) {
        let slab = unsafe { &mut *self.multishot_slab.get() };
        let Some(op) = slab.get_mut(token) else {
            return;
        };
        // Ended on its own, pausing or paused: the kernel op is over, or a cancel is on its way.
        if !matches!(
            op,
            MultiOpState::Sent {
                last_cqe: false,
                ..
            }
        ) {
            return;
        }
        op.transition_to_trying_to_pause();
        // Called from a task, not from the CQ loop: the ring is free.
        self.send_multiop_cancel_event(UserData::multi(token.raw()).into_bits());
    }

    pub(crate) fn resubmit_multishot(
        &self,
        token: &MultishotToken,
        mut entry: squeue::Entry,
        waker: &Waker,
    ) -> bool {
        let slab = unsafe { &mut *self.multishot_slab.get() };
        let op = match slab.get_mut(token) {
            Some(op) => op,
            None => return false,
        };

        if !matches!(op, MultiOpState::Paused { .. }) {
            return false;
        }

        op.transition_paused_to_sent(waker);

        entry = entry.user_data(UserData::multi(token.raw()).into_bits());

        let ring = unsafe { &mut *self.ring.get() };
        ring.add(&entry);

        true
    }
}

#[derive(Debug, Clone, Copy)]
pub struct OpMetadata {
    pub result: i32,
    #[allow(dead_code)]
    pub flags: u32,
    /// Where the completion's bytes start in its provided buffer.
    pub buf_offset: u32,
}

struct CancelKeepalive(#[allow(dead_code)] Box<dyn std::any::Any>);

impl std::fmt::Debug for CancelKeepalive {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CancelKeepalive(..)")
    }
}

/// A parked fd owner, held by a cancelled op until its terminal CQE so the
/// close posts only after the kernel is done with the fd.
#[derive(Debug)]
pub(crate) enum ParkedFd {
    #[allow(dead_code)]
    Socket(Rc<operations::sockets::SocketInner>),
    /// A file or pipe.
    #[allow(dead_code)]
    File(Rc<operations::fd::FdInner>),
}

/// Park the one consumer of an inbox, or refresh its waker.
fn park(
    inbox_parked: &mut bool,
    inbox_waker: &mut Option<Waker>,
    parked: &mut bool,
    waker: &Waker,
    inbox: &str,
) {
    if !*parked {
        assert!(
            !*inbox_parked,
            "two futures await the {inbox} at once; it has a single consumer"
        );
        *inbox_parked = true;
        *parked = true;
    }
    match inbox_waker {
        Some(w) if w.will_wake(waker) => {}
        _ => *inbox_waker = Some(waker.clone()),
    }
}

/// The inbox's consumer took a message or went away.
fn unpark(inbox_parked: &mut bool, inbox_waker: &mut Option<Waker>, parked: &mut bool) {
    if std::mem::take(parked) {
        *inbox_parked = false;
        *inbox_waker = None;
    }
}

/// Close an owned fd or slot: through the ring inside the runtime. Outside it,
/// an fd is closed synchronously and a slot needs nothing: it lived in a ring's
/// table, and that ring is gone.
pub(crate) fn close_handle(handle: ClosingHandle) {
    IO_DRIVER.try_with(|driver| match driver {
        Some(d) => d.close(handle),
        None => handle.close_without_ring(),
    });
}

/// What an op's non-negative result is, when it creates a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NewFile {
    /// An fd in the process's fd table.
    Fd,
    /// An index in the ring's registered file table, picked by the kernel
    /// (`IORING_FILE_INDEX_ALLOC`).
    Slot,
}

/// A file the runtime is closing: an fd, or a slot in this thread's ring's
/// registered file table. Built only to be closed. The two share a number
/// space, and closing one as the other closes an unrelated file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClosingHandle {
    Fd(RawFd),
    Slot(u32),
}

impl ClosingHandle {
    /// The file numbered `n` that an op of kind `new` created.
    pub(crate) fn new(new: NewFile, n: u32) -> Self {
        match new {
            NewFile::Fd => Self::Fd(n as RawFd),
            NewFile::Slot => Self::Slot(n),
        }
    }

    fn close_entry(self) -> squeue::Entry {
        match self {
            Self::Fd(fd) => opcode::Close::new(io_uring::types::Fd(fd)).build(),
            Self::Slot(slot) => opcode::Close::new(io_uring::types::Fixed(slot)).build(),
        }
    }

    /// The close when no ring is left to run it.
    fn close_without_ring(self) {
        match self {
            Self::Fd(fd) => sys::close(fd),
            // The table went with its ring.
            Self::Slot(_) => {}
        }
    }
}

#[derive(Debug)]
enum SingleOpState {
    Init,
    Sent(Waker),
    /// Zero-copy send: the completion CQE arrived with `IORING_CQE_F_MORE`
    /// set, so the byte count is known but the kernel may still be reading
    /// the buffer. We stash the result and wait for the `IORING_CQE_F_NOTIF`
    /// notification before waking — only then is the buffer safe to release.
    Notif {
        result: i32,
        waker: Waker,
    },
    Ended(OpMetadata),
    /// Slot for a non-terminal op in a link chain. The `u64` is the slab
    /// id of the next link, so a cancel walker can traverse the chain and
    /// reap slab entries. No waker — the result is dropped on completion.
    LinkedSent(u64),
    /// The operation was cancelled. `bgid` is set when the op used provided
    /// buffers so a late-arriving completion can recycle the buffer.
    /// `keepalive` owns memory the kernel may still be reading; `parked_fd`
    /// holds the fd open when the op was its last owner. Both dropped when
    /// the cancelled op's CQE arrives.
    Cancelled {
        bgid: Option<u16>,
        #[allow(dead_code)]
        keepalive: Option<CancelKeepalive>,
        #[allow(dead_code)]
        parked_fd: Option<ParkedFd>,
    },
    /// A cancelled op whose success result is a file with no owner left.
    CancelledOpen {
        new: NewFile,
        #[allow(dead_code)]
        keepalive: Option<CancelKeepalive>,
    },
}

/// Type-safe slab for single-shot operations, keyed by `OneshotToken`.
struct OneshotSlab(Slab<SingleOpState>);

impl Default for OneshotSlab {
    fn default() -> Self {
        Self(Slab::new())
    }
}

impl OneshotSlab {
    fn insert(&mut self, val: SingleOpState, ring: u16) -> OneshotToken {
        OneshotToken(UserData::token(self.0.insert(val) as u64, ring))
    }

    fn get_mut(&mut self, token: &OneshotToken) -> Option<&mut SingleOpState> {
        self.0.get_mut(token.index())
    }

    /// # Safety
    /// The token must refer to an occupied slot.
    unsafe fn get_unchecked_mut(&mut self, token: &OneshotToken) -> &mut SingleOpState {
        unsafe { self.0.get_unchecked_mut(token.index()) }
    }

    fn remove(&mut self, token: &OneshotToken) -> SingleOpState {
        self.0.remove(token.index())
    }

    /// Access by raw index from a CQE user_data.
    unsafe fn get_unchecked_mut_raw(&mut self, index: usize) -> &mut SingleOpState {
        unsafe { self.0.get_unchecked_mut(index) }
    }

    fn remove_raw(&mut self, index: usize) -> SingleOpState {
        self.0.remove(index)
    }
}

/// Type-safe slab for multishot operations, keyed by `MultishotToken`.
struct MultishotSlab(Slab<MultiOpState>);

impl Default for MultishotSlab {
    fn default() -> Self {
        Self(Slab::new())
    }
}

impl MultishotSlab {
    fn insert(&mut self, val: MultiOpState, ring: u16) -> MultishotToken {
        MultishotToken(UserData::token(self.0.insert(val) as u64, ring))
    }

    fn len(&self) -> usize {
        self.0.len()
    }

    fn get_mut(&mut self, token: &MultishotToken) -> Option<&mut MultiOpState> {
        self.0.get_mut(token.index())
    }

    /// # Safety
    /// The token must refer to an occupied slot.
    unsafe fn get_unchecked_mut(&mut self, token: &MultishotToken) -> &mut MultiOpState {
        unsafe { self.0.get_unchecked_mut(token.index()) }
    }

    fn remove(&mut self, token: &MultishotToken) -> MultiOpState {
        self.0.remove(token.index())
    }

    /// Access by raw index from a CQE user_data.
    unsafe fn get_unchecked_mut_raw(&mut self, index: usize) -> &mut MultiOpState {
        unsafe { self.0.get_unchecked_mut(index) }
    }

    fn remove_raw(&mut self, index: usize) -> MultiOpState {
        self.0.remove(index)
    }
}

/// The kernel refused an enter until its completion queue is drained.
struct Busy;

struct Ring {
    inner: RingBackend,
    /// SQEs queued while the submission queue was full, submitted in order at the next enter.
    overflow: VecDeque<squeue::Entry>,
    pending: u32,
    wakeup_timeout: Timespec,
    /// SQPOLL only: the next wait is bounded by `wakeup_timeout`, passed to the enter.
    timed_wait: bool,
}

/// Where submissions go and completions come from.
///
/// An enum rather than a type parameter on purpose: the set is closed — a real
/// io_uring and a simulated one — and the driver is reached through a scoped
/// thread-local of concrete type, which a type parameter would force onto every
/// operation future and all 82 of the driver's call sites. The cost is one
/// perfectly-predicted branch per submission.
enum RingBackend {
    Uring(IoUring),
    #[cfg(feature = "simulation")]
    Fake(FakeRing),
}

/// What a provided-buffer ring needs in order to install itself.
///
/// Registration is the only step involving the kernel — the mapping and its
/// buffers are ordinary memory either way. The simulated arm carries the ring's
/// handle instead, because something then has to play the consumer, and it
/// reaches the buffers by group id rather than by type.
#[derive(Clone, Copy)]
pub enum RingHandle<'a> {
    Uring(&'a IoUring),
    #[cfg(feature = "simulation")]
    Simulated(&'a FakeRingHandle),
}

impl Ring {
    /// Queue one SQE, submitting first if there is no room for it.
    ///
    /// The submission queue is a fixed 4096 entries, and [`block_on`] polls
    /// every runnable task before it flushes — the pass budget is
    /// `tasks.len()`. So the SQEs one pass produces are bounded by how many
    /// tasks are runnable and by nothing else, while the queue that has to hold
    /// them is not. Past 4096, `push` returns `PushError`, which this used to
    /// unwrap: a panic on a worker thread, and since `thread_per_core_with`
    /// unwraps the join, one full queue took the whole process down.
    ///
    /// Measured with ~10 000 IO-issuing tasks per worker, where it fired on
    /// roughly one run in eight — it needs enough of them to wake in the *same*
    /// pass, which is why it is intermittent rather than a hard ceiling.
    /// Anything that wakes tasks in bulk, a timer store handing back a whole
    /// bucket at once for instance, makes it likelier.
    ///
    /// [`block_on`]: crate::runtime::RuntimeInner::block_on
    ///
    /// Past 4096 the entry waits in `overflow` for the next enter: never a
    /// syscall mid-pass, and the common path pays one emptiness check.
    ///
    /// Passes the next timeout's duration to the simulated ring, which cannot
    /// soundly read it from the sqe. A no-op on a real one.
    #[cfg(feature = "simulation")]
    fn note_wakeup_timeout(&mut self, duration: Duration) {
        if let RingBackend::Fake(ring) = &mut self.inner {
            ring.note_wakeup_timeout(duration);
        }
    }

    pub(crate) fn add(&mut self, entry: &squeue::Entry) {
        match &mut self.inner {
            RingBackend::Uring(ring) => {
                // SAFETY: the caller's contract for `add` is the caller's
                // contract for `push` — the entry's buffers outlive the op.
                // Behind any overflowed entry, so submission order is kept.
                if !self.overflow.is_empty() || unsafe { ring.submission().push(entry) }.is_err() {
                    self.overflow.push_back(entry.clone());
                }
            }
            #[cfg(feature = "simulation")]
            RingBackend::Fake(ring) => ring.add(entry),
        }
        self.pending += 1;
    }

    /// One enter: moves overflowed SQEs into the queue, submits, and reports
    /// whether any SQE is still left on our side.
    fn enter_once(
        ring: &mut IoUring,
        overflow: &mut VecDeque<squeue::Entry>,
        want: usize,
        timeout: Option<&Timespec>,
    ) -> Result<bool, Busy> {
        {
            let mut sq = ring.submission();
            while let Some(entry) = overflow.front() {
                // SAFETY: `add`'s contract, carried by the entry since it was queued.
                if unsafe { sq.push(entry) }.is_err() {
                    break;
                }
                overflow.pop_front();
            }
        }
        // Sleep only once the kernel holds everything.
        let want = if overflow.is_empty() { want } else { 0 };
        let entered = match timeout {
            Some(ts) if want > 0 => ring
                .submitter()
                .submit_with_args(want, &SubmitArgs::new().timespec(ts)),
            _ => ring.submit_and_wait(want),
        };
        match entered {
            // Possibly partial: the kernel ran short of requests.
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) if e.raw_os_error() == Some(libc::ETIME) => {}
            Err(e) if matches!(e.raw_os_error(), Some(libc::EAGAIN | libc::EBUSY)) => {
                return Err(Busy);
            }
            Err(e) => panic!("io_uring submit failed: {e:?}"),
        }
        // The SQ thread drains the queue on its own: only our overflow is still ours to hand over.
        if ring.params().is_setup_sqpoll() {
            if !overflow.is_empty() {
                // Best effort: an interrupted wait just spins one more enter.
                let _ = ring.submitter().squeue_wait();
            }
            return Ok(!overflow.is_empty());
        }
        Ok(!overflow.is_empty() || !ring.submission().is_empty())
    }

    fn handle(&self) -> RingHandle<'_> {
        match &self.inner {
            RingBackend::Uring(ring) => RingHandle::Uring(ring),
            #[cfg(feature = "simulation")]
            RingBackend::Fake(fake) => RingHandle::Simulated(fake.handle()),
        }
    }
}

#[cfg(test)]
mod ring_tests {
    use super::*;

    /// Pushing past the submission queue's capacity parks the rest, in order,
    /// for the next enter instead of entering the kernel mid-pass.
    #[test]
    fn a_full_submission_queue_overflows_to_the_next_enter() {
        let mut ring = Ring::default();

        // Nops: no fd, no buffer, so nothing has to outlive the call and the
        // `add` safety contract is trivially met.
        for i in 0..5_000 {
            ring.add(&opcode::Nop::new().build().user_data(i));
        }
        assert_eq!(ring.overflow.len(), 5_000 - 4096);

        let RingBackend::Uring(uring) = &mut ring.inner else {
            unreachable!()
        };
        while Ring::enter_once(uring, &mut ring.overflow, 0, None)
            .ok()
            .expect("nops never busy")
        {}
        let order: Vec<u64> = uring.completion().map(|cqe| cqe.user_data()).collect();
        assert_eq!(order, (0..5_000).collect::<Vec<_>>());
    }

    /// The ring is registered for NAPI busy polling with what was asked:
    /// unregistering hands back the settings in force.
    #[test]
    fn napi_options_reach_the_kernel() {
        let mut ring = Ring::new(
            RingOptions {
                napi_busy_poll: Some(std::time::Duration::from_micros(50)),
                napi_prefer_busy_poll: true,
                ..RingOptions::default()
            },
            None,
        );
        let RingBackend::Uring(uring) = &mut ring.inner else {
            unreachable!()
        };
        let mut napi = Napi::new();
        uring.submitter().unregister_napi(&mut napi).unwrap();
        assert_eq!(napi.busy_poll_timeout(), 50);
        assert!(napi.prefer_busy_poll());
    }
}
