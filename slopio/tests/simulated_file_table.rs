//! The simulated ring's registered file table, answering as Linux 7.0 was
//! measured to: which slot the kernel picks, and every errno on the way.
//! `fixed_files_test.rs` runs the same table on the real kernel.

use std::any::Any;

use io_uring::squeue::Entry;
use io_uring::types::{DestinationSlot, Fd, Fixed};
use io_uring::{opcode, squeue};
use slopio::deterministic_testing::{FakeRing, FakeRingHandle, occupied_slots};
use slopio::io_driver::operations::{NewFile, Op, OpState};
use slopio::runtime::RuntimeInner;
use std::future::Future;

fn ring(slots: u32) -> (FakeRing, FakeRingHandle) {
    FakeRing::builder()
        .virtual_time()
        .fixed_files(slots)
        .build()
}

/// Submit one entry and return its result: every op here completes at submit.
fn run(ring: &mut FakeRing, entry: Entry) -> i32 {
    ring.add(&entry.user_data(7));
    ring.submit_and_wait();
    let completion = ring.pop_completion().expect("completed at submit");
    assert_eq!(completion.user_data, 7);
    completion.result
}

fn socket(slot: Option<DestinationSlot>) -> Entry {
    opcode::Socket::new(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_NONBLOCK, 0)
        .file_index(slot)
        .build()
}

fn auto() -> Entry {
    socket(Some(DestinationSlot::auto_target()))
}

fn at(slot: u32) -> Entry {
    socket(Some(DestinationSlot::try_from_slot_target(slot).unwrap()))
}

fn close(slot: u32) -> Entry {
    opcode::Close::new(Fixed(slot)).build()
}

#[test]
fn the_kernel_picks_the_next_free_slot_after_the_last_one_touched() {
    let (mut ring, _handle) = ring(4);
    assert_eq!(run(&mut ring, auto()), 0);
    assert_eq!(run(&mut ring, auto()), 1);
    // A freed slot is where the next search starts.
    assert_eq!(run(&mut ring, close(0)), 0);
    assert_eq!(run(&mut ring, auto()), 0);
    // Past the last slot filled, then round from the start.
    assert_eq!(run(&mut ring, close(1)), 0);
    assert_eq!(run(&mut ring, at(3)), 0);
    assert_eq!(run(&mut ring, auto()), 1);
    // Next fit, not lowest: with 0 and 1 free, the search starts at 1.
    assert_eq!(run(&mut ring, close(0)), 0);
    assert_eq!(run(&mut ring, close(1)), 0);
    assert_eq!(run(&mut ring, auto()), 1);
    assert_eq!(occupied_slots(), vec![1, 3]);
}

#[test]
fn a_full_table_refuses_with_enfile() {
    let (mut ring, _handle) = ring(2);
    assert_eq!(run(&mut ring, auto()), 0);
    assert_eq!(run(&mut ring, auto()), 1);
    assert_eq!(run(&mut ring, auto()), -libc::ENFILE);
    // A named slot replaces what it holds.
    assert_eq!(run(&mut ring, at(1)), 0);
    assert_eq!(occupied_slots(), vec![0, 1]);
}

#[test]
fn without_a_table_every_slot_op_is_refused() {
    let (mut ring, _handle) = ring(0);
    assert_eq!(run(&mut ring, auto()), -libc::ENFILE);
    assert_eq!(run(&mut ring, at(0)), -libc::ENXIO);
    assert_eq!(run(&mut ring, close(0)), -libc::ENXIO);
}

#[test]
fn slots_out_of_range_or_empty_are_refused() {
    let (mut ring, _handle) = ring(2);
    assert_eq!(run(&mut ring, at(5)), -libc::EINVAL);
    assert_eq!(run(&mut ring, close(9)), -libc::EINVAL);
    assert_eq!(run(&mut ring, close(0)), -libc::EBADF);
}

#[test]
fn close_on_exec_into_a_slot_is_refused() {
    let (mut ring, handle) = ring(2);
    let slot = Some(DestinationSlot::auto_target());
    let socket = opcode::Socket::new(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0)
        .file_index(slot)
        .build();
    assert_eq!(run(&mut ring, socket), -libc::EINVAL);
    let open = opcode::OpenAt::new(Fd(libc::AT_FDCWD), c"/nonexistent".as_ptr())
        .flags(libc::O_RDONLY | libc::O_CLOEXEC)
        .file_index(slot)
        .build();
    assert_eq!(run(&mut ring, open), -libc::EINVAL);
    let accept = opcode::Accept::new(Fd(3), std::ptr::null_mut(), std::ptr::null_mut())
        .flags(libc::SOCK_CLOEXEC)
        .file_index(slot)
        .build();
    assert_eq!(run(&mut ring, accept), -libc::EINVAL);
    assert!(occupied_slots().is_empty());
    assert!(handle.opened_fds().is_empty());
}

#[test]
fn an_accepted_connection_goes_into_a_slot_and_mints_no_descriptor() {
    let (mut ring, handle) = ring(4);
    let accept = opcode::Accept::new(Fd(3), std::ptr::null_mut(), std::ptr::null_mut())
        .file_index(Some(DestinationSlot::auto_target()))
        .build()
        .user_data(5);
    ring.add(&accept);
    ring.submit();
    handle.accept(5);
    ring.submit_and_wait();
    assert_eq!(ring.pop_completion().expect("a connection").result, 0);
    assert_eq!(occupied_slots(), vec![0]);
    assert!(handle.opened_fds().is_empty(), "a slot is not a descriptor");
}

#[test]
fn a_file_opened_into_a_named_slot_answers_zero() {
    let (mut ring, handle) = ring(4);
    let open = opcode::OpenAt::new(Fd(libc::AT_FDCWD), c"/nonexistent".as_ptr())
        .file_index(Some(DestinationSlot::try_from_slot_target(2).unwrap()))
        .build();
    assert_eq!(run(&mut ring, open), 0);
    assert_eq!(occupied_slots(), vec![2]);
    assert!(handle.opened_fds().is_empty());
}

#[test]
#[should_panic(expected = "does not model ops on a slot yet")]
fn io_on_a_slot_is_refused_loudly_until_modelled() {
    let (mut ring, _handle) = ring(4);
    assert_eq!(run(&mut ring, auto()), 0);
    let mut buf = [0u8; 8];
    ring.add(
        &opcode::Recv::new(Fixed(0), buf.as_mut_ptr(), buf.len() as u32)
            .build()
            .flags(squeue::Flags::FIXED_FILE),
    );
    ring.submit();
}

/// A TCP socket created straight into a free slot, through the runtime's
/// driver, which closes the slot if the op is dropped before it lands.
struct DirectSocket;

// SAFETY: the entry points at no memory and names no fd.
unsafe impl OpState for DirectSocket {
    const NEW_FILE: Option<NewFile> = Some(NewFile::Slot);

    fn entry(&mut self) -> Entry {
        auto()
    }

    fn into_keepalive(self) -> Option<Box<dyn Any>> {
        None
    }
}

#[test]
fn a_runtime_over_a_table_of_n_slots_holds_n_direct_sockets() {
    let (fake, _handle) = ring(4);
    RuntimeInner::simulated(fake).block_on::<(), _>(
        async {
            for expected in 0..4 {
                let (slot, _) = Op::new(DirectSocket).await;
                assert_eq!(slot.expect("a free slot"), expected);
            }
            let (full, _) = Op::new(DirectSocket).await;
            assert_eq!(full.unwrap_err().raw_os_error(), Some(libc::ENFILE));
        },
        |run| run(),
    );
}

/// Poll `op` once, so its entry is queued, then drop it before it completes.
fn drop_in_flight<S: OpState>(op: Op<S>) {
    let mut op = std::pin::pin!(op);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(op.as_mut().poll(&mut cx).is_pending());
}

#[test]
fn a_slot_landing_after_its_op_was_dropped_is_closed_as_a_slot() {
    let (fake, handle) = ring(4);
    RuntimeInner::simulated(fake).block_on::<(), _>(
        async move {
            drop_in_flight(Op::new(DirectSocket));
            // One turn submits the socket and reaps it, the next flushes the close.
            for _ in 0..3 {
                slopio::runtime::yield_now().await;
            }
            assert!(occupied_slots().is_empty(), "{:?}", occupied_slots());
            assert!(handle.opened_fds().is_empty());
        },
        |run| run(),
    );
}
