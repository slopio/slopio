//! `RingOptions::fixed_files`: the ring reserves that many file-table slots
//! when it is built, and the kernel hands them out to direct descriptors.

use std::any::Any;

use io_uring::{opcode, squeue::Entry, types::DestinationSlot};
use std::future::Future;

use slopio::io_driver::operations::{NewFile, Op, OpState};
use slopio::{RingOptions, main_thread_with_options};

/// A TCP socket created straight into a free slot of the ring's file table,
/// closed by the driver if the op is dropped before it lands. No
/// `SOCK_CLOEXEC`: a slot is not in the fd table, and the kernel refuses the
/// flag with `EINVAL`.
struct DirectSocket;

// SAFETY: the entry points at no memory and names no fd.
unsafe impl OpState for DirectSocket {
    const NEW_FILE: Option<NewFile> = Some(NewFile::Slot);

    fn entry(&mut self) -> Entry {
        opcode::Socket::new(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_NONBLOCK, 0)
            .file_index(Some(DestinationSlot::auto_target()))
            .build()
    }

    fn into_keepalive(self) -> Option<Box<dyn Any>> {
        None
    }
}

fn with_slots(fixed_files: u32) -> RingOptions {
    RingOptions {
        fixed_files,
        ..RingOptions::default()
    }
}

#[test]
fn a_table_of_n_slots_holds_n_direct_sockets_and_refuses_the_next() {
    const SLOTS: u32 = 4;
    main_thread_with_options::<(), _>(with_slots(SLOTS).into(), async {
        let mut slots = Vec::new();
        for _ in 0..SLOTS {
            let (slot, _) = Op::new(DirectSocket).await;
            slots.push(slot.expect("a free slot"));
        }
        slots.sort_unstable();
        assert_eq!(slots, (0..SLOTS).collect::<Vec<_>>());

        let (full, _) = Op::new(DirectSocket).await;
        let err = full.expect_err("every slot is taken");
        assert_eq!(err.raw_os_error(), Some(libc::ENFILE));
    });
}

#[test]
fn without_the_option_the_ring_has_no_table() {
    main_thread_with_options::<(), _>(with_slots(0).into(), async {
        let (result, _) = Op::new(DirectSocket).await;
        let err = result.expect_err("no table, so no slot");
        assert_eq!(err.raw_os_error(), Some(libc::ENFILE), "{err}");
    });
}

#[test]
#[should_panic(expected = "above this process's RLIMIT_NOFILE")]
fn a_table_above_the_descriptor_limit_is_refused_at_startup() {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    assert_eq!(
        unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) },
        0
    );
    let above = u32::try_from(limit.rlim_cur + 1).expect("a limit that fits a u32");
    main_thread_with_options::<(), _>(with_slots(above).into(), async {});
}

/// Any entry that points at no memory: a slot op, whose result is a number.
struct Raw(Entry);

// SAFETY: as for `DirectSocket`: no memory, no fd, nothing to close.
unsafe impl OpState for Raw {
    fn entry(&mut self) -> Entry {
        self.0.clone()
    }

    fn into_keepalive(self) -> Option<Box<dyn Any>> {
        None
    }
}

async fn run(entry: Entry) -> i32 {
    match Op::new(Raw(entry)).await.0 {
        Ok(n) => n as i32,
        Err(e) => -e.raw_os_error().expect("an errno"),
    }
}

/// The sequence `simulated_file_table.rs` replays against the simulator.
#[test]
fn the_kernel_picks_the_next_free_slot_after_the_last_one_touched() {
    use io_uring::types::Fixed;
    let at = |slot| {
        opcode::Socket::new(libc::AF_INET, libc::SOCK_STREAM, 0)
            .file_index(Some(DestinationSlot::try_from_slot_target(slot).unwrap()))
            .build()
    };
    let auto = || DirectSocket.entry();
    let close = |slot| opcode::Close::new(Fixed(slot)).build();
    main_thread_with_options::<(), _>(with_slots(4).into(), async move {
        assert_eq!(run(auto()).await, 0);
        assert_eq!(run(auto()).await, 1);
        assert_eq!(run(close(0)).await, 0);
        assert_eq!(run(auto()).await, 0);
        assert_eq!(run(close(1)).await, 0);
        assert_eq!(run(at(3)).await, 0);
        assert_eq!(run(auto()).await, 1);
        assert_eq!(run(close(0)).await, 0);
        assert_eq!(run(close(1)).await, 0);
        assert_eq!(run(auto()).await, 1);
        assert_eq!(run(at(5)).await, -libc::EINVAL);
        assert_eq!(run(close(9)).await, -libc::EINVAL);
        assert_eq!(run(close(0)).await, -libc::EBADF);
    });
}

/// Poll `op` once, so its entry is queued, then drop it before it completes.
fn drop_in_flight<S: OpState>(op: Op<S>) {
    let mut op = std::pin::pin!(op);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(op.as_mut().poll(&mut cx).is_pending());
}

#[test]
fn a_slot_landing_after_its_op_was_dropped_is_closed_as_a_slot() {
    main_thread_with_options::<(), _>(with_slots(64).into(), async {
        // An fd numbered like the slot the dropped socket will land in:
        // closing that slot as an fd would close this file instead.
        let decoy = std::fs::File::open("/dev/null").unwrap();
        let decoy_fd = std::os::fd::AsRawFd::as_raw_fd(&decoy) as u32;
        assert!(decoy_fd < 63);
        for expected in 0..decoy_fd {
            let (slot, _) = Op::new(DirectSocket).await;
            assert_eq!(slot.unwrap(), expected);
        }
        drop_in_flight(Op::new(DirectSocket));
        // The socket lands, then its close is flushed with the next submit.
        for _ in 0..2 {
            run(opcode::Nop::new().build()).await;
        }
        // Freed, the slot is where the kernel's next search starts...
        let (slot, _) = Op::new(DirectSocket).await;
        assert_eq!(slot.unwrap(), decoy_fd, "the dropped op's slot was closed");
        // ...and the fd with its number is still open.
        assert_ne!(unsafe { libc::fcntl(decoy_fd as i32, libc::F_GETFD) }, -1);
    });
}
