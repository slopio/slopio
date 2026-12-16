//! `RingOptions::fixed_files`: the ring reserves that many file-table slots
//! when it is built, and the kernel hands them out to direct descriptors.

use std::any::Any;

use io_uring::{opcode, squeue::Entry, types::DestinationSlot};
use slopio::io_driver::operations::{Op, OpState};
use slopio::{RingOptions, main_thread_with_options};

/// A TCP socket created straight into a free slot of the ring's file table.
/// No `SOCK_CLOEXEC`: a slot is not in the fd table, and the kernel refuses
/// the flag with `EINVAL`.
struct DirectSocket;

// SAFETY: the entry points at no memory and names no fd, and its result is a
// slot index, not an fd to close: a slot left behind is freed with the ring.
unsafe impl OpState for DirectSocket {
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
