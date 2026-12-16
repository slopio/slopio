//! Descriptors the simulator hands out — invented, never the kernel's.
//!
//! Numbered from [`FIRST_SIMULATED_FD`], far above anything the kernel hands
//! out, so a close made without a ring can tell one apart by its number alone.
//! The ring's socket requests (`SOCKET`, `BIND`, `LISTEN`, `SHUTDOWN`, the
//! `URING_CMD` options and names) are answered from the table here. Nothing
//! about them reaches the kernel, which is what lets the simulated suites run
//! under Miri.
//!
//! The table is per thread: a simulated runtime runs on the thread that built
//! it. Building a ring restarts the numbering, so two runs of one scenario on
//! the same thread see the same descriptors.

use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::os::fd::RawFd;

use crate::io_driver::operations::sockets::SocketWrapper;

/// The first number the simulator hands out. A real descriptor this high
/// would need an `RLIMIT_NOFILE` above a billion.
pub const FIRST_SIMULATED_FD: RawFd = 1 << 30;

/// Where the simulator starts when a bind asks for port 0.
const FIRST_EPHEMERAL_PORT: u16 = 49152;

/// What kind of descriptor an op hands back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FdKind {
    /// A file, for `OPENAT`. Socket calls on it fail with `ENOTSOCK`.
    File,
    /// A socket, for `ACCEPT` and `SOCKET`. Unconnected: `peer_addr` reports
    /// `ENOTCONN`, and no IO reaches it — sends and receives go through the
    /// timeline.
    Socket,
}

struct Open {
    kind: FdKind,
    local: SocketAddr,
}

struct Table {
    next_fd: RawFd,
    next_port: u16,
    open: HashMap<RawFd, Open>,
    /// The ring's registered file table, `RingOptions::fixed_files` long:
    /// what each slot holds. Empty when the ring registered none.
    slots: Vec<Option<FdKind>>,
    /// Where the kernel's search for a free slot starts: just past the last
    /// slot filled, or at the last slot emptied.
    alloc_hint: usize,
}

thread_local! {
    static TABLE: RefCell<Table> = RefCell::new(Table {
        next_fd: FIRST_SIMULATED_FD,
        next_port: FIRST_EPHEMERAL_PORT,
        open: HashMap::new(),
        slots: Vec::new(),
        alloc_hint: 0,
    });
}

/// Whether `fd` is one the simulator would have handed out, open or not.
pub fn is_simulated(fd: RawFd) -> bool {
    fd >= FIRST_SIMULATED_FD
}

/// Whether `fd` was handed out and not yet closed — an fd still open at the end
/// of a test is a leak.
pub fn is_open(fd: RawFd) -> bool {
    TABLE.with_borrow(|t| t.open.contains_key(&fd))
}

/// Descriptors handed out and not yet closed, lowest first.
pub fn open_fds() -> Vec<RawFd> {
    TABLE.with_borrow(|t| {
        let mut fds: Vec<RawFd> = t.open.keys().copied().collect();
        fds.sort_unstable();
        fds
    })
}

/// Restart the numbering for a new ring, with a file table of `fixed_files`
/// empty slots. Panics if a descriptor is still open: the previous run on this
/// thread leaked it. Slots are not checked: the kernel frees the table with
/// its ring.
pub(crate) fn reset(fixed_files: u32) {
    let open = open_fds();
    assert!(
        open.is_empty(),
        "simulated fd(s) {open:?} still open when a new ring was built",
    );
    TABLE.with_borrow_mut(|t| {
        t.next_fd = FIRST_SIMULATED_FD;
        t.next_port = FIRST_EPHEMERAL_PORT;
        t.slots = vec![None; fixed_files as usize];
        t.alloc_hint = 0;
    });
}

/// Where an op asks the kernel to put the file it creates, from its sqe's
/// `file_index`: `None` for a plain descriptor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FileIndex {
    /// `IORING_FILE_INDEX_ALLOC`: any free slot, whose index is the result.
    Alloc,
    /// This slot, replacing whatever it holds; the result is 0.
    Slot(u32),
}

impl FileIndex {
    /// Decode a `file_index` field: 0 is none, `!0` the kernel's choice,
    /// anything else the slot plus one.
    pub(crate) fn decode(file_index: u32) -> Option<Self> {
        match file_index {
            0 => None,
            u32::MAX => Some(Self::Alloc),
            n => Some(Self::Slot(n - 1)),
        }
    }
}

/// Install a new file of `kind` in the table, answering as the kernel does:
/// `ENXIO` for a named slot and `ENFILE` for any slot without a table,
/// `EINVAL` past its end, `ENFILE` when none is free.
pub(crate) fn install(index: FileIndex, kind: FdKind) -> i32 {
    TABLE.with_borrow_mut(|t| {
        let nr = t.slots.len();
        let slot = match index {
            FileIndex::Slot(_) if nr == 0 => return -libc::ENXIO,
            FileIndex::Slot(i) if i as usize >= nr => return -libc::EINVAL,
            FileIndex::Slot(i) => i as usize,
            // From the hint to the end, then from the start: next fit, not lowest.
            FileIndex::Alloc => match (t.alloc_hint..nr)
                .chain(0..t.alloc_hint.min(nr))
                .find(|&i| t.slots[i].is_none())
            {
                Some(i) => i,
                None => return -libc::ENFILE,
            },
        };
        t.slots[slot] = Some(kind);
        t.alloc_hint = slot + 1;
        match index {
            FileIndex::Alloc => slot as i32,
            FileIndex::Slot(_) => 0,
        }
    })
}

/// `CLOSE` of a slot: `ENXIO` without a table, `EINVAL` past its end, `EBADF`
/// if it holds nothing.
pub(crate) fn close_slot(slot: u32) -> i32 {
    TABLE.with_borrow_mut(|t| {
        let slot = slot as usize;
        if t.slots.is_empty() {
            return -libc::ENXIO;
        }
        match t.slots.get_mut(slot) {
            None => -libc::EINVAL,
            Some(None) => -libc::EBADF,
            Some(held) => {
                *held = None;
                t.alloc_hint = slot;
                0
            }
        }
    })
}

/// The slots of the ring's file table that hold a file, lowest first.
pub fn occupied_slots() -> Vec<u32> {
    TABLE.with_borrow(|t| {
        t.slots
            .iter()
            .enumerate()
            .filter_map(|(i, held)| held.map(|_| i as u32))
            .collect()
    })
}

/// Hand out a fresh descriptor of `kind`. Never reuses a number within a run,
/// so a stale fd cannot alias a newer one.
pub fn mint(kind: FdKind) -> RawFd {
    mint_at(kind, SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)))
}

fn mint_at(kind: FdKind, local: SocketAddr) -> RawFd {
    TABLE.with_borrow_mut(|t| {
        let fd = t.next_fd;
        t.next_fd = fd.checked_add(1).expect("simulated descriptors exhausted");
        t.open.insert(fd, Open { kind, local });
        fd
    })
}

/// A [`SocketWrapper`] over a simulated TCP socket, for tests that need
/// something to call the runtime's socket operations on.
pub fn simulated_socket() -> SocketWrapper {
    SocketWrapper::from_fd(mint(FdKind::Socket))
}

/// `socket(2)` of `domain`, unbound.
pub(crate) fn socket(domain: libc::c_int) -> RawFd {
    let local = match domain {
        libc::AF_INET6 => SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)),
        _ => SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)),
    };
    mint_at(FdKind::Socket, local)
}

/// `bind(2)`: port 0 draws the next ephemeral port.
pub(crate) fn bind(fd: RawFd, mut addr: SocketAddr) -> io::Result<()> {
    check_socket(fd)?;
    TABLE.with_borrow_mut(|t| {
        if addr.port() == 0 {
            let port = t.next_port;
            t.next_port = port.checked_add(1).unwrap_or(FIRST_EPHEMERAL_PORT);
            addr.set_port(port);
        }
        t.open.get_mut(&fd).expect("checked open").local = addr;
    });
    Ok(())
}

/// What `fd` is, if it is open.
pub(crate) fn kind(fd: RawFd) -> Option<FdKind> {
    TABLE.with_borrow(|t| t.open.get(&fd).map(|open| open.kind))
}

pub(crate) fn close(fd: RawFd) -> io::Result<()> {
    TABLE
        .with_borrow_mut(|t| t.open.remove(&fd))
        .map(drop)
        .ok_or_else(|| io::Error::from_raw_os_error(libc::EBADF))
}

/// `EBADF` unless open, `ENOTSOCK` unless a socket — all a simulated
/// setsockopt, `SHUTDOWN` or `LISTEN` does.
pub(crate) fn check_socket(fd: RawFd) -> io::Result<()> {
    local_addr(fd).map(drop)
}

pub(crate) fn local_addr(fd: RawFd) -> io::Result<SocketAddr> {
    TABLE.with_borrow(|t| match t.open.get(&fd) {
        None => Err(io::Error::from_raw_os_error(libc::EBADF)),
        Some(Open {
            kind: FdKind::File, ..
        }) => Err(io::Error::from_raw_os_error(libc::ENOTSOCK)),
        Some(Open { local, .. }) => Ok(*local),
    })
}

pub(crate) fn peer_addr(fd: RawFd) -> io::Result<SocketAddr> {
    check_socket(fd)?;
    Err(io::Error::from_raw_os_error(libc::ENOTCONN))
}
