# TODO

What is left from the 2026-09-23 audit and the review of its fixes (2026-09-24).
Line numbers are as of commit 505fc55 (branch `timewheel-hlist`).

## Regressions from the audit fixes

Found by the review of commits a9a5d14..505fc55. None is high severity.

- [ ] **Channel wait lists search linearly.** `WaitList::park` and `leave`
  (`slopio/src/channels/wait_list.rs`) scan the whole list for an id, so
  with N parked futures every message costs O(N), O(N²) for a burst; the old
  single-waker code was O(1). Ids are handed out increasing and removals keep
  the order, so the list stays sorted: binary search, or answer `Woken` at once
  when the list is empty or the id is below the front one.
- [x] **`detach` takes `&mut` over a task whose future may be mid-poll.**
  `typed_task.rs:48` does `self.inner.as_mut().waker.waker.take()`, a second
  `&mut` over the future's bytes when a task drops its own `Handle` while it
  runs (or `reap` drops it). Stacked Borrows UB, Miri-visible. Reach the tail
  through a raw pointer (`addr_of_mut!`), like `wake_by_ref` does.
- [ ] **`allowed_cpus` panics above 1024 CPUs.** `slopio/src/lib.rs`
  passes a fixed `cpu_set_t` to `sched_getaffinity`, which returns `EINVAL` when
  the kernel has more possible CPUs than `CPU_SETSIZE`; `thread_per_core` then
  panics before any worker starts, where it used to work. Retry with a larger
  heap mask on `EINVAL`, or fall back to `0..available_parallelism`.
- [ ] **File and pipe fds close at the next submit, not at drop.** Since
  `FdInner` (`io_driver/operations/fd.rs`), dropping an `OpenedFile` or
  `PipeFd` only queues the close. A task that calls `close_stdin()` and then
  blocks synchronously (a blocking `waitpid`, a std channel) never lets it go
  out: the child never sees EOF. Same for releasing a `flock`. Async code is
  unaffected. Decide: document it, or close synchronously when no op holds the
  fd (strong count 1), at least in `close_stdin`.
- [ ] **Stale doc line on `PeerMessage`.** `completion_events.rs:20` still
  carries the removed `SendBuffer` variant's comment. Delete it.
- [ ] **UDP multishot header grew from 32 to 44 bytes per buffer**
  (`msg_namelen` = `sizeof(sockaddr_in6)`, `udp/multi_recv.rs`). A datagram
  that exactly filled a buffer now comes back truncated (flagged), and a ring
  with buffers under 44 bytes ends the stream with `EFAULT`. Document the
  minimum, or `const`-assert `S::BUFFER_SIZE` in `UdpMultiRecv`.
- [ ] **`send_control_record` keeps the payload.** It owns `B: IoBuf` but its
  output is `io::Result<usize>`, unlike `socket_send`, which hands the buffer
  back. Return `(io::Result<usize>, B)` if callers pool their buffers.

## Pre-existing bugs found during the review

- [ ] **`Process::wait` does not close stdin before waiting**
  (`processes/spawn.rs`): it binds `..`, so `stdin` stays in the partly moved
  `self` and drops only after the `await`. `wait()` on `cat` without
  `close_stdin()` hangs, although the doc says it sends EOF.
- [x] **`OpenedFile::fstat` double-closes on error** (`files/mod.rs`): if
  `metadata()?` fails, the temporary `File` closes the fd, then `FdInner`
  closes it again.
  Done: `fstat` no longer borrows the fd through a `std::fs::File`. It is a
  `statx` submitted to the ring (`files/stat.rs`), so it also stopped
  blocking the worker, and resolves to the runtime's own `Metadata`. The
  simulated ring answers it from what it keeps of each open file
  (`deterministic_testing/files.rs`): a size that follows the writes, dates
  on the ring's clock, or whatever a test scripts with `on_stat`.

## Found by the runtime review of 2026-11-10

Line numbers are as of commit 2fbf8fa. Each was reproduced on a real ring
(Linux 6.18) unless it says otherwise.

- [x] **A legitimate `EBADF` aborts the process.**
  `io_driver/completion_events.rs` asserted that no op completes with
  `EBADF`, taking it for a closed fd. The kernel also answers `EBADF` to a
  read on a write-only fd and to a write on a read-only one:
  `open_file(path, WRITE_ONLY | CREATE, ..)` then `file.read(buf)` panicked
  with "op completed with EBADF" where it should resolve to `Err`, and in a
  topology that takes every worker down. An `Op` could reach it too
  (`fallocate` on a read-only fd, `openat` with a bad `dirfd`).
  Done, in two parts. Files: the handle is `OpenedFile<M>` with `M` one of
  `Read`, `Write`, `ReadWrite`; `read` exists on the readable modes and
  `write` on the writable ones, so the wrong-mode call does not compile, and
  `EBADF` on a file again means a closed fd and still panics. `open_file` and
  its raw `i32` flags are gone: `OpenedFile::open`, `create`, `open_rw` and
  `OpenOptions`, whose create, truncate, append and sync exist only for a
  writable mode (`O_NONBLOCK` is no longer offered). Descriptors the caller
  names: `Op` and `WaitProcess` push through `push_caller_fd_op`, which sets a
  bit in the token (bit 57 of `user_data`, taken from the slab index), and
  their `EBADF` reaches the future. A typed pidfd handle would let
  `WaitProcess` drop the bit too.
- [x] **`MultiRecv::into_inner` discards bytes already received.**
  `into_inner` recycles the completions queued on both sides and cancels;
  whatever the peer sent that the stream had not yielded yet is gone, and so
  is what lands before the cancel is acknowledged. The socket handed back
  continues after a hole. Repro: the peer writes `HEAD`, then `BODY` 50 ms
  later; the stream yields `HEAD`, `into_inner()`, and a `socket_recv` on the
  socket gets nothing. Harmless for `UdpMultiRecv::into_inner` (datagrams), a
  corrupted stream for TCP.
  Done: `MultiRecv::stop()` cancels through the pause path, so the stream
  yields what the kernel had read, then `None`, and `into_inner` after that
  loses nothing. `UdpMultiRecv::stop()` does the same for datagrams.
  `into_inner` alone still discards, and its doc now says so. Tests in
  `multishot_rearm.rs` (simulated, TCP only: the simulated ring writes no
  `recvmsg` header), `multi_recv_test.rs` and `udp_test.rs` (real ring); not
  run under Miri here.
- [ ] **The shutdown flag wakes nobody.** A `SIGTERM` with no `Signals`
  stream only sets `shutting_down` (`IODriver::deliver_os_signal`). A `MultiAccept` in the root future
  sees it because the root is polled on every turn (exit 0.4 ms after
  `SIGTERM`); the same accept loop in a spawned task that the root awaits is
  never polled again, `SIGTERM` does nothing, and the watchdog ends the
  process with code 1 thirty seconds later. Wake what waits on the flag: the
  parked multishot accepts at least, their wakers are in the slab. Goes with
  "Graceful shutdown" in `docs/future-work.md`.
  Reproduced deterministically by `an_accept_loop_in_a_spawned_task_misses_sigterm`
  (`tests/dst_signals.rs`), which asserts the bug; flip it with the fix.
- [x] **The signal watchdog kills a process that shut down cleanly.** The
  stop deadline (`topology/signals.rs`) now checks a flag `Topology::run`
  raises once every worker has returned. Not covered by a test: it takes 30 s.
- [ ] **`BufRingSpec::make_buffer` and `recycle_bid` are public and safe.**
  (`io_driver/buf_ring.rs:105`, `:109`.) `make_buffer` does not check `len`:
  `Ring::make_buffer(0, 1 << 20).as_ref()` on 64-byte buffers is a megabyte
  slice and a segfault. `recycle_bid` on a buffer still held puts it under
  two owners. Make them `unsafe fn`, or hide them and check `len` against
  `BUFFER_SIZE`.
- [ ] **Wheel sleeps fire up to two ticks early, and `docs/time.md` says the
  opposite** (extends B12). `init_timer` (`timers/wheel/mod.rs:333`) rounds
  down to a tick, then takes one off. `docs/time.md:21` promises between `d`
  rounded down and 10 ms after that. Shortest sleep measured while another
  task keeps the loop turning: 10 ms asked, 0.4 ms; 19 ms, 0.23 ms; 20 ms,
  10.4 ms; 100 ms, 90.4 ms. So `timeout(10 ms, ..)` can expire at once. An
  idle loop hides half of it: it sleeps whole ticks from now, and 15 ms comes
  out as 10 ms. The five-second store is exact (5.00 to 5.01 s). Round up and
  do not take the tick off, or correct the doc and B12's "~10 ms".

Smaller:

- [ ] **`docs/cancellation.md:11` says a completed op "drops without side
  effects".** For a receive the bytes have left the socket and are dropped
  with the buffer: the `Ended` fast path of `cancel_single_op_keep`, and
  `CancelledRecycling` for a result that lands after the drop. A
  `timeout(d, recv)` in a loop loses stream data whenever the two race. Read
  from the code, not reproduced. Inherent to cancelling by drop; the doc
  should say so and point at `select(&mut recv, ..)`.
- [ ] **`Topology::run` blocks its signal set on the calling thread
  only** (`topology/signals.rs`, `block`). A thread started before it takes the signal
  with the default action and the process dies without a shutdown (exit 143
  in the first repro). Document that `run` comes before any other thread, or
  install a handler instead of relying on the mask.
- B4 looks done: `options::install` (`runtime/options.rs:90`) panics with
  "a runtime is already running on this thread" before a nested `block_on`
  touches `TASK_LIST`. Tick it once a test pins it.

## Ring-only socket ops and registered file slots (2026-12-16)

Branch `ring-only-socket-ops`, up to commit c7a0995. Every socket request
is a ring op now, a ring can reserve a slot table (`RingOptions::fixed_files`),
and the driver knows whether it closes an fd or a slot (`ClosingHandle`).
Nothing in the runtime creates into a slot yet.

**Parked, not merged (2026-12-16).** Measured on a 10-core box, Linux 7.0,
release builds, the gain does not pay for the changes:

- Multishot recv: no difference. The file is looked up once, when the
  multishot is armed.
- One-shot send/write: about 5 ns saved per op (`/dev/null` write 77.7 vs
  72.4 ns; a 64 B TCP send 1-2%, within noise). Uncontended, so the same for
  long-lived connections: they gain least.
- Accept/close churn: the shared fd table's lock does collapse when threads do
  nothing else (`dup`+`close` 262 ns at 1 thread, 5.97 us at 10), but in a TCP
  server the fd ops are ~0.3 of 4-5 us per connection and fd vs slot stayed
  within ~5% at 1-6 workers. Might matter on 32-64+ cores at extreme churn;
  untested here.

What the ring-only ops cost meanwhile: the kernel floor goes to 6.19,
`shutdown` takes ~14 us instead of ~1.4 us (the kernel runs it in io-wq), and
setters, `local_addr`/`peer_addr` and binds became async. `connect` costs the
same (6.4-7.1 us vs 6.9 us on `main`).

### Simulator fidelity

- [ ] **Setup ops complete at submit.** `fake_ring.rs` `control()` answers
  `SOCKET`, `BIND`, `LISTEN`, `SHUTDOWN` and the `URING_CMD` socket commands
  inline. The kernel always runs `SHUTDOWN` in io-wq, so its CQE can follow
  later ops; no seed explores that. Let the timeline delay them, `SHUTDOWN`
  at least.
- [ ] **Setup ops never fail.** Two binds to one port both succeed
  (`fds::bind`), setsockopt never errors, `SOCKET` never hits `EMFILE`. The
  cleanup when `bind_inner` or `ConnectTcp` fails half way is never exercised.
  Model `EADDRINUSE`, and let a scenario fail any of them.
- [ ] **The fd and slot tables are per thread, not per ring.**
  `FakeRingBuilder::build` calls `fds::reset`, so a second `FakeRing` on one
  thread wipes the first one's table. Fine while each ring has its thread.
- [ ] **No I/O on a slot.** Any `IOSQE_FIXED_FILE` op panics ("does not model
  ops on a slot yet"). Model it when the first handle can live in a slot.

### Before handles live in slots

- [ ] **Measure multishot accept into a full table** on 7.0: the errno, whether
  the multishot ends, what the client sees. Believed: the kernel accepts the
  connection, then drops it when no slot is free, so the client gets a closed
  connection, not a backlog wait.
- [ ] **Pause accept before the table fills.** Count slots in the driver (taken
  on a completion into a slot, freed when its close is queued) and pause the
  multishot at the table size. The count also tells a full table (an explicit
  error) from the system-wide `ENFILE`, which share the errno.
- [ ] **Owners store fd or slot.** `SocketInner` and `FdInner` hold a bare fd;
  their `Drop` builds `ClosingHandle::Fd`. They must record the kind.
- [ ] **`Handle` trait.** Sealed, `Socket<H = Fd>` picked by the constructor;
  `fd()` only on the fd kind. Prototype on `SocketWrapper` and one op. Ops on
  a slot target `Fixed(n)` with `IOSQE_FIXED_FILE`. Open: a hybrid kind or
  not, whether files and pipes share the trait, how far the parameter spreads
  (`MultiRecv`, `into_split`).
- [ ] **Slot constructors.** Only `SOCKET` (connect, binds), `ACCEPT` and
  `OPENAT` can create into a slot. `FromRawFd` and spawn's pipes give an fd,
  and would need an explicit install op.
- [ ] **Accept paths hardcode `ClosingHandle::Fd`** (`close_queued_fds`,
  `AcceptCancelled`, `MultiAccept::close_pending_fds`). Carry the kind once
  accept creates into slots.
- [ ] **Kernel-picked slots only.** Never expose a named slot: it silently
  replaces the file in it, and an old handle would then reach the new one.

### Other

- [ ] **Setup costs ring round trips.** Connect waits for three ops in
  sequence, a listener bind about eight. Link them once the driver supports
  links (`SingleOpState::LinkedSent` is dead code today).
- [ ] **Fold `CancelledOpen` into `Cancelled`** with a `new: Option<NewFile>`
  field. Touches the buffer-ring and zero-copy cancel paths.
- [ ] **The 6.19 floor is inferred**, from GETSOCKNAME's netdev merge in
  November 2025, and verified only on 7.0. `check_kernel` probes it at startup
  either way.
- [ ] **About 15 clippy warnings** in code this branch did not touch (manual
  no-op wakers, too many arguments, manual `is_multiple_of`, ...).
- [ ] **Two tests fail on this machine, as on `main`**: `fixed_send_zc`
  (`ENOMEM`) and `send_control_record` (the `tls` module is not loaded).

## Open audit items

### Structural
- [ ] **Clean shutdown (A5 + C1).** `IODriver` drops the ring before the slab,
  so keepalive buffers are freed while an io-wq op (a buffered file read) may
  still write into them; and tasks still parked when `block_on` returns leak
  (repro: ignored test `a_task_still_parked_on_a_read_leaks_it`). Cancel every
  in-flight op and drain the CQ before closing, reaching parked tasks through
  the wakers the driver already holds. No per-task registry.
  Part done: `block_on` now waits out ops already cancelled (their keepalive
  and parked fd) before returning, found by `dst_echo`. Still open: ops of
  tasks still parked, which nobody has cancelled.

### Bugs
- [x] **B1** `submit` / `submit_and_wait` panic on `EAGAIN` / `EBUSY`, which
  are transient: drain the CQ and retry.
- [ ] **B2** `has_deferred_completions` ignores `IORING_SQ_CQ_OVERFLOW`, so
  overflowed CQEs wait until the task queue empties (latency, not loss).
  Consider a larger `setup_cqsize`.
- [ ] **B3** A buffer ring installs once per thread: a second
  `main_thread_with` on the same thread panics. Clear the cell when the
  driver drops.
- [ ] **B4** `main_thread` called from inside a task is UB (outer wakers push
  onto the inner task list). Assert `TASK_LIST` is unset in `block_on`.
- [ ] **B5** A detached, running task with no live waker (`spawn(pending())`)
  is never freed.
- [ ] **B6** `Process::from_command` spawns an OS thread for nothing, and a
  `Process` dropped without `wait()` leaves a zombie.
- [ ] **B7** `send` / `push` on an unbounded or vec channel whose receiver is
  gone drops the item silently. Return a `Result` or `bool`.
- [ ] **B8** eBPF `quic_reuseport.c` returns `SK_DROP` for non-linear skbs
  (GRO) and when no socket is registered: use `SK_PASS` or
  `bpf_skb_load_bytes`.
- [ ] **B9** The eBPF loader always asks for a 64 KB verifier log; a longer
  log fails a valid load with `ENOSPC`. Load without a log, retry with one on
  failure.
- [ ] **B10** Loader robustness: hard-coded `.maps` offsets, a slice index
  that can panic on a malformed ELF, program attached before every socket is
  registered.
- [ ] **B11** `id_generation.rs`: panics if `cid_len < 4`; with `cid_len == 4`
  the 24-bit counter makes CIDs sequential and repeating (linkable).
- [ ] **B12** `Sleep` docs: say it can fire up to ~10 ms early (a tick is taken
  off at arm) and that the duration counts from the first poll.

### Performance
- [ ] **D4** Vectored sends allocate a `Box<VectoredMsg>` and a `Vec<iovec>`
  per submission, again on every short write: inline a small iovec array,
  reuse it across `send_all`.
- [ ] **D5** UDP send/recv and `send_control_record` box their state per op:
  pool per socket, or keep it inline.
- [ ] **D11** Set `IOSQE_CQE_SKIP_SUCCESS` on MSG_RING sends: one CQE fewer per
  message. Failures stay ignored (callers use timeouts).
- [ ] **D12** The mid-pass flush in `Ring::add` skips `refill_buf_rings`, so an
  inline-issued recv can see `ENOBUFS` while the reserve still has buffers.
- [ ] **D13** `set_nodelay` on every accepted socket; accepted sockets likely
  inherit it from the listener (check with a test, then set it once).
- [ ] **D14** Dropping a zero-copy send already in `Notif` still pushes an
  AsyncCancel that can only return `ENOENT`.
- [ ] **D15** `send_all_zc` waits for the notification before each short-write
  retry: about one RTT per retry (rare with `MSG_WAITALL`).
- [ ] **`HeaderMap` is quadratic on many distinct names**
  (`slopio/src/http/header/map.rs`). It is a flat `Vec` scanned per lookup and
  per append, so a peer sending many names makes decoding O(n²). Measured in
  release: 2000 distinct appends 3.6 ms, 2000 lookups in a 2000-entry map
  7.3 ms. Under h2's default 16 KiB header list (≤ ~480 fields) the worst case
  is ~0.2 ms per request; a server raising the limit to 64 KiB gets ~3-4 ms.
  Fix: keep the `Vec` and its runs, add a hash index (name → positions) built
  only past ~32 entries, so small maps keep the scan.

## Performance notes

TCP hot path allocations, measured 2026-09-11 with a counting global
allocator on the runtime thread only (harness not kept). Steady-state echo on
an established connection is 0 alloc / 0 B per round-trip. What is left costs
per connection or per timeout:

- [ ] **Two `MultiOpQueue` allocations per multishot op**, 336 B each
  (`VecDeque::with_capacity(pause_threshold + 10)` × 8 B/event): one in
  `MultiRecv`, one built driver-side at the `Init -> Sent` transition. A full
  connection is 4 allocs / 896 B, `[24, 200, 336, 336]` = `Rc<SocketInner>`,
  task box, then the two queues: 75% of the bytes and half the allocations of
  a short-lived connection. `QUEUE_SIZE` is already a const generic on
  `MultiRecv`, so its queue can be an inline ring; the driver-side one needs
  `MultiOpState` to carry a fixed capacity (or a `SmallVec`). Tradeoff: inline
  in the multishot slab, the memory stays sized to the peak.
- [ ] **A cancelled five-second sleep keeps its entry until its deadline.**
  `Timers::cancel` only clears a bit unless the entry is at the head, so the
  live set is `rate × 5 s`, not the timeouts in flight: a `timeout(5s, ..)`
  per request at 100k req/s is ~500k dead entries. The wheel frees a
  cancelled timer at once since the linked-list rewrite. Fix, if that profile
  matters: sweep dead entries without waiting for the clock. See
  `slopio/src/timers/DESIGN.md`.
- [ ] **`socket_send_vectored` allocates a `Vec<libc::iovec>` per call**
  (16 B per chunk) on top of the caller's `Vec<B>`, the only send path that
  allocates on the hot path; `send_vectored_fixed_zc` does the same. Fix: a
  reusable per-socket iovec scratch buffer.
- [ ] **A formatted tracing event allocates twice** when its level is
  enabled: `info!("x = {}", val)` builds a `String` with `format!`, then
  `event()` copies it into the span's arena. Fix: an `event_fmt(level,
  fmt::Arguments)` that `write!`s straight into the arena, called by the
  macros.

## Outside this repository

- [ ] popple-h2 and popple-tls must adapt to the API changes: `MultiAccept`
  and `UdpMultiRecv` yield `Result`, `send_control_record<B: IoBuf>` /
  `WriteControlRecord<B>`, `Process` pipes are `PipeFd`,
  `socket_managed_recv` resolves to `Option`, `OpenedFile::fd()`.

## Constraints to keep in mind

- A waker must never cancel a timer from inside its own `wake` or drop: the
  wheel fires while it walks a slot's list. Task wakers only queue the task,
  so this holds today.

## Decided, not to do

- A7: a failed MSG_RING is ignored; callers put timeouts on requests.
- Cross-thread wakes do not exist in this runtime; wakers need no thread
  safety.
- A future that has been polled stays on its worker; the types do not
  enforce it. `Sleep`, the file-open future, `RecvFromPeer`,
  `RecvMsgFromPeer`, `RecvMsgReply` and `ReplySignal` hold only a token or a
  slot index, so the compiler takes them for `Send`. The runtime never moves
  a task, so only a caller who polls one, carries it to another worker by
  hand and polls it there gets hurt: that worker's slab is then indexed with
  the first one's token (found by the review of 2026-11-10, reproduced with
  an `mpsc`). The marker `Op` has would stop it, and would also make every
  async block holding a `Sleep` across an await `!Send`, which rules out
  handing a future that has not started to another worker. Not worth that.
- D6: one Timeout SQE per idle wait instead of `EXT_ARG`; not worth reworking
  the simulator.
- D9 was a false positive (`..Default::default()` keeps the default driver).
