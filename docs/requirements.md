# Requirements

The runtime is Linux only. It is built on io_uring and has no fallback path: there is no epoll mode, and it does not run on macOS, Windows or WSL1. WSL2 works if its kernel is recent enough.

## Kernel

The ring is opened with `COOP_TASKRUN`, `SINGLE_ISSUER` and `DEFER_TASKRUN`, so the runtime does not start at all on a kernel that lacks them.

| Kernel | What it unlocks |
|--------|-----------------|
| 6.1 | Baseline. Ring setup, owned-buffer send and receive, provided buffer rings, multishot accept and receive, zero-copy send, registered buffers, cross-worker messaging, timers, file I/O, TCP connect. |
| 6.7 | Waiting on child processes. |
| 6.12 | Incremental buffer rings, `incremental(min_left = 1)`. |
| 7.1 | Incremental buffer rings with a larger `min_left`. Backported to some distribution kernels: Ubuntu's 7.0.0-44 has it. |

Everything but incremental buffer rings works on 6.7 or later. A ring declared incremental is never consumed another way: on a kernel without what it asks for, the runtime fails to start and says which kernel it needs. On 6.1 to 6.6 the runtime works, but waiting on a process fails at submission with `EINVAL` rather than at compile time. Distributions shipping a suitable kernel out of the box include Debian 12 with backports or Debian 13, Ubuntu 24.04, Fedora 40 and later, and any rolling release.

## Permissions and containers

- **io_uring in containers.** Docker and containerd block the io_uring syscalls in their default seccomp profile. Run with a custom profile that allows `io_uring_setup`, `io_uring_enter` and `io_uring_register`, or with `--security-opt seccomp=unconfined`. Kubernetes inherits the container runtime's behaviour.
- **Registered buffers and zero-copy sends** pin memory, charged against `RLIMIT_MEMLOCK`. The usual default is 8 MiB: past it, the kernel answers `ENOMEM`. Raise it with `ulimit -l`, `LimitMEMLOCK=` in a systemd unit or `--ulimit memlock=` in Docker. The rings themselves are not counted in it.
- **The eBPF balancer** (a separate crate, `slopio-ebpf-balancer`) loads a `SK_REUSEPORT` program and needs `CAP_BPF` and `CAP_NET_ADMIN`, or root. Unprivileged BPF is disabled by default on most distributions.

## Toolchain

- **Rust 1.91 or later**. No nightly needed to build; nightly is only used for the Miri runs, `just miri`.
- **clang** with BPF target support, only for the eBPF balancer. It compiles the program at build time.
- The global allocator is mimalloc, pulled in and built by cargo, no system package needed.
