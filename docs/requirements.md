# Requirements

The runtime is Linux only. It is built on io_uring and has no fallback path: there is no epoll mode, and it does not run on macOS, Windows or WSL1. WSL2 works if its kernel is recent enough.

## Kernel

The ring is opened with `COOP_TASKRUN`, `SINGLE_ISSUER` and `DEFER_TASKRUN`, so the runtime does not start at all on a kernel that lacks them.

| Kernel | What it unlocks |
|--------|-----------------|
| 6.19 | Floor. Every request on a socket goes through the ring, the last of them being `getsockname`/`getpeername` (`SOCKET_URING_OP_GETSOCKNAME`). Everything below is included. |
| 7.1 | Incremental buffer rings with a larger `min_left`. Backported to some distribution kernels: Ubuntu's 7.0.0-44 has it. |

No request on a descriptor is made with a syscall: socket creation, `bind`, `listen`, socket options, names and `shutdown` are all ring operations (`SOCKET`, `BIND`, `LISTEN`, `URING_CMD`, `SHUTDOWN`). That keeps every handle usable once it lives in a registered file slot, which has no descriptor a syscall could name, and it is why the floor is recent. Each ring checks for all of them when it is built, through `IORING_REGISTER_PROBE` and one `getsockname` on a throwaway socket, and the runtime refuses to start on a kernel that lacks one rather than failing on first use. A ring declared incremental is never consumed another way either: on a kernel without what it asks for, the runtime fails to start and says which kernel it needs.

## Permissions and containers

- **io_uring in containers.** Docker and containerd block the io_uring syscalls in their default seccomp profile. Run with a custom profile that allows `io_uring_setup`, `io_uring_enter` and `io_uring_register`, or with `--security-opt seccomp=unconfined`. Kubernetes inherits the container runtime's behaviour.
- **Registered buffers** are pinned memory. Since 5.12 they are charged to the cgroup memory limit rather than `RLIMIT_MEMLOCK`, so no `ulimit` change is needed on a supported kernel, but a tight cgroup limit will refuse large pools.
- **The eBPF balancer** (optional feature) loads a `SK_REUSEPORT` program and needs `CAP_BPF` and `CAP_NET_ADMIN`, or root. Unprivileged BPF is disabled by default on most distributions.

## Toolchain

- **Rust 1.85 or later**, for edition 2024. No nightly needed to build; nightly is only used for the Miri runs described in the test files.
- **clang** with BPF target support, only if the eBPF balancer feature is enabled. It compiles the program at build time.
- The global allocator is mimalloc, pulled in and built by cargo, no system package needed.
