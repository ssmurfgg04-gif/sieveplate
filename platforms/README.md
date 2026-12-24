# platforms

Things built **on or below** the sieveplate runtime that most people using
it never need: a bootable OS image, a microVM launcher and the seL4 port
target. They are kept apart from the runtime on purpose:

- **Own Cargo workspace and `Cargo.lock`.** Building or testing the repo
  root never touches them, and their dependencies are not in the runtime's.
- **Runtime from crates.io.** `os/` depends on `sieveplate-* = "1"` like any
  other project, not on `../crates`.
- **Own checks:** [`platforms.yml`](../.github/workflows/platforms.yml) runs
  when something here changes, weekly, and when a release bumps the root
  `Cargo.toml`. It also boots the OS with this checkout's runtime
  crates in place of the published ones, so a runtime change that would
  break the OS shows up before users of the next release see it.

| part | what it is | state |
|---|---|---|
| [`os/`](os) | `sieveplate-os`: static Rust PID 1, `spore` package manager, image builder | boots under QEMU in CI |
| [`microvm/`](microvm) | `sieveplate-microvm`: Firecracker / cloud-hypervisor launch configs and detection | config-tested; no VM boot is tested |
| [`sel4/`](sel4) | seL4 / Microkit port target (C, not a Cargo crate) | build and boot smoke test in CI |

```bash
cd platforms
cargo test            # os and microvm
./use-local-runtime.sh   # optional: build against ../crates (edits Cargo.toml and Cargo.lock)
```

## The bootable OS

| | how | proven by |
|---|---|---|
| Bootable OS | Real Arch kernel + our static Rust **PID 1**; mounts, DHCP, cell grid, SIEVE1 loopback link, clean poweroff | milestones asserted in `platforms.yml` |
| Cells survive a reboot | Cell state on a virtio-blk disk: `CELL-CREATED` → reboot → `CELL-RESTORED` | same |
| Arch package installs | **`spore`**: fetches real `.pkg.tar.zst` from the official mirrors, checks each against the repo database's SHA-256 (the database's PGP signature is not verified: demo use only), resolves deps/provides/constraints, extracts with tar metadata, records a local db. Installs and runs `ripgrep` inside the boot demo | same |

Boot it yourself (Linux, with a musl toolchain and QEMU):

```bash
cd platforms
cargo build -p sieveplate-os --target x86_64-unknown-linux-musl --release
target/x86_64-unknown-linux-musl/release/sieve-os mkimage --out ./os-image \
  --init target/x86_64-unknown-linux-musl/release/sieve-os
qemu-system-x86_64 -m 1024 -nographic -no-reboot \
  -kernel ./os-image/vmlinuz -initrd ./os-image/initramfs.cpio \
  -append "console=ttyS0 sieve-pkg=ripgrep" \
  -netdev user,id=n0 -device virtio-net-pci,netdev=n0
```

## The microVM launcher

A standalone library: it generates the Firecracker config, finds an
installed hypervisor, and starts a VM only where the binary, `/dev/kvm` and
the kernel image exist. Otherwise it returns an error naming what is missing.

It is **not a cell isolation level**. Earlier docs listed
`isolation = "microvm"`, but the runtime never implemented it; the levels
are `thread`, `process` and `wasm`.

Versions 0.1.1 to 1.0.0 stay on crates.io. It is no longer published with
the runtime.
