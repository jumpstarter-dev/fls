# fls-wh — the remote write head

`fls-wh` is a small C program that runs on a remote system (QNX and Linux
today; extensible to others, e.g. a U-Boot command talking over the network)
and writes framed commands to a raw block device (e.g. `/dev/emmc0`). It is
the remote counterpart of the local writer in `src/fls/block_writer.rs`
(which uses `O_DIRECT` on Linux/macOS). QNX has no `O_DIRECT`, so durability
comes from an explicit `SYNC` (`fdatasync`; `fsync` on macOS, which has no
`fdatasync`).

## Usage

```
./flswh-<arch>-<os> <device> [--ro <partition>]... [--reboot]
```

Opens `<device>` (`O_RDWR`), reports its size (`READY`), then reads framed
commands from stdin and writes them to the device, emitting framed records to
stdout. Intended to be driven by a remote client (e.g. over SSH). QUIT or
EOF exits.
Device I/O errors are reported (`ERR`), after which the write head exits;
the client treats any `ERR` as fatal.

Linux-only options (elsewhere they're rejected with `ERR` before `READY`):

- `--ro <partition>`: before `READY`, set the kernel read-only flag
  (`BLKROSET`) on that block device, typically a still-mounted partition of
  `<device>`. The running kernel then can't write cached state of the old
  filesystem over the new image. Failure is an `ERR` (op 0) before anything is
  written. The flags are cleared on exit if nothing was written.
- `--reboot`: if the session ends with `QUIT` right after a successful `SYNC`,
  send `DONE`, wait for stdin to close, then `sync` and reboot using raw system
  calls (no libc: it may be mapped from the filesystem just replaced). Exits 1
  if the reboot call fails.

## Protocol

Frame (both directions): `[magic:4][opcode:1][payload_len:u32 LE][payload]`,
little-endian throughout. The magic (`FLSW`) is a sync header: the reader
scans for it to resync after any corruption.

| | opcode | | opcode |
|---|---|---|---|
| **Requests** | `DATA 0x01` `SEEK 0x03` `SYNC 0x04` `QUIT 0x05` `READ 0x06` `ZERO 0x09` `SIZE 0x0a` | **Responses** | `READY 0x81` `OK 0x82` `PROG 0x83` `ERR 0x84` `DONE 0x85` `READ_DATA 0x86` `SIZE 0x89` |
| **Reserved** | `AUTH 0x07` `HELLO 0x08` | | `AUTH_RESULT 0x87` `HELLO 0x88` |

The `READY` payload is `version:u8 + size:u64` (total device bytes, measured
at open); the protocol version is currently 1. `DATA` is
`size:u32 + content + crc:u32` (CRC32-IEEE, capped at 8 MiB); the payload is
staged and CRC-validated before the device is written, so a corrupt chunk
leaves no bytes behind.
`READ` is `len:u64` (reads from the current offset, advances it, capped at
1 MiB) and returns `READ_DATA` with the bytes. `ZERO` is `len:u64` — writes
that many zeros from the current offset and advances it, sending only the 8
length bytes over the wire (for filling regions without transferring bytes).

`SIZE` has no request payload and returns `SIZE 0x89` with `size:u64` (the
same total device bytes measured at open), without changing the cursor. If
the size could not be determined, it returns `ERR` with the original errno;
the startup `READY` uses zero for unknown size.
Before writing an image, the client can use `READY` or `SIZE` to check
`image_size <= device_size - write_offset` after checking that
`write_offset <= device_size`. For sparse images, compare the expanded size.

## Build

Binaries are named `flswh-<arch>-<os>` (matching the `fls` artifact scheme):

- **QNX aarch64** (cross): `make` (or `make -C remote` from the repo root) → `flswh-aarch64-qnx7`. Needs an aarch64 cross gcc toolchain (the Makefile's `aarch64-elf-gcc` + `ld.lld` names map to any gcc cross toolchain; `make container-build` uses Fedora's in a container).
- **Linux aarch64 + 32-bit arm** (cross): `make linux` → `flswh-aarch64-linux`, `flswh-arm-linux`. These are the QNX-style **stub builds** (below). Needs the cross toolchains (Debian/Ubuntu: `gcc-aarch64-linux-gnu binutils-aarch64-linux-gnu gcc-arm-linux-gnueabihf binutils-arm-linux-gnueabihf`; Fedora: same package names) plus `python3` (for `stubs/so_stub.py`). Override tools with `CC_AARCH64_LINUX=` / `CC_ARM_LINUX=` / `STUB_LD_AARCH64=` / `STUB_LD_ARM=`.
- **Linux x86_64**: `make native` on an x86_64 Linux host → `flswh-x86_64-linux` — the classic dynamic build; x86_64 targets have modern glibc, so the stub treatment is not needed there.
- **Native** (host, incl. macOS): `make native` → `flswh-<arch>-<os>` (e.g. `flswh-aarch64-darwin`). Uses the system compiler and system headers, no stubs.

### How the Linux stub builds work

Same philosophy as the QNX build: a custom entry point (`start.S` on aarch64 —
the Linux process stack layout matches QNX's — and `start-linux-arm.S` on
32-bit arm) plus an **unversioned stub libc** (`stubs/libc_linux{64,32}.min.json`
→ `so_stub.py`; SONAME `libc.so.6`, the ~10 symbols the write head actually
uses). The target's dynamic linker resolves those symbols against the real
libc at runtime. The resulting binary carries **no glibc versioned symbol
references at all**, so it starts on any glibc — including 2.33-era libc on
old embedded BSPs — and stays in the low tens of KiB.

`make linux-static` builds crt-based **static** variants
(`flswh-<arch>-linux-static`): no runtime libc/loader dependency at all, for
self-flashing where the target rootfs may be overwritten during the flash.
`make linux-dynamic` builds the legacy crt-based **dynamic** variants
(`flswh-<arch>-linux-dynamic`) — see the glibc trap below.

On small-RAM targets, consider bounding the client's write window
(`fls from-url --write-buffer-size 16 ...`) so the in-flight pipeline stays
proportionate to the target's memory.

### Size

| artifact | build | size |
|---|---|---|
| `flswh-arm-linux` | stub (Ubuntu 24.04 cross gcc) | **8.9 KiB** |
| `flswh-x86_64-linux` | native gcc, dynamic | **10.9 KiB** |
| `flswh-aarch64-linux` | stub (Ubuntu 24.04 cross gcc) | **65.2 KiB** |
| `flswh-aarch64-qnx7` | QNX stubs + target libc | 67.6 KiB |
| `flswh-arm-linux-dynamic` | crt dynamic (legacy) | 9.4 KiB |
| `flswh-aarch64-linux-dynamic` | crt dynamic (legacy) | 65.9 KiB |
| `flswh-arm-linux-static` | `make linux-static` | 333 KiB |
| `flswh-aarch64-linux-static` | `make linux-static` | 520 KiB |

All Linux/native heads are built `-Os` with section GC, stripping, no stack
protector and no FORTIFY; CI fails the build if one exceeds 256 KiB.

### The glibc version trap (and why the stubs)

A crt-based dynamic binary links against the *build machine's* glibc and
picks up its versioned symbols — above all `__libc_start_main@GLIBC_2.34`
(glibc 2.34 merged libpthread/libdl into libc). On a target with an *older*
glibc it fails to start:

```
/tmp/fls-wh: /lib/libc.so.6: version `GLIBC_2.34' not found
```

Real-world example: an Allwinner T113-S3 board (armv7l) running a Buildroot
BSP with **glibc 2.33** — one release short of what an Ubuntu 24.04 cross
build requires. Industrial/embedded targets commonly lag (Buildroot/Yocto
BSPs on glibc ≤2.33 are everywhere).

The stub builds are immune: their libc references are unversioned, so the
target's loader binds them to whatever libc it has. For self-flashing (where
the rootfs may be overwritten mid-flash and the target's libc pages could in
theory be re-read from overwritten blocks), use `make linux-static` or the
released `-static` assets via `--wh-bin`. The trap in the legacy dynamic
builds produces a clear immediate error, not a wrong write.

### 32-bit targets and devices larger than 4 GiB

`fls-wh.c` defines `_FILE_OFFSET_BITS=64` (and the Makefile passes it too).
On 32-bit targets this is required: without it `off_t` is 32-bit and
`lseek(fd, 0, SEEK_END)` fails with `EOVERFLOW` on block devices larger
than 4 GiB — the startup `READY`/`SIZE` would report errno 75 and the flash
would abort. Do not remove the define.

### Platform mapping (client-side selection)

The client probes the remote with `uname` and picks the matching embedded
artifact:

| remote `uname -s` | arch (`uname -p`/`-m`) | release | artifact |
|---|---|---|---|
| QNX | `aarch64`/`aarch64le`/`arm64` | 7.x | `flswh-aarch64-qnx7` |
| Linux | `aarch64`, `arm64` | any | `flswh-aarch64-linux` |
| Linux | `armv7l`, `armv6l`, `armhf`, `arm` (hard-float assumed) | any | `flswh-arm-linux` |
| Linux | `x86_64`, `amd64` | any | `flswh-x86_64-linux` |
| Darwin | `aarch64`, `x86_64` | any | `flswh-*-darwin` (built natively on a Mac host) |

Anything else (or an artifact that was not embedded at build time) fails
with a message pointing at `--wh-bin`.

## Test

`python3 test.py` — builds the source with the system compiler, drives it with
a framed command script against a temp file, and asserts the records and bytes.

To drive a prebuilt (e.g. cross-built stub) head through the same suite —
under qemu or in a matching-arch container:

```
FLS_WH_BIN=remote/flswh-aarch64-linux FLS_WH_RUNNER=qemu-aarch64 python3 test.py
```

`FLS_WH_BIN` skips the build step; `FLS_WH_RUNNER` is an optional command
prefix (omit it when the binary runs natively). The fault-injection phase
always builds its own host binary, so a host C compiler must be available.
