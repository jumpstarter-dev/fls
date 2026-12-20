# fls-wh — a block-device write head.
#
# Built from:
#   - this source (fls-wh.c, start.S)
#   - standard C/POSIX headers (include/)
#   - a minimal JSON symbol manifest (stubs/*.min.json)  <- source of truth
#   - open tooling: aarch64-elf-gcc (GCC) + ld.lld (LLVM) + stubs/so_stub.py
#
# The stub .so files are build artifacts (gitignored). At runtime, the
# target's dynamic linker resolves the SONAME (libc.so.5) to the library
# present on the system.
#
# Linux write heads (`make linux`) are built the QNX way: a custom entry
# point plus an unversioned stub libc (SONAME libc.so.6) that the target's
# loader resolves against the real libc at runtime. The binaries carry no
# glibc versioned symbol references at all, so they run on any glibc
# target — and stay in the low tens of KiB (-Os, section GC, stripping).
# `make linux-static` links statically instead (no runtime libc/loader
# dependency — useful when flashing a device whose rootfs may be
# overwritten during the flash); `make linux-dynamic` is the legacy crt
# build (glibc version trap applies — see README).
#
# Container build: `make container-build` builds the Containerfile with
# podman and runs the whole build inside it (fedora + cross toolchain).
#
# `make help` prints this file's `##`-annotated targets, grouped by
# `##@` section headers.

CC      := aarch64-elf-gcc
LD      := ld.lld
CFLAGS  := -I include -DFLS_WH_QNX
LDFLAGS := -dynamic-linker /usr/lib/ldqnx-64.so.2
STUBDIR := stubs

CONTAINER ?= podman
IMAGE     ?= fls-wh-builder

# Size-optimized flags for the Linux/native write heads.
# -D_FILE_OFFSET_BITS=64 is also set in fls-wh.c itself (belt and braces):
# 32-bit targets need it or lseek(SEEK_END) overflows on devices > 4 GiB.
# -fno-stack-protector keeps the heads free of __stack_chk_* dependencies
# (and smaller); they are tiny single-purpose tools.
# -U_FORTIFY_SOURCE/-D_FORTIFY_SOURCE=0 disables glibc FORTIFY: Ubuntu's
# gcc enables it by default, rewriting read()/write() into __read_chk()
# etc., which neither the stub manifests nor the tiny heads need (the
# write head stages and CRC-validates every chunk itself).
SIZE_CFLAGS := -Os -D_FILE_OFFSET_BITS=64 -fno-stack-protector \
	-U_FORTIFY_SOURCE -D_FORTIFY_SOURCE=0 \
	-ffunction-sections -fdata-sections
SIZE_LDFLAGS := -Wl,--gc-sections -Wl,--as-needed -Wl,-s
STATIC_LDFLAGS := -static -Wl,-s

# Cross toolchains for the Linux write heads (override on the command line
# or via the environment, e.g. make CC_ARM_LINUX=arm-linux-gnueabihf-gcc).
CC_AARCH64_LINUX ?= aarch64-linux-gnu-gcc
CC_ARM_LINUX    ?= arm-linux-gnueabihf-gcc
STUB_LD_AARCH64 ?= aarch64-linux-gnu-ld
STUB_LD_ARM     ?= arm-linux-gnueabihf-ld

# host arch/os for the native binary name (flswh-<arch>-<os>)
UNAME_M := $(shell uname -m)
UNAME_S := $(shell uname -s)
NATIVE_ARCH := $(if $(filter arm64,$(UNAME_M)),aarch64,$(UNAME_M))
NATIVE_OS   := $(if $(filter Darwin,$(UNAME_S)),darwin,$(if $(filter Linux,$(UNAME_S)),linux,$(UNAME_S)))
NATIVE_BIN  := flswh-$(NATIVE_ARCH)-$(NATIVE_OS)

# macOS ld does not know the GNU section-GC / as-needed flags
ifeq ($(NATIVE_OS),darwin)
NATIVE_SIZE_LDFLAGS := -Wl,-dead_strip -Wl,-s
else
NATIVE_SIZE_LDFLAGS := $(SIZE_LDFLAGS)
endif

.PHONY: all clean stubs native linux linux-dynamic linux-static container container-build test help

##@ build
all: flswh-aarch64-qnx7 ## build fls-wh for QNX aarch64 (default)

flswh-aarch64-qnx7: fls-wh.o start.o stubs ## link the QNX aarch64 binary
	$(LD) -o $@ fls-wh.o start.o -L$(STUBDIR) -l:libc.min.so_stub.so $(LDFLAGS)

##@ linux write heads
# `make linux` produces the QNX-style stub builds: custom entry + an
# unversioned stub libc (SONAME libc.so.6, resolved by the target's loader
# at runtime). The binaries carry NO glibc versioned symbol references, so
# they run on any glibc target — the crt-based dynamic builds reference
# __libc_start_main@GLIBC_2.34+ and fail to start on older embedded libc.
linux: flswh-aarch64-linux flswh-arm-linux ## cross-build the Linux stub write heads (aarch64 + 32-bit arm; x86_64 comes from `native`)

flswh-aarch64-linux: fls-wh.c start.S $(STUBDIR)/libc_linux64.so_stub.so ## Linux aarch64 stub write head
	$(CC_AARCH64_LINUX) $(SIZE_CFLAGS) fls-wh.c start.S -nostartfiles \
		-L$(STUBDIR) -l:libc_linux64.so_stub.so -o $@ $(SIZE_LDFLAGS)

flswh-arm-linux: fls-wh.c start-linux-arm.S $(STUBDIR)/libc_linux32.so_stub.so ## Linux 32-bit arm hard-float stub write head
	$(CC_ARM_LINUX) $(SIZE_CFLAGS) fls-wh.c start-linux-arm.S -nostartfiles \
		-L$(STUBDIR) -l:libc_linux32.so_stub.so -o $@ $(SIZE_LDFLAGS)

$(STUBDIR)/libc_linux64.so_stub.so: $(STUBDIR)/libc_linux64.min.json $(STUBDIR)/so_stub.py
	STUB_CC=$(CC_AARCH64_LINUX) STUB_LD=$(STUB_LD_AARCH64) \
		python3 $(STUBDIR)/so_stub.py $< -o $@

$(STUBDIR)/libc_linux32.so_stub.so: $(STUBDIR)/libc_linux32.min.json $(STUBDIR)/so_stub.py
	STUB_CC=$(CC_ARM_LINUX) STUB_LD=$(STUB_LD_ARM) \
		python3 $(STUBDIR)/so_stub.py $< -o $@

# crt-based variants. `linux-static` has no runtime libc dependency (use it
# when flashing a device whose rootfs may be overwritten during the flash);
# `linux-dynamic` is the legacy crt build (glibc version trap applies — see
# README). x86_64 targets have modern glibc; use `native` there.
linux-dynamic: flswh-aarch64-linux-dynamic flswh-arm-linux-dynamic ## crt-based dynamic variants (legacy)
linux-static: flswh-aarch64-linux-static flswh-arm-linux-static ## crt-based static variants (self-flash safe)

flswh-aarch64-linux-dynamic: fls-wh.c
	$(CC_AARCH64_LINUX) $(SIZE_CFLAGS) $< -o $@ $(SIZE_LDFLAGS)

flswh-arm-linux-dynamic: fls-wh.c
	$(CC_ARM_LINUX) $(SIZE_CFLAGS) $< -o $@ $(SIZE_LDFLAGS)

flswh-aarch64-linux-static: fls-wh.c
	$(CC_AARCH64_LINUX) $(SIZE_CFLAGS) $< -o $@ $(STATIC_LDFLAGS)

flswh-arm-linux-static: fls-wh.c
	$(CC_ARM_LINUX) $(SIZE_CFLAGS) $< -o $@ $(STATIC_LDFLAGS)

native: $(NATIVE_BIN) ## build fls-wh for the host (system compiler, no stubs)

# On an aarch64 Linux host the native artifact name is the stub target's
# (flswh-aarch64-linux), so `native` builds that instead of a second recipe.
ifeq ($(filter $(NATIVE_BIN),flswh-aarch64-linux flswh-arm-linux),)
$(NATIVE_BIN): fls-wh.c
	cc $(SIZE_CFLAGS) $< -o $@ $(NATIVE_SIZE_LDFLAGS)
endif

# build the minimal stub .so from the minimal JSON (artifacts, gitignored)
stubs: ## build the stub .so files from the JSON manifests
	python3 stubs/so_stub.py $(STUBDIR)/libc.min.json -o $(STUBDIR)/libc.min.so_stub.so

fls-wh.o: fls-wh.c
	$(CC) $(CFLAGS) -c $< -o $@

start.o: start.S
	$(CC) -c $< -o $@

clean: ## remove all build artifacts
	rm -f flswh-* fls-wh.o start.o $(STUBDIR)/*.so_stub.so*

##@ test
test: ## native test: build with the system compiler, run, assert
	python3 test.py

##@ container (podman)
container: ## build the fedora container image
	$(CONTAINER) build -t $(IMAGE) .

container-build: container ## build fls-wh inside the container (GNU ld)
	$(CONTAINER) run --rm -v $(PWD):/src -w /src $(IMAGE) make \
	LD=aarch64-linux-gnu-ld STUB_LD=aarch64-linux-gnu-ld

help: ## show this help
	@awk 'BEGIN {FS = ":.*##"} \
		/^##@/ { printf "\n\033[1;33m%s\033[0m\n", substr($$0, 5) } \
		/^[a-zA-Z0-9_-]+:.*##/ { printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)
