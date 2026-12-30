#!/usr/bin/env bash
# Builds the Linux binaries, which run on every distribution, and prints their SHA-256 checksums.
# Usage: scripts/build-linux.sh [directory] (default: target/linux).
# Requires Docker. Builds the latest commit (`HEAD`), ignoring uncommitted changes.
set -euo pipefail
cd "$(dirname "$0")/.."
output=${1:-target/linux}
image=rust:1.101-slim-trixie@sha256:dd77d35fe86fff5409f650e7af7a216f5d9aa7b13ce1f28d2c964335b6aacb4c
mkdir -p "$output"
# Prevent Git Bash on Windows from converting paths in the arguments.
export MSYS_NO_PATHCONV=1

git archive HEAD | docker run --rm -i --platform linux/amd64 "$image" bash -c '
  set -euo pipefail
  mkdir /yonder && cd /yonder && tar -xmf -
  {
    dpkg --add-architecture arm64
    apt-get update
    apt-get install -y --no-install-recommends musl-tools gcc-aarch64-linux-gnu libc6-dev-arm64-cross musl-dev:arm64 \
      qemu-user
    rustup target add x86_64-unknown-linux-musl aarch64-unknown-linux-musl
    # C code in our crates must use musl headers instead of glibc headers.
    specs=-specs=/usr/lib/aarch64-linux-musl/musl-gcc.specs
    export CC_aarch64_unknown_linux_musl=aarch64-linux-gnu-gcc
    export CFLAGS_aarch64_unknown_linux_musl=$specs
    export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=aarch64-linux-gnu-gcc
    # Rust links this target at a fixed address. With `-static-pie` alone, the binary would crash at startup,
    # so GCC must also choose the start code, and the linker then needs the Rust `libunwind` directory.
    libraries=$(rustc --print sysroot)/lib/rustlib/aarch64-unknown-linux-musl/lib/self-contained
    flags="-C link-self-contained=no -C link-arg=-static-pie -C link-arg=$specs -L native=$libraries"
    export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_RUSTFLAGS=$flags
    export CARGO_PROFILE_RELEASE_STRIP=symbols
    cargo build --release --locked --target x86_64-unknown-linux-musl --target aarch64-unknown-linux-musl
    for architecture in x86_64 aarch64; do
      program=/tmp/yonder-linux-$architecture
      cp "target/$architecture-unknown-linux-musl/release/yonder" "$program"
      # Verify that the binary is PIE with RELRO, has a non-executable stack, and starts.
      readelf -hlW "$program" > /tmp/headers
      grep "Type: *DYN" /tmp/headers
      grep GNU_RELRO /tmp/headers
      grep "GNU_STACK.* RW " /tmp/headers
      "qemu-$architecture" "$program" --version
    done
  } >&2
  cd /tmp
  # Compute checksums in the container because macOS has no `sha256sum`.
  sha256sum yonder-linux-* > SHA256SUMS
  tar -cf - yonder-linux-* SHA256SUMS
' | tar -xf - -C "$output"
cat "$output/SHA256SUMS"
