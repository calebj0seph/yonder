# Contributing to Yonder

Contributions are welcome. For a larger change, open an issue first so nobody duplicates the work.

Yonder is licensed under the [GNU Affero General Public License](LICENSE), version 3 or later, and your contributions fall under the same licence. Please don't open an issue for a security problem. Follow [SECURITY.md](SECURITY.md) instead.

## Where things are

A CLI command talks to the daemon, a background process on the client. The daemon connects to each server over SSH, where `yonder serve` does the work.

| Path | Contents |
| --- | --- |
| `src/cli` | CLI commands, help text and output |
| `src/ipc` | IPC messages between CLI commands and the daemon |
| `src/daemon` | Syncs, file watcher, flushes and server connections |
| `src/transport` | Spawning `ssh` and framing messages over its pipes |
| `src/protocol` | Protocol between the client and the server |
| `src/server` | `yonder serve`: managing the data root and applying file changes |
| `src/helper` | Server-side helper for `yonder exec` |
| `src/sandbox` | Sandboxing the server process before it reads any input |
| `src/sync` | Shared code used by both sides: paths, scans, patterns and hashes |
| `tests/ssh` | Tests over real SSH |

Unit tests live in a `tests.rs` file beside the code they test.

## Build and test

You need Rust 1.101 or later, a C compiler and git. Run the standard checks:

```sh
cargo build
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

To use your build as `yonder`, run `cargo install --path . --locked`, which puts it into `~/.cargo/bin`.

`cargo test` uses no network and no real SSH server. If you set `TMPDIR`, other users must not be able to modify that directory or any parent directory, otherwise tests fail.

`yonder serve` is only built on Linux (x86-64 and ARM64) and on macOS. Its tests are skipped on other platforms, so run the test suite on Linux too when you change `src/server`, `src/helper` or `src/sandbox`.

Some tests return early where they can't run, and `cargo test` still reports them as passed:

- Tests of files and directories that can't be read do nothing as `root`, which is the default user in many containers. Run them as another user.
- The random comparison of `.yonderignore` patterns with git's own matching needs git 2.52 or later.

On Linux kernels older than 6.12, `cannot_signal_another_process` in `tests/sandbox.rs` fails, and on kernels older than 6.2 most tests in `tests/sandbox.rs` fail. To run the sandbox tests in a musl build, you also need `musl-gcc`.

## Try your build without touching your own syncs

Point Yonder at empty configuration and state directories in one shell. Your own configuration and state stay untouched, and Yonder starts a separate daemon. On Linux and macOS:

```sh
export XDG_CONFIG_HOME=$(mktemp -d) XDG_STATE_HOME=$(mktemp -d)
```

In PowerShell:

```powershell
$try = Join-Path $env:TEMP "yonder-try-$(Get-Random)"
$env:APPDATA = "$try\config"
$env:LOCALAPPDATA = "$try\state"
```

To servers, your build is then a new client. If you try it with a server that you already use, give it a data root of its own, for example with `--root "~/yonder-try"`.

Then try your build from that shell, and stop its daemon when you're done:

```sh
cargo run -- sync list
cargo run -- daemon stop
```

## What a change needs

- **A test that fails without it.** For a bug fix, write the test first.
- **No `unsafe` code.** The compiler rejects it, apart from a few marked exceptions in `src/unix.rs` and `src/windows` that wrap operating system calls.
- **Client and server change together.** A protocol change only works when both the client and the server have it, so note in the commit message that both sides must be updated.
- **Accurate docs.** The help text is the reference for options and error codes, and the guide covers how to get things done. A test runs every line in the docs that starts with `yonder` through the real argument parser, so a renamed option in such a line causes that test to fail. The test doesn't see a command inside a sentence.

## Extra tests and Linux builds

Some tests generate random edits, faults and commands, and check that the client and server end up the same. Run more cases when you change how files are copied:

```sh
PROPTEST_CASES=1000 cargo test --lib convergence
```

The tests over real SSH are separate and need Docker:

```sh
bash tests/ssh/run.sh
```

That script builds containers with an SSH server on two Linux distributions and connects to them. It never uses your own SSH keys, configuration or agent.

On Linux, `fuzz/` has fuzz targets for the code that reads input from the other side. They need nightly Rust and `cargo-fuzz`:

```sh
cargo +nightly fuzz run frame_decoder -- -max_total_time=60
```

To build your latest commit as static Linux binaries in Docker, run `bash scripts/build-linux.sh`. It puts the binaries in `target/linux`, and you can copy one to a server as `~/.local/bin/yonder` to try your build there.
