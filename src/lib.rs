//! The library behind the `yonder` command.

pub mod cli;
pub mod config;
pub mod creation_time;
pub mod daemon;
mod error;
#[cfg(has_server)]
pub mod helper;
mod ipc;
pub mod protocol;
mod replace;
#[cfg(has_server)]
mod sandbox;
pub mod server;
pub mod sync;
#[cfg(test)]
mod test_directory;
#[cfg(test)]
mod test_git;
#[cfg(test)]
mod test_moments;
#[cfg(test)]
mod test_symlink;
mod threads;
pub mod transport;
#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

/// Package version and hash of `Cargo.toml`, `Cargo.lock` and everything in `src`.
///
/// Any change to those files produces a different value, including a change to a unit test. The build
/// profile, compiler options and location of the source tree are excluded, so a debug build and a
/// release build of the same source share this value.
pub const BUILD: &str = env!("YONDER_BUILD");
