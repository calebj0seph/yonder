//! The library behind the `yonder` command.

mod advice;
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
pub mod transport;
#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

/// The version, and a hash of `Cargo.toml`, `Cargo.lock` and everything in `src`.
///
/// Any change to those files gives another value, even one to a unit test. The profile, the compiler
/// options and the place of the source code do not count, so a debug and a release build of the same
/// source share the value.
pub const BUILD: &str = env!("YONDER_BUILD");
