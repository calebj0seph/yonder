//! Starting the daemon in the background, independent of the command that starts it.

#[cfg(unix)]
#[path = "launch/unix.rs"]
mod platform;
#[cfg(windows)]
#[path = "launch/windows.rs"]
mod platform;

pub use platform::{Process, exit_code, launch};
