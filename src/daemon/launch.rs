//! Starting the daemon in the background, independent of the command that starts it.
//!
//! The process that [`launch`] starts is not the daemon but its parent, which
//! [`run_launcher`](super::run_launcher) describes.

#[cfg(unix)]
#[path = "launch/unix.rs"]
mod platform;
#[cfg(windows)]
#[path = "launch/windows.rs"]
mod platform;

pub use platform::{Process, exit_code, launch};
