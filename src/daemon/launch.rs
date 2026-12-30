//! Starting the daemon in the background, independent of the command that starts it.

#[cfg(unix)]
#[path = "launch/unix.rs"]
mod platform;
#[cfg(windows)]
#[path = "launch/windows.rs"]
mod platform;

use std::{io, process::Child};

pub use platform::launch;

/// Returns the exit code of a process if it has ended (`-1` when ended by a signal), or `None` while it is
/// still running.
pub fn exit_code(process: &mut Child) -> io::Result<Option<i32>> {
    let status = process.try_wait()?;
    Ok(status.map(|status| status.code().unwrap_or(-1)))
}
