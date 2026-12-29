//! System calls of Unix that our crates do not have in a safe form that fits. This is the only module for Unix
//! with `unsafe` code, and every function here is safe to call in any state.

use std::{fs, io};

#[cfg(has_server)]
use rustix::process::Pid;

#[cfg(all(test, has_server))]
mod tests;

/// Keeps every file that is open now, apart from the standard streams, from all programs that this process
/// starts from now on. The files stay open here.
pub fn keep_open_files() -> io::Result<()> {
    for entry in fs::read_dir("/dev/fd")? {
        let name = entry?.file_name();
        let number = name.to_str().and_then(|name| name.parse().ok());
        let Some(number @ 3_i32..) = number else {
            continue;
        };
        // SAFETY: `F_SETFD` takes a number and a flag, and neither reads nor writes our memory, so no number is
        // invalid here. For one that is closed, the call only fails. If another thread has closed the file since
        // we listed it, and opened another one with its number, that one gets a flag that the standard library
        // gives every file that it opens.
        #[expect(unsafe_code)]
        let result = unsafe { libc::fcntl(number, libc::F_SETFD, libc::FD_CLOEXEC) };
        if result == -1 {
            let error = io::Error::last_os_error();
            // The file has closed since we listed it.
            if error.raw_os_error() != Some(libc::EBADF) {
                return Err(error);
            }
        }
    }
    Ok(())
}

/// Returns the leader of the session in which a process is, or `None` when the system does not say, as for a
/// process that has gone or a leader that has no ID in our namespace.
///
/// `rustix` makes a [`Pid`] of the 0 that Linux returns for such a leader, which is undefined behaviour.
#[cfg(has_server)]
pub fn session_of(process: Pid) -> Option<Pid> {
    // SAFETY: `getsid` takes a number and returns one, and neither reads nor writes our memory. Every number is
    // valid. For one that no process has, the call only fails.
    #[expect(unsafe_code)]
    let leader = unsafe { libc::getsid(process.as_raw_pid()) };
    // It is -1 for a failure, and 0 for a leader in another namespace.
    (leader > 0).then(|| Pid::from_raw(leader))?
}
