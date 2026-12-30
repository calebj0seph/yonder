//! Linux process inspection and signalling via `/proc` and pidfds.

use std::{
    fs,
    os::fd::{AsFd, AsRawFd, OwnedFd},
    path::PathBuf,
};

use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    io,
    process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal},
};
use tokio::io::{Interest, unix::AsyncFd};

use crate::unix::session_of;

/// A handle to a specific process, remaining distinct even after it exits and another process reuses its PID.
pub struct Process(AsyncFd<OwnedFd>);

impl Process {
    /// Tokio replaced this method with an `unsafe` one because some types can close their file descriptor
    /// early or return a different one. [`OwnedFd`] does neither.
    #[expect(deprecated)]
    fn new(handle: OwnedFd) -> std::io::Result<Self> {
        AsyncFd::with_interest(handle, Interest::READABLE).map(Self)
    }

    pub fn signal(&self, signal: Signal) -> io::Result<()> {
        pidfd_send_signal(&self.0, signal)
    }

    /// Waits until the process has ended.
    pub async fn ended(&self) {
        // A pidfd becomes readable when its process exits.
        let _ = self.0.readable().await;
    }
}

/// Returns the running processes in `leader`'s session, excluding `leader`. Some processes are omitted if
/// there are more of them than open file descriptors this process is allowed.
pub fn in_session(leader: Pid) -> Vec<Process> {
    let entries = fs::read_dir("/proc").into_iter().flatten().flatten();
    let ids = entries.filter_map(|entry| Pid::from_raw(entry.file_name().to_str()?.parse().ok()?));
    let members = ids.filter(|id| *id != leader && session_of(*id) == Some(leader));

    members
        .filter_map(|id| {
            let handle = pidfd_open(id, PidfdFlags::empty()).ok()?;
            // Another process could have reused `id` since we checked. Once opened, `handle` refers either to
            // the process currently holding `id` or to one that has already exited.
            let is_still_member = session_of(id) == Some(leader);
            if !is_still_member || has_ended(&handle) {
                return None;
            }

            Process::new(handle).ok()
        })
        .collect()
}

/// Returns whether a process and all of its threads have exited, even while its PID is still held until its
/// parent reaps it.
///
/// The state in `/proc` reflects only the main thread, which can exit before other threads.
fn has_ended(handle: &OwnedFd) -> bool {
    let mut handle = [PollFd::new(handle, PollFlags::IN)];
    poll(&mut handle, Some(&Timespec::default())).is_ok_and(|count| count > 0)
}

/// Returns a `/proc` path to an open directory, regardless of where it has been moved. Any process of the
/// same user can use it while this process keeps the directory open.
pub fn path_of(directory: impl AsFd) -> PathBuf {
    let number = directory.as_fd().as_raw_fd();
    format!("/proc/{}/fd/{number}", std::process::id()).into()
}
