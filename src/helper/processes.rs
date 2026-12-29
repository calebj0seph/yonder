//! What each system does in its own way about processes. This is the module that another system replaces.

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

/// A process, even after it has ended and another one has its ID.
pub struct Process(AsyncFd<OwnedFd>);

impl Process {
    /// Tokio replaced this function by an `unsafe` one, because some types can close their file early or
    /// return another one. An [`OwnedFd`] does neither.
    #[expect(deprecated)]
    fn new(handle: OwnedFd) -> std::io::Result<Self> {
        AsyncFd::with_interest(handle, Interest::READABLE).map(Self)
    }

    pub fn signal(&self, signal: Signal) -> io::Result<()> {
        pidfd_send_signal(&self.0, signal)
    }

    /// Waits until the process has ended.
    pub async fn ended(&self) {
        // The handle becomes readable then.
        let _ = self.0.readable().await;
    }
}

/// Returns the running processes of a session, without its leader. It leaves some out when they are more
/// than the files that this process may have open.
pub fn in_session(leader: Pid) -> Vec<Process> {
    let entries = fs::read_dir("/proc").into_iter().flatten().flatten();
    let ids = entries.filter_map(|entry| Pid::from_raw(entry.file_name().to_str()?.parse().ok()?));
    let members = ids.filter(|id| *id != leader && session_of(*id) == Some(leader));
    let open = members.filter_map(|id| {
        let handle = pidfd_open(id, PidfdFlags::empty()).ok()?;
        // Another process could have got the ID since we looked. From here on, the handle either stands for
        // the process that has the ID now, or for one that has ended.
        (session_of(id) == Some(leader) && !has_ended(&handle))
            .then(|| Process::new(handle).ok())?
    });
    open.collect()
}

/// Whether a process has ended, with all its threads. It keeps its ID until its parent waits for it.
///
/// The state in `/proc` is that of the main thread, which can end before the others.
fn has_ended(handle: &OwnedFd) -> bool {
    let mut handle = [PollFd::new(handle, PollFlags::IN)];
    poll(&mut handle, Some(&Timespec::default())).is_ok_and(|count| count > 0)
}

/// Returns a path that leads to an open directory, wherever that is now. A child process can use it until
/// it starts another program.
pub fn path_of(directory: impl AsFd) -> PathBuf {
    let number = directory.as_fd().as_raw_fd();
    format!("/proc/self/fd/{number}").into()
}
