//! Processes through their IDs.

use std::{
    ffi::OsString, os::fd::AsFd, os::unix::ffi::OsStringExt, path::PathBuf, thread, time::Duration,
};

use rustix::{
    fs::getpath,
    io::{self, Errno},
    process::{Pid, Signal, kill_process},
};
use tokio::time::sleep;

use crate::unix::{process_ids, session_of};

/// How often we look whether a process has ended.
const INTERVAL: Duration = Duration::from_millis(50);

/// A process that was in a session. Another process that gets its ID later is not in that session.
pub struct Process {
    id: Pid,
    leader: Pid,
}

impl Process {
    pub fn signal(&self, signal: Signal) -> io::Result<()> {
        if self.is_in_session() {
            kill_process(self.id, signal)
        } else {
            Err(Errno::SRCH)
        }
    }

    /// Waits until the process has ended.
    pub async fn ended(&self) {
        while self.is_in_session() {
            sleep(INTERVAL).await;
        }
    }

    fn is_in_session(&self) -> bool {
        session_of(self.id) == Some(self.leader)
    }
}

/// Returns the running processes of a session, without its leader.
pub fn in_session(leader: Pid) -> Vec<Process> {
    // Without the list, the programs would seem to have ended. The reason can go away, but we do not wait for ever.
    let ids = (0..5).find_map(|_| {
        let ids = process_ids().inspect_err(|_| thread::sleep(INTERVAL));
        ids.ok()
    });
    let others = ids.into_iter().flatten().filter(|id| *id != leader);
    let processes = others.map(|id| Process { id, leader });
    processes.filter(Process::is_in_session).collect()
}

/// Returns the path that leads to an open directory now. It is empty when the directory was deleted, and then no
/// program can start there.
pub fn path_of(directory: impl AsFd) -> PathBuf {
    let path = getpath(directory).unwrap_or_default();
    OsString::from_vec(path.into_bytes()).into()
}
