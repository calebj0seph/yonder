//! Signals to every process in a session, apart from its leader.
//!
//! The leader has to be running or not yet waited for. No other session can have its ID until then.

use std::time::Duration;

use futures_util::future::join_all;
use rustix::process::{Pid, Signal};
use tokio::time::{Instant, timeout_at};

use super::processes::{Process, in_session};

#[cfg(test)]
mod tests;

/// How long the processes have to end after `SIGTERM`, before they get `SIGKILL`.
const GRACE_PERIOD: Duration = Duration::from_secs(5);

/// Ends the processes, and returns when they are gone.
pub async fn end(leader: Pid) {
    let deadline = Instant::now() + GRACE_PERIOD;
    loop {
        let is_grace_over = Instant::now() >= deadline;
        let signalled = if is_grace_over {
            signal(leader, Signal::KILL)
        } else {
            signal(leader, Signal::TERM)
        };
        if signalled.is_empty() {
            return;
        }
        // One of them can have started another process, so we look again after this.
        let ended = join_all(signalled.iter().map(Process::ended));
        if is_grace_over {
            ended.await;
        } else {
            let _ = timeout_at(deadline, ended).await;
        }
    }
}

/// Signals the processes, and returns those that got the signal. We may not signal a process of another
/// user, such as one that `sudo` started.
pub fn signal(leader: Pid, signal: Signal) -> Vec<Process> {
    let mut processes = in_session(leader);
    processes.retain(|process| process.signal(signal).is_ok());
    processes
}
