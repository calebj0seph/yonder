//! Signalling and terminating every process in a session apart from its leader.
//!
//! The leader must still be running or not yet reaped, so no other session can reuse its ID.

use std::time::Duration;

use futures_util::future::join_all;
use rustix::process::{Pid, Signal};
use tokio::time::{Instant, timeout_at};

use super::processes::{Process, in_session};

#[cfg(test)]
mod tests;

/// Time processes have to exit after `SIGTERM` before receiving `SIGKILL`.
const GRACE_PERIOD: Duration = Duration::from_secs(5);

/// Terminates the processes it can signal in `leader`'s session (apart from `leader`) and waits for them
/// to exit.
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

        // A process can spawn another before exiting, so re-scan the session after they exit.
        let ended = join_all(signalled.iter().map(Process::ended));
        if is_grace_over {
            ended.await;
        } else {
            let _ = timeout_at(deadline, ended).await;
        }
    }
}

/// Sends `signal` to every process in `leader`'s session apart from `leader`, returning those that accepted
/// it. Processes owned by another user, such as ones started with `sudo`, cannot be signalled and are
/// omitted.
pub fn signal(leader: Pid, signal: Signal) -> Vec<Process> {
    let mut processes = in_session(leader);
    processes.retain(|process| process.signal(signal).is_ok());
    processes
}
