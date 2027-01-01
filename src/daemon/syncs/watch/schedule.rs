//! Scheduling when automatic flushes run for one sync copy on one server.

use std::time::Duration;

use tokio::time::Instant;

#[cfg(test)]
mod tests;

/// Quiet period after the last local change before an automatic flush runs, batching rapid edits together.
pub const PAUSE: Duration = Duration::from_millis(500);

/// Quiet period that is enough after fewer than [`MANY_CHANGES`], because the user has only saved a few
/// files.
pub const SHORT_PAUSE: Duration = Duration::from_millis(100);

/// Number of uncopied changes that a build or a checkout soon exceeds. Saving a file counts as a few changes.
const MANY_CHANGES: u64 = 20;

/// Maximum time to wait for a quiet period after the first uncopied change.
pub const LONGEST_WAIT: Duration = Duration::from_secs(5);

/// Minimum and maximum rest period after a flush. The rest is twice the flush duration, clamped to this
/// range so quick flushes do not spin the CPU and large uploads do not delay the next edit for too long.
pub const SHORTEST_REST: Duration = Duration::from_millis(500);
pub const LONGEST_REST: Duration = Duration::from_secs(10);

/// Minimum rest period after a flush that followed soon after the rest from another one. Otherwise a program
/// that keeps changing files would cause a flush about twice a second.
pub const SHORTEST_REPEATED_REST: Duration = Duration::from_secs(2);

/// Initial and maximum retry delay after a failure. Each consecutive retry doubles the delay.
pub const FIRST_RETRY: Duration = Duration::from_secs(15);
pub const LAST_RETRY: Duration = Duration::from_secs(5 * 60);

/// Minimum interval between restarting a watcher after lost events. A build can drop events continuously,
/// and each restart has to re-watch every directory.
pub const REPAIR_INTERVAL: Duration = Duration::from_secs(60);

/// Base wait since the last successful comparison before the daemon checks a watched copy again. Without
/// this check, a change missed by the watcher or daemon would wait until the next local change. Tests of
/// other behaviour disable it because it is a safety net that can hide missed-change bugs.
pub const CHECK_INTERVAL: Duration = Duration::from_secs(10 * 60);

/// Returns the next retry delay after `previous`, or [`FIRST_RETRY`] if `previous` is `None`.
pub fn next_retry(previous: Option<Duration>) -> Duration {
    previous.map_or(FIRST_RETRY, |previous| {
        (previous * 2).clamp(FIRST_RETRY, LAST_RETRY)
    })
}

/// Outcome of an automatic flush or a lost connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    UpToDate,
    Failed,

    /// The connection ended outside a flush. A new local change can reconnect without waiting for the retry
    /// delay.
    Lost,

    /// Connecting failed. New local changes still wait at least [`FIRST_RETRY`], because an SSH server can
    /// block an address after a few failed connection attempts.
    Unreachable,
}

/// Tracks when the next automatic flush is due. Change counts come from [`Changes`](super::changes::Changes).
#[derive(Default)]
pub struct Schedule {
    waiting: Option<Waiting>,
    rest_until: Option<Instant>,
    failure: Option<Failure>,
}

/// Uncopied changes waiting for a quiet period before flushing.
struct Waiting {
    /// The server's `copied` count when waiting started. If a command advances it, the wait resets.
    copied: u64,
    count: u64,
    first: Instant,
    last: Instant,
}

struct Failure {
    /// Change count at the start of the failed attempt.
    count: u64,
    at: Instant,
    retry: Duration,
    ending: Ending,
}

impl Schedule {
    /// Returns when the next automatic flush is due, or `None` if `count <= copied`. `count` is the current
    /// change count and `copied` is the count already copied to the server. Call this whenever `count` grows.
    pub fn due(&mut self, count: u64, copied: u64) -> Option<Instant> {
        let now = Instant::now();

        if count <= copied {
            self.waiting = None;
            self.failure = None;
            return None;
        }

        let failure = self.failure.as_ref();
        if let Some(failure) = failure.filter(|failure| failure.count == count) {
            return Some(failure.at + failure.retry);
        }

        let waiting = match &mut self.waiting {
            Some(waiting) if waiting.copied == copied => waiting,
            waiting => waiting.insert(Waiting {
                copied,
                count,
                first: now,
                last: now,
            }),
        };

        if waiting.count != count {
            waiting.count = count;
            waiting.last = now;
        }

        let pause = if count - copied < MANY_CHANGES {
            SHORT_PAUSE
        } else {
            PAUSE
        };
        let mut due = (waiting.last + pause).min(waiting.first + LONGEST_WAIT);
        if let Some(rest) = self.rest_until {
            due = due.max(rest);
        }
        if let Some(failure) = failure.filter(|failure| failure.ending == Ending::Unreachable) {
            due = due.max(failure.at + FIRST_RETRY);
        }

        Some(due)
    }

    /// Records the outcome of a flush that began at `started` with change count `count`, or of a lost
    /// connection at the current change count.
    pub fn finish(&mut self, started: Instant, count: u64, ending: Ending) {
        let now = Instant::now();

        if ending != Ending::Lost {
            let is_repeated = self.rest_until.is_some_and(|rest| started < rest + PAUSE);
            let shortest = if is_repeated {
                SHORTEST_REPEATED_REST
            } else {
                SHORTEST_REST
            };
            let rest = (now - started) * 2;
            self.rest_until = Some(now + rest.clamp(shortest, LONGEST_REST));
        }

        self.waiting = None;

        let previous_retry = self
            .failure
            .take()
            .filter(|previous| previous.count == count)
            .map(|previous| previous.retry);
        self.failure = (ending != Ending::UpToDate).then(|| Failure {
            count,
            at: now,
            retry: next_retry(previous_retry),
            ending,
        });
    }

    /// Moves a scheduled retry earlier to `at` if it would otherwise happen later.
    pub fn retry_by(&mut self, at: Instant) {
        if let Some(failure) = &mut self.failure {
            failure.retry = failure.retry.min(at - failure.at);
        }
    }

    /// Returns whether the schedule is waiting to retry after a lost or failed connection.
    pub fn waits_for_server(&self) -> bool {
        self.failure
            .as_ref()
            .is_some_and(|failure| matches!(failure.ending, Ending::Lost | Ending::Unreachable))
    }

    /// Clears any pending retry delay and unreachable backoff so the next attempt can run immediately.
    pub fn retry_now(&mut self) {
        if let Some(failure) = &mut self.failure {
            failure.retry = Duration::ZERO;
            failure.ending = Ending::Failed;
        }
    }
}
