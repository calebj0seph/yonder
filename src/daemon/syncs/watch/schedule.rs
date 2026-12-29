//! When an automatic flush of a sync to one server runs.

use std::time::Duration;

use tokio::time::Instant;

#[cfg(test)]
mod tests;

/// How long nothing may happen before a flush, so that it takes many edits at once.
pub const PAUSE: Duration = Duration::from_millis(500);

/// The longest wait for such a pause.
pub const LONGEST_WAIT: Duration = Duration::from_secs(5);

/// The rest after a flush takes twice as long as the flush. The limits keep a quick one from using the
/// processor all the time, and a large upload from holding up the next edit.
pub const SHORTEST_REST: Duration = Duration::from_secs(2);
pub const LONGEST_REST: Duration = Duration::from_secs(10);

/// The waits before the next attempt after a flush that failed. Each one is twice as long as the last.
pub const FIRST_RETRY: Duration = Duration::from_secs(15);
pub const LAST_RETRY: Duration = Duration::from_secs(5 * 60);

/// The shortest time between two new watches after lost reports. A build can cause losses all the time, and
/// each new watch goes through every directory.
pub const REPAIR_INTERVAL: Duration = Duration::from_secs(60);

/// How long a watched sync goes without a comparison with a server before the daemon makes one. A change
/// that the watcher or this daemon missed would otherwise stay here until the next change. The check is a
/// safety net and hides such a defect, so the tests of the other parts run without it.
pub const CHECK_INTERVAL: Duration = Duration::from_secs(10 * 60);

/// Returns the wait after the one of `previous`, or the first one.
pub fn next_retry(previous: Option<Duration>) -> Duration {
    previous.map_or(FIRST_RETRY, |previous| {
        (previous * 2).clamp(FIRST_RETRY, LAST_RETRY)
    })
}

/// How an automatic flush ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    UpToDate,
    Failed,
    /// The connection ended without a flush. A change here may open another one at once.
    Lost,
    /// The connection failed, and an SSH server can block an address after a few of those.
    Unreachable,
}

/// What decides about the next flush. The changes are numbers of [`Changes`](super::changes::Changes).
#[derive(Default)]
pub struct Schedule {
    waiting: Option<Waiting>,
    rest_until: Option<Instant>,
    failure: Option<Failure>,
}

/// Changes that no flush has tried to send.
struct Waiting {
    /// The changes that the server has had since then.
    copied: u64,
    count: u64,
    first: Instant,
    last: Instant,
}

struct Failure {
    /// The changes before the attempt.
    count: u64,
    at: Instant,
    retry: Duration,
    ending: Ending,
}

impl Schedule {
    /// Returns when to flush, or `None` when the server has every change. `count` is the number of changes
    /// so far, and `copied` the number of those that the server has. Call this as soon as `count` grows.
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
        let mut due = (waiting.last + PAUSE).min(waiting.first + LONGEST_WAIT);
        if let Some(rest) = self.rest_until {
            due = due.max(rest);
        }
        if let Some(failure) = failure.filter(|failure| failure.ending == Ending::Unreachable) {
            due = due.max(failure.at + FIRST_RETRY);
        }
        Some(due)
    }

    /// Notes the end of a flush, or of the connection. `count` is the number of changes before it started.
    pub fn finish(&mut self, started: Instant, count: u64, ending: Ending) {
        let now = Instant::now();
        if ending != Ending::Lost {
            let rest = (now - started) * 2;
            self.rest_until = Some(now + rest.clamp(SHORTEST_REST, LONGEST_REST));
        }
        self.waiting = None;
        let previous = self.failure.take();
        let previous = previous.filter(|previous| previous.count == count);
        self.failure = (ending != Ending::UpToDate).then(|| Failure {
            count,
            at: now,
            retry: next_retry(previous.map(|previous| previous.retry)),
            ending,
        });
    }

    /// Allows the next attempt at this time, if it would come later.
    pub fn retry_by(&mut self, at: Instant) {
        if let Some(failure) = &mut self.failure {
            failure.retry = failure.retry.min(at - failure.at);
        }
    }

    /// Whether there is no connection, as far as the last flush or the end of the connection says.
    pub fn waits_for_server(&self) -> bool {
        let failure = self.failure.as_ref();
        failure.is_some_and(|failure| matches!(failure.ending, Ending::Lost | Ending::Unreachable))
    }

    /// Allows the next attempt at once, because a command has just reached the server or mended something.
    pub fn retry_now(&mut self) {
        if let Some(failure) = &mut self.failure {
            failure.retry = Duration::ZERO;
            failure.ending = Ending::Failed;
        }
    }
}
