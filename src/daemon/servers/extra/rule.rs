//! The rule that decides how many connections carry a stream. It reads no clock and opens nothing itself.
//!
//! The number grows in steps. After each step, the rule compares what the stream carries with what it carried
//! before, and goes back if the new connections did not help. We can't know in advance whether they will,
//! because only trying shows whether one connection or the whole line limits the speed.
//!
//! Only busy seconds count for the speed. In others, the client has less to send than the stream takes.

use std::{collections::VecDeque, iter::repeat_n, mem, time::Duration};

use tokio::time::Instant;

use crate::transport::stream::Progress;

#[cfg(test)]
mod tests;

/// Maximum number of logins for extra connections to one server within [`PACE_PERIOD`]. A step waits until
/// the logins of the one before have ended, so this is also the most at once.
///
/// `ufw limit` refuses the sixth connection within 30 seconds, so this leaves room for the primary connection
/// and one `yonder exec`. Before raising it, read [`MAX_HELPER_LOGINS`](super::super::MAX_HELPER_LOGINS) too.
pub const MAX_EXTRA_LOGINS: usize = 3;
const PACE_PERIOD: Duration = Duration::from_secs(30);

/// Number of busy seconds in a row before a step.
const BUSY_SECONDS: usize = 3;

/// Number of busy seconds over which we measure the rate, before a step and during it.
const MEASURED_SECONDS: usize = 3;

/// Number of busy seconds that a step has to show that it helps. New connections take a few to reach their
/// speed.
const JUDGED_SECONDS: usize = 10;

/// A step has helped when the stream carries more than this many times what it carried before. On a full
/// line, the mean of three seconds moves by up to 3 % during a step.
const HELPFUL: f64 = 1.15;

/// When the stream carries less than this many times what it carried before a step, the line has changed
/// meanwhile, so the step shows nothing.
const UNCLEAR: f64 = 0.9;

/// Wait after a step that did not help, a login that failed or a connection that was lost. It doubles each
/// time until a step helps. An SSH server can block an address for 10 minutes after failed logins, and a key
/// can require a touch on each login.
const LONG_WAIT: Duration = Duration::from_secs(10 * 60);
const LONGEST_WAIT: Duration = Duration::from_secs(80 * 60);

/// Wait after a step that shows nothing. It doubles each time in a row, up to [`LONG_WAIT`].
const SHORT_WAIT: Duration = Duration::from_secs(30);

/// Number of seconds in a row without any wait for room, after which only the first connection stays.
const IDLE_SECONDS: usize = 30;

/// When extra connections to one server may log in. This outlasts the primary connection, because a server or
/// firewall counts the logins of all.
pub struct Logins {
    /// When each login of the last [`PACE_PERIOD`] started.
    started: Vec<Instant>,

    /// None starts before this time.
    waits_until: Option<Instant>,
    next_long_wait: Duration,
    next_short_wait: Duration,
}

impl Default for Logins {
    fn default() -> Self {
        Self {
            started: Vec::new(),
            waits_until: None,
            next_long_wait: LONG_WAIT,
            next_short_wait: SHORT_WAIT,
        }
    }
}

impl Logins {
    /// Records `count` logins as started if all of them are allowed now. Returns whether they are.
    fn start(&mut self, count: usize, now: Instant) -> bool {
        self.started.retain(|&started| now - started < PACE_PERIOD);
        let is_allowed = !self.is_waiting(now) && self.started.len() + count <= MAX_EXTRA_LOGINS;
        if is_allowed {
            self.started.extend(repeat_n(now, count));
        }
        is_allowed
    }

    fn is_waiting(&self, now: Instant) -> bool {
        self.waits_until.is_some_and(|until| now < until)
    }

    fn wait_long(&mut self, now: Instant) {
        // A failure during a wait can have the same cause as the one before, so it doesn't double the wait
        // again.
        let wait = if self.is_waiting(now) {
            LONG_WAIT
        } else {
            let doubled = (2 * self.next_long_wait).min(LONGEST_WAIT);
            mem::replace(&mut self.next_long_wait, doubled)
        };
        self.next_short_wait = SHORT_WAIT;
        self.wait(now + wait);
    }

    fn wait_short(&mut self, now: Instant) {
        let doubled = (2 * self.next_short_wait).min(LONG_WAIT);
        let wait = mem::replace(&mut self.next_short_wait, doubled);
        self.wait(now + wait);
    }

    fn wait(&mut self, until: Instant) {
        self.waits_until = self.waits_until.max(Some(until));
    }

    /// Forgets how often the waits have doubled, because a step has helped.
    fn reset_waits(&mut self) {
        self.next_long_wait = LONG_WAIT;
        self.next_short_wait = SHORT_WAIT;
    }
}

/// What the rule knows about a stream at one moment.
pub struct Measured {
    pub now: Instant,
    pub progress: Progress,
    /// Number of connections in the stream, including the first.
    pub open: usize,
    /// Number of extra connections that are still logging in or being added to the stream.
    pub joining: usize,
    /// `max_connections` from the configuration.
    pub maximum: usize,
    /// Whether the server refused a primary or helper login, so no step may start until the user clears it.
    pub is_login_refused: bool,
    /// Whether a second has passed since this was last `true`.
    pub is_second_over: bool,
}

impl Measured {
    fn present(&self) -> usize {
        self.open + self.joining
    }
}

/// Connections that are added together.
struct Step {
    /// Number of connections before the step.
    from: usize,
    /// Number of connections if every login succeeds.
    to: usize,
    /// Bytes in a busy second before the first of the new connections joined.
    rate_before: f64,
    /// Number of busy seconds since the last login ended.
    judged_seconds: usize,
}

/// What the rule is doing.
#[derive(Default)]
enum Phase {
    /// No step is running.
    #[default]
    Steady,
    /// Some logins of the step have not ended yet.
    Joining(Step),
    /// All logins have ended, and the step has not shown yet whether it helps.
    Judging(Step),
}

/// The rule for the stream of one primary connection.
pub struct Rule {
    /// Number of connections that should be there, including those that are still joining.
    wanted: usize,

    phase: Phase,

    /// When the last second was over, and the progress at that time.
    last: Option<(Instant, Progress)>,

    /// Bytes that arrived in each of the last [`MEASURED_SECONDS`] busy seconds.
    rates: VecDeque<f64>,

    /// Number of seconds in a row in which the writer mostly waited for room. We count anew when the logins
    /// of a step have ended and when a step has helped.
    busy_seconds: usize,

    /// Number of seconds in a row in which the writer never waited for room.
    idle_seconds: usize,
}

impl Default for Rule {
    fn default() -> Self {
        Self {
            wanted: 1,
            phase: Phase::Steady,
            last: None,
            rates: VecDeque::new(),
            busy_seconds: 0,
            idle_seconds: 0,
        }
    }
}

impl Rule {
    /// Returns how many connections the stream should have. Call this after each second and each event that
    /// can change the number.
    pub fn wanted(&mut self, logins: &mut Logins, measured: &Measured) -> usize {
        // `wanted` no longer includes connections that we closed or cancelled ourselves, so any that are
        // missing have failed or were lost.
        if measured.present() < self.wanted {
            logins.wait_long(measured.now);
        }

        self.wanted = self.decide(logins, measured);
        self.wanted
    }

    fn decide(&mut self, logins: &mut Logins, measured: &Measured) -> usize {
        let present = measured.present();
        let maximum = measured.maximum;

        // A lower maximum counts at once, so look at it after every event.
        //
        // Undo the whole step when the user lowers the maximum below it, because we don't know yet whether it
        // helps.
        if let Phase::Joining(step) | Phase::Judging(step) = &self.phase
            && step.to > maximum
        {
            let from = step.from;
            self.phase = Phase::Steady;
            return from.min(measured.open).min(maximum);
        }
        if present > maximum {
            return maximum;
        }

        // The rest looks at whole seconds.
        if !measured.is_second_over {
            return present;
        }

        self.measure(measured);
        if self.idle_seconds >= IDLE_SECONDS {
            self.phase = Phase::Steady;
            return 1;
        }

        match mem::take(&mut self.phase) {
            Phase::Steady => self.start_step(logins, measured),
            Phase::Joining(step) => self.join(step, measured),
            Phase::Judging(step) => self.judge(step, logins, measured),
        }
    }

    fn measure(&mut self, measured: &Measured) {
        let last = self.last.replace((measured.now, measured.progress));
        let Some((asked, before)) = last else {
            return;
        };
        let elapsed = measured.now - asked;
        let arrived = measured.progress.arrived - before.arrived;
        let waited = measured.progress.waited - before.waited;

        if waited > elapsed / 2 {
            self.busy_seconds += 1;
            if self.rates.len() == MEASURED_SECONDS {
                self.rates.pop_front();
            }
            self.rates.push_back(arrived as f64 / elapsed.as_secs_f64());
        } else {
            self.busy_seconds = 0;
        }

        self.idle_seconds = if waited.is_zero() {
            self.idle_seconds + 1
        } else {
            0
        };
    }

    fn start_step(&mut self, logins: &mut Logins, measured: &Measured) -> usize {
        let open = measured.open;
        let missing = measured.maximum - open;
        if self.busy_seconds < BUSY_SECONDS || missing == 0 || measured.is_login_refused {
            return open;
        }

        let mut count = open.min(MAX_EXTRA_LOGINS).min(missing);
        // Don't leave a single connection for the last step, because one more among many can't help enough.
        if count > 1 && missing - count == 1 {
            count -= 1;
        }

        // Start the whole step or nothing, so that it is compared with the seconds right before it.
        if !logins.start(count, measured.now) {
            return open;
        }
        self.phase = Phase::Joining(Step {
            from: open,
            to: open + count,
            rate_before: self.median_rate(),
            judged_seconds: 0,
        });
        open + count
    }

    /// Waits until all logins of a step have ended.
    fn join(&mut self, mut step: Step, measured: &Measured) -> usize {
        let open = measured.open;
        if measured.joining > 0 {
            // After a pause, measure again only after a few busy seconds in a row. The first one can be
            // partly idle, and a rate that is too low would make the step look helpful.
            if open <= step.from && self.busy_seconds >= MEASURED_SECONDS {
                step.rate_before = self.median_rate();
            }
            self.phase = Phase::Joining(step);
        } else {
            // Judge only the seconds from here on.
            self.busy_seconds = 0;
            self.phase = Phase::Judging(step);
        }
        measured.present()
    }

    /// Finds out whether a step has helped.
    fn judge(&mut self, mut step: Step, logins: &mut Logins, measured: &Measured) -> usize {
        let open = measured.open;
        // If logins failed or connections were lost, there can be no more connections than before the step.
        // Nothing replaces them, so there is nothing to judge.
        if open <= step.from {
            return open;
        }

        if self.busy_seconds > 0 {
            step.judged_seconds += 1;
        }
        let is_last_second = step.judged_seconds >= JUDGED_SECONDS;
        if self.busy_seconds < MEASURED_SECONDS && !is_last_second {
            self.phase = Phase::Judging(step);
            return open;
        }

        // If the client keeps pausing, these busy seconds don't follow each other, and each can be partly
        // idle. So the rate can be too low, but not too high.
        let rate = self.rates.iter().sum::<f64>() / self.rates.len() as f64;
        if rate > HELPFUL * step.rate_before {
            logins.reset_waits();
            // The next step needs busy seconds of its own, so it isn't compared with the start of this one.
            self.busy_seconds = 0;
            return open;
        }
        if !is_last_second {
            self.phase = Phase::Judging(step);
            return open;
        }

        if rate < UNCLEAR * step.rate_before {
            logins.wait_short(measured.now);
        } else {
            logins.wait_long(measured.now);
        }
        step.from
    }

    /// Returns the middle one of the last rates, which a single burst or pause doesn't move.
    fn median_rate(&self) -> f64 {
        let mut rates: Vec<_> = self.rates.iter().copied().collect();
        rates.sort_by(f64::total_cmp);
        rates[rates.len() / 2]
    }
}
