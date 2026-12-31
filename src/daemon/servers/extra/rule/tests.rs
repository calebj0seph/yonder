use proptest::{collection::vec, prelude::*};

use super::*;

const MINUTE: u64 = 60;

/// What limits a transfer, in bytes a second.
#[derive(Clone, Copy, Debug)]
struct Line {
    total: f64,
    /// What one connection carries on its own.
    each: f64,
}

/// More than any number of connections can fill.
const WIDE: Line = Line {
    total: 1e9,
    each: 10e6,
};
/// One connection fills it.
const FULL: Line = Line {
    total: 6e6,
    each: 10e6,
};
const FULL_WITH_TWO: Line = Line {
    total: 20e6,
    each: 10e6,
};

/// Transfers to one server that follow the rule, one second at a time. After each second, this checks what
/// must always hold.
struct Transfer {
    rule: Rule,
    logins: Logins,
    now: Instant,
    progress: Progress,
    line: Line,
    maximum: usize,
    open: usize,
    /// Seconds that each login of a step takes.
    login_times: [u64; MAX_EXTRA_LOGINS],
    /// Seconds until each login ends.
    joining: Vec<u64>,
    /// Number of logins that fail from now on.
    refused: usize,

    second: u64,
    idle_seconds: u64,
    /// Number of busy seconds in which the rule has judged the same step.
    judged_seconds: usize,
    /// Whether a login has failed or a connection was lost since the rule was last asked.
    is_any_lost: bool,
    lost_at: Option<u64>,
    /// When each login started.
    started: Vec<u64>,
    /// Each number of open connections, with the second since which it was open.
    path: Vec<(u64, usize)>,
}

impl Transfer {
    fn new(line: Line, maximum: usize) -> Self {
        Self {
            rule: Rule::default(),
            logins: Logins::default(),
            now: Instant::now(),
            progress: Progress::default(),
            line,
            maximum,
            open: 1,
            login_times: [2; MAX_EXTRA_LOGINS],
            joining: Vec::new(),
            refused: 0,
            second: 0,
            idle_seconds: 0,
            judged_seconds: 0,
            is_any_lost: false,
            lost_at: None,
            started: Vec::new(),
            path: vec![(0, 1)],
        }
    }

    /// Lets the client send for some seconds without a pause. The rule is asked at the start of each second,
    /// so it has seen three busy seconds in the fourth.
    fn send(&mut self, seconds: u64) {
        for _ in 0..seconds {
            let rate = self.line.total.min(self.line.each * self.open as f64);
            self.advance(rate, Duration::from_secs(1));
        }
    }

    /// Sends until the next step starts.
    fn send_until_login(&mut self) {
        let before = self.started.len();
        while self.started.len() == before {
            self.send(1);
        }
    }

    fn pause(&mut self, seconds: u64) {
        for _ in 0..seconds {
            self.advance(0.0, Duration::ZERO);
        }
    }

    fn set_maximum(&mut self, maximum: usize) {
        self.maximum = maximum;
        self.ask(false);
    }

    fn lose(&mut self, count: usize) {
        self.open -= count;
        self.is_any_lost |= count > 0;
        self.note_open();
    }

    /// Replaces the primary connection, whose extra ones end with it.
    fn reconnect(&mut self) {
        self.rule = Rule::default();
        self.progress = Progress::default();
        self.open = 1;
        self.joining.clear();
        self.idle_seconds = 0;
        self.is_any_lost = false;
    }

    fn advance(&mut self, arrived: f64, waited: Duration) {
        self.ask(true);
        self.second += 1;
        self.now += Duration::from_secs(1);
        self.progress.arrived += arrived as u64;
        self.progress.waited += waited;
        self.idle_seconds = if waited.is_zero() {
            self.idle_seconds + 1
        } else {
            0
        };

        self.joining.iter_mut().for_each(|seconds| *seconds -= 1);
        let joined = self.joining.extract_if(.., |seconds| *seconds == 0).count();
        let refused = joined.min(self.refused);
        self.refused -= refused;
        self.is_any_lost |= refused > 0;
        self.open += joined - refused;
        self.note_open();
        if joined > 0 {
            self.ask(false);
        }
    }

    fn ask(&mut self, is_second_over: bool) {
        if mem::take(&mut self.is_any_lost) {
            self.lost_at = Some(self.second);
        }

        let measured = Measured {
            now: self.now,
            progress: self.progress,
            open: self.open,
            joining: self.joining.len(),
            maximum: self.maximum,
            is_login_refused: false,
            is_second_over,
        };
        let wanted = self.rule.wanted(&mut self.logins, &measured);
        if !matches!(self.rule.phase, Phase::Judging(_)) {
            self.judged_seconds = 0;
        } else if is_second_over && self.rule.busy_seconds > 0 {
            self.judged_seconds += 1;
        }
        // Do what the daemon does with connections that are no longer wanted.
        if self.open + self.joining.len() > wanted {
            self.joining.clear();
        }
        self.open = self.open.min(wanted);
        self.note_open();

        let count = wanted - self.open - self.joining.len();
        self.joining.extend(&self.login_times[..count]);
        self.started.extend(repeat_n(self.second, count));
        self.check(count, is_second_over);
    }

    /// Checks what must hold at any time, after `count` logins have started: at most three logins in 30
    /// seconds, no more connections than the maximum, no login within 10 minutes of a loss, and only the
    /// first connection after 30 idle seconds. Ten busy seconds are always enough to judge a step.
    fn check(&self, count: usize, is_second_over: bool) {
        let recent = |started: &&u64| self.second - **started < 30;
        assert!(
            self.started.iter().filter(recent).count() <= 3,
            "{:?}",
            self.started
        );
        assert!(self.open + self.joining.len() <= self.maximum);
        assert!(self.judged_seconds <= 10);

        if count > 0
            && let Some(lost_at) = self.lost_at
        {
            assert!(
                self.second >= lost_at + 10 * MINUTE,
                "a login follows a loss"
            );
        }
        // The rule learns about a second when it is over.
        if is_second_over && self.idle_seconds >= 30 {
            assert_eq!((self.open, self.joining.len()), (1, 0));
        }
    }

    fn note_open(&mut self) {
        if self.path.last().unwrap().1 != self.open {
            self.path.push((self.second, self.open));
        }
    }

    /// Returns each number of connections that was open, in order.
    fn numbers(&self) -> Vec<usize> {
        self.path.iter().map(|&(_, open)| open).collect()
    }
}

/// Orders of events that nobody thought of.
mod random {
    use super::*;

    #[derive(Clone, Debug)]
    enum Event {
        /// After a pause, the transfer starts within the first second, and data waits for only this many
        /// milliseconds of it.
        Send {
            seconds: u64,
            first: u64,
        },
        Pause(u64),
        /// Seconds in which data waits for this many milliseconds, which are no busy ones.
        SendLittle(u64, u64),
        SetLine {
            total: f64,
            each: f64,
        },
        SetMaximum(usize),
        SetLogins {
            times: [u64; MAX_EXTRA_LOGINS],
            refused: usize,
        },
        Lose(usize),
        Reconnect,
    }

    fn event() -> impl Strategy<Value = Event> {
        prop_oneof![
            6 => (1..40_u64, 501..=1000_u64).prop_map(|(seconds, first)| Event::Send { seconds, first }),
            4 => (1..4_u64, 501..=1000_u64).prop_map(|(seconds, first)| Event::Send { seconds, first }),
            2 => (1..40_u64).prop_map(Event::Pause),
            4 => (1..4_u64).prop_map(Event::Pause),
            1 => (1..10_u64, 0..=500_u64).prop_map(|(seconds, waited)| Event::SendLittle(seconds, waited)),
            2 => (1e5..1e8, 1e5..1e8).prop_map(|(total, each)| Event::SetLine { total, each }),
            2 => (1..=16_usize).prop_map(Event::SetMaximum),
            2 => ([1..75_u64, 1..75_u64, 1..75_u64], 0..3_usize)
                .prop_map(|(times, refused)| Event::SetLogins { times, refused }),
            1 => (1..4_usize).prop_map(Event::Lose),
            1 => Just(Event::Reconnect),
        ]
    }

    impl Transfer {
        fn apply(&mut self, event: &Event) {
            match *event {
                Event::Send { seconds, first } => {
                    let first = if self.idle_seconds > 0 { first } else { 1000 };
                    let rate = self.line.total.min(self.line.each * self.open as f64);
                    self.advance(rate * first as f64 / 1000.0, Duration::from_millis(first));
                    self.send(seconds - 1);
                }
                Event::Pause(seconds) => self.pause(seconds),
                Event::SendLittle(seconds, waited) => {
                    for _ in 0..seconds {
                        self.advance(1e5, Duration::from_millis(waited));
                    }
                }
                Event::SetLine { total, each } => self.line = Line { total, each },
                Event::SetMaximum(maximum) => self.set_maximum(maximum),
                Event::SetLogins { times, refused } => {
                    self.login_times = times;
                    self.refused = refused;
                }
                Event::Lose(count) => self.lose(count.min(self.open - 1)),
                Event::Reconnect => self.reconnect(),
            }
        }
    }

    proptest! {
        /// The checks are in [`Transfer::check`]. After all events, a transfer that pauses now and then gets
        /// another try, whether that helps or not.
        #[test]
        fn events_never_break_the_limits_or_prevent_another_step(
            events in vec(event(), 0..40),
            maximum in 2..=16_usize,
            line in prop_oneof![Just(WIDE), Just(FULL)],
            busy in 4..30_u64,
            pause in 0..5_u64,
        ) {
            let mut transfer = Transfer::new(FULL, 8);
            for event in &events {
                transfer.apply(event);
            }

            transfer.line = line;
            transfer.set_maximum(maximum);
            transfer.apply(&Event::SetLogins { times: [2; MAX_EXTRA_LOGINS], refused: 0 });
            let before = transfer.started.len();
            for _ in 0..3 * 60 * MINUTE / (busy + pause) {
                transfer.send(busy);
                transfer.pause(pause);
            }
            prop_assert!(transfer.open == maximum || transfer.started.len() > before);
        }

        /// On a line whose rate never changes, no step helps, so none starts from more than one connection.
        /// Even when the client only sends for a moment each time, the step ends.
        #[test]
        fn events_never_make_a_steady_rate_look_faster(
            events in vec(event(), 0..60),
            busy in 1..=2_u64,
            pause in 1..4_u64,
        ) {
            let mut transfer = Transfer::new(FULL, 8);
            for event in events {
                if !matches!(event, Event::SetLine { .. }) {
                    transfer.apply(&event);
                }
            }
            let most = transfer.path.iter().map(|&(_, open)| open).max();
            prop_assert!(most <= Some(2), "{:?}", transfer.path);

            for _ in 0..50 {
                transfer.send(busy);
                transfer.pause(pause);
            }
            prop_assert_eq!(transfer.open, 1);
        }
    }
}

mod steps {
    use super::*;

    #[test]
    fn need_a_transfer_of_three_seconds() {
        let mut transfer = Transfer::new(WIDE, 8);
        for _ in 0..20 {
            transfer.send(2);
            transfer.pause(3);
        }
        assert_eq!(transfer.started.len(), 0);

        transfer.send(4);
        assert_eq!(transfer.started.len(), 1);
    }

    #[test]
    fn need_whole_seconds() {
        let mut transfer = Transfer::new(WIDE, 2);
        for _ in 0..4 {
            transfer.send(1);
            // The rule is asked after a changed setting too.
            transfer.set_maximum(2);
        }
        transfer.send(1);
        assert_eq!(transfer.started, [3]);
    }

    #[test]
    fn need_seconds_in_which_data_mostly_waits() {
        let mut transfer = Transfer::new(WIDE, 8);
        for _ in 0..MINUTE {
            transfer.advance(WIDE.each, Duration::from_millis(400));
        }
        assert_eq!(transfer.started.len(), 0);
    }

    #[test]
    fn go_on_while_each_one_helps() {
        let mut transfer = Transfer::new(WIDE, 8);
        transfer.send(2 * MINUTE);
        assert_eq!(transfer.path, [(0, 1), (5, 2), (13, 4), (43, 6), (73, 8)]);
    }

    #[test]
    fn are_undone_when_they_do_not_help() {
        let mut transfer = Transfer::new(FULL, 8);
        transfer.send(MINUTE);
        assert_eq!(transfer.path, [(0, 1), (5, 2), (15, 1)]);

        let mut transfer = Transfer::new(FULL_WITH_TWO, 8);
        transfer.send(MINUTE);
        assert_eq!(transfer.numbers(), [1, 2, 4, 2]);
    }

    #[test]
    fn are_not_judged_during_a_pause() {
        let mut transfer = Transfer::new(FULL, 8);
        transfer.send(8);
        transfer.pause(10);
        transfer.send(4);
        assert_eq!(transfer.open, 2);
    }

    #[test]
    fn are_kept_when_they_bring_over_15_percent() {
        for (total, open) in [(11e6, 1), (12e6, 2)] {
            let mut transfer = Transfer::new(Line { total, each: 10e6 }, 2);
            transfer.send(MINUTE);
            assert_eq!(transfer.open, open, "{total}");
        }
    }

    #[test]
    fn are_kept_when_they_help_a_transfer_with_many_pauses() {
        let mut transfer = Transfer::new(WIDE, 2);
        transfer.send(6);
        for _ in 0..20 {
            transfer.send(1);
            transfer.pause(2);
        }
        assert_eq!(transfer.open, 2);
    }

    /// A connection can carry far more in its first seconds than later.
    #[test]
    fn are_compared_with_a_typical_second() {
        let mut transfer = Transfer::new(WIDE, 2);
        transfer.send(2);
        transfer.advance(20.0 * WIDE.each, Duration::from_secs(1));
        transfer.send(MINUTE);
        assert_eq!(transfer.numbers(), [1, 2]);
    }

    #[test]
    fn are_compared_with_the_seconds_before_the_first_connection_joins() {
        let mut transfer = Transfer::new(WIDE, 2);
        transfer.login_times = [8; MAX_EXTRA_LOGINS];
        transfer.send(4);
        // The rate falls while the login is running.
        transfer.line.each /= 2.0;
        transfer.send(MINUTE);
        assert_eq!(transfer.numbers(), [1, 2]);

        // While the login is running, the client only sends for a part of every other second.
        let mut transfer = Transfer::new(FULL, 8);
        transfer.login_times = [8; MAX_EXTRA_LOGINS];
        transfer.send(4);
        for _ in 0..3 {
            transfer.pause(1);
            transfer.advance(0.6 * FULL.total, Duration::from_millis(600));
        }
        transfer.send(MINUTE);
        assert_eq!(transfer.numbers(), [1, 2, 1]);

        // With the seventh connection in the rate before, the eighth can't help enough.
        let mut transfer = Transfer::new(WIDE, 8);
        transfer.login_times = [2, 8, 8];
        transfer.send(3 * MINUTE);
        assert_eq!(transfer.open, 8);
    }
}

mod waits {
    use super::*;

    fn seconds_between(logins: &[u64]) -> Vec<u64> {
        logins.windows(2).map(|pair| pair[1] - pair[0]).collect()
    }

    fn minutes_between(logins: &[u64]) -> Vec<u64> {
        let seconds = seconds_between(logins);
        seconds.iter().map(|seconds| seconds / MINUTE).collect()
    }

    #[test]
    fn double_after_each_step_that_does_not_help() {
        let mut transfer = Transfer::new(FULL, 8);
        transfer.send(5 * 60 * MINUTE);
        assert_eq!(minutes_between(&transfer.started), [10, 20, 40, 80, 80]);
    }

    #[test]
    fn begin_anew_after_a_step_that_helps() {
        let mut transfer = Transfer::new(FULL, 2);
        transfer.send(20 * MINUTE);
        assert_eq!(transfer.started.len(), 2);

        transfer.line = WIDE;
        transfer.send(20 * MINUTE);
        assert_eq!(transfer.open, 2);

        transfer.pause(MINUTE);
        transfer.line = FULL;
        let begin = transfer.started.len();
        transfer.send(15 * MINUTE);
        assert_eq!(minutes_between(&transfer.started[begin..]), [10]);
    }

    #[test]
    fn are_short_when_the_line_becomes_slower_during_a_step() {
        let mut transfer = Transfer::new(FULL, 8);
        for _ in 0..8 {
            // Each step ends with half of the rate before it.
            transfer.send_until_login();
            transfer.line.total /= 2.0;
        }
        assert_eq!(
            seconds_between(&transfer.started),
            [42, 72, 132, 252, 492, 612, 612]
        );
    }

    #[test]
    fn are_short_only_when_the_line_carries_clearly_less() {
        for (share, expected) in [(0.93, 612), (0.87, 42)] {
            let mut transfer = Transfer::new(FULL, 8);
            transfer.send(5);
            transfer.line.total *= share;
            transfer.send(11 * MINUTE);
            assert_eq!(seconds_between(&transfer.started)[0], expected, "{share}");
        }
    }

    #[test]
    fn are_short_again_after_a_long_one() {
        let mut transfer = Transfer::new(FULL, 8);
        for is_slower in [true, true, false, true, false] {
            transfer.send_until_login();
            if is_slower {
                transfer.line.total /= 2.0;
            }
        }
        assert_eq!(seconds_between(&transfer.started), [42, 72, 612, 42]);
    }

    #[test]
    fn are_short_again_after_a_step_that_helps() {
        let mut transfer = Transfer::new(FULL, 2);
        transfer.send(5);
        transfer.line.total /= 2.0;
        transfer.send(20);
        transfer.line = WIDE;
        transfer.send(MINUTE);
        assert_eq!(transfer.numbers(), [1, 2, 1, 2]);

        transfer.pause(MINUTE);
        transfer.line = FULL;
        let begin = transfer.started.len();
        transfer.send_until_login();
        transfer.line.total /= 2.0;
        transfer.send(MINUTE);
        assert_eq!(seconds_between(&transfer.started[begin..]), [42]);
    }

    /// The other connection of that step does not help either.
    #[test]
    fn begin_only_once_after_a_refused_login() {
        let mut transfer = Transfer::new(FULL_WITH_TWO, 8);
        transfer.send(10);
        transfer.refused = 1;
        transfer.send(11 * MINUTE);
        assert_eq!(minutes_between(&transfer.started), [0, 0, 10, 0]);
    }

    #[test]
    fn do_not_follow_a_transfer_that_ends_during_a_step() {
        // The transfer ends while the login is running, and at each second of the trial.
        for seconds in 4..14 {
            let mut transfer = Transfer::new(FULL, 8);
            transfer.send(seconds);
            transfer.pause(20);
            assert_eq!(transfer.started.len(), 1, "{seconds}");

            transfer.line = WIDE;
            transfer.send(20);
            assert_eq!(transfer.open, 4, "{seconds}");
        }
    }

    #[test]
    fn do_not_follow_a_step_that_ends_because_the_stream_is_idle() {
        for seconds in 4..14 {
            let mut transfer = Transfer::new(FULL, 8);
            transfer.send(seconds);
            transfer.pause(MINUTE);
            transfer.send(4);
            assert_eq!(transfer.started.len(), 2, "{seconds}");
        }
    }

    /// There is no connection to judge, so the next step does not wait for a judgement.
    #[test]
    fn end_although_the_first_login_was_refused_or_its_connection_lost() {
        for is_refused in [true, false] {
            let mut transfer = Transfer::new(FULL, 8);
            transfer.refused = usize::from(is_refused);
            transfer.send(6);
            transfer.lose(transfer.open - 1);

            // Too short for a step, and too long for an idle stream.
            for _ in 0..11 * MINUTE / 3 {
                transfer.send(2);
                transfer.pause(1);
            }
            transfer.send(4);
            assert_eq!(transfer.started.len(), 2, "is_refused: {is_refused}");
        }
    }

    #[test]
    fn follow_a_loss_that_leaves_fewer_connections_than_before_the_step() {
        let mut transfer = Transfer::new(WIDE, 8);
        transfer.send(14);
        assert_eq!(transfer.open, 4);

        transfer.lose(3);
        transfer.send(9 * MINUTE);
        assert_eq!(transfer.started.len(), 3);
    }
}

mod idle_stream {
    use super::*;

    #[test]
    fn is_one_in_which_no_data_waits_at_all() {
        let mut transfer = Transfer::new(WIDE, 8);
        transfer.send(2 * MINUTE);
        for _ in 0..MINUTE {
            transfer.advance(WIDE.each, Duration::from_millis(1));
        }
        assert_eq!(transfer.open, 8);
    }

    #[test]
    fn does_not_shorten_a_wait() {
        let mut transfer = Transfer::new(FULL, 8);
        transfer.send(MINUTE);
        transfer.pause(MINUTE);
        transfer.line = WIDE;
        transfer.send(7 * MINUTE);
        assert_eq!(transfer.started.len(), 1);

        transfer.send(2 * MINUTE);
        assert!(transfer.started.len() > 1);
    }
}

mod maximum {
    use super::*;

    /// Nothing has shown yet whether the connections of that step help.
    #[test]
    fn that_is_lowered_undoes_the_whole_step_without_a_wait() {
        // While the logins are running, and while the step is judged.
        for seconds in [12, 14] {
            for maximum in [1, 2, 3] {
                let mut transfer = Transfer::new(FULL_WITH_TWO, 8);
                transfer.send(seconds);
                assert_eq!(transfer.open + transfer.joining.len(), 4);

                transfer.set_maximum(maximum);
                assert_eq!(transfer.open, maximum.min(2));
                assert_eq!(transfer.joining.len(), 0);

                transfer.set_maximum(8);
                transfer.send(MINUTE);
                assert!(transfer.started.len() > 3);
            }
        }
    }

    #[test]
    fn that_is_lowered_together_with_a_loss_starts_no_login() {
        let mut transfer = Transfer::new(WIDE, 8);
        transfer.send(12);
        assert_eq!((transfer.open, transfer.joining.len()), (2, 2));

        transfer.lose(1);
        transfer.set_maximum(2);
        assert_eq!((transfer.open, transfer.joining.len()), (1, 0));
    }
}
