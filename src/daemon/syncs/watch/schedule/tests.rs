use tokio::time::advance;

use super::*;

const NO_CHANGE: Duration = Duration::from_millis(50);

/// Simulates a flush covering changes up to `count` that takes `duration`.
async fn flush(schedule: &mut Schedule, count: u64, duration: Duration, ending: Ending) {
    let started = Instant::now();
    advance(duration).await;
    schedule.finish(started, count, ending);
}

/// Returns the time until the next flush.
fn wait(schedule: &mut Schedule, count: u64, copied: u64) -> Option<Duration> {
    let due = schedule.due(count, copied)?;
    Some(due.saturating_duration_since(Instant::now()))
}

#[tokio::test(start_paused = true)]
async fn waits_for_a_pause_in_the_changes() {
    let mut schedule = Schedule::default();
    assert_eq!(wait(&mut schedule, 1, 1), None);
    assert_eq!(wait(&mut schedule, 2, 1), Some(SHORT_PAUSE));

    advance(NO_CHANGE).await;
    assert_eq!(wait(&mut schedule, 2, 1), Some(SHORT_PAUSE - NO_CHANGE));

    assert_eq!(wait(&mut schedule, 3, 1), Some(SHORT_PAUSE));
}

/// A build would otherwise cause a flush at each short break.
#[tokio::test(start_paused = true)]
async fn waits_for_a_longer_pause_after_many_changes() {
    let mut schedule = Schedule::default();
    assert_eq!(wait(&mut schedule, MANY_CHANGES, 1), Some(SHORT_PAUSE));
    assert_eq!(wait(&mut schedule, MANY_CHANGES + 1, 1), Some(PAUSE));
}

#[tokio::test(start_paused = true)]
async fn waits_at_most_5_seconds_for_a_pause() {
    let mut schedule = Schedule::default();
    let started = Instant::now();
    for count in 1..200 {
        let due = schedule.due(count, 0).unwrap();
        if due <= Instant::now() {
            assert_eq!(started.elapsed(), LONGEST_WAIT);
            return;
        }

        advance(NO_CHANGE).await;
    }

    panic!("the changes hold up the flush");
}

/// The wait restarts from the first change the server does not have yet.
#[tokio::test(start_paused = true)]
async fn forgets_the_changes_that_a_command_has_copied() {
    let mut schedule = Schedule::default();
    schedule.due(1, 0);
    advance(LONGEST_WAIT).await;
    assert_eq!(wait(&mut schedule, 2, 1), Some(SHORT_PAUSE));
}

#[tokio::test(start_paused = true)]
async fn rests_twice_as_long_as_a_flush_took() {
    for (duration, rest) in [
        (Duration::ZERO, SHORTEST_REST),
        (Duration::from_secs(3), Duration::from_secs(6)),
        (Duration::from_secs(180), LONGEST_REST),
    ] {
        let mut schedule = Schedule::default();
        flush(&mut schedule, 1, duration, Ending::UpToDate).await;
        assert_eq!(wait(&mut schedule, 2, 1), Some(rest));
    }
}

#[tokio::test(start_paused = true)]
async fn rests_longer_between_flushes_that_follow_each_other() {
    let mut schedule = Schedule::default();
    flush(&mut schedule, 1, Duration::ZERO, Ending::UpToDate).await;
    for count in 2..5 {
        advance(wait(&mut schedule, count, count - 1).unwrap()).await;
        flush(&mut schedule, count, Duration::ZERO, Ending::UpToDate).await;
        let rest = wait(&mut schedule, count + 1, count);
        assert_eq!(rest, Some(SHORTEST_REPEATED_REST));
    }

    advance(SHORTEST_REPEATED_REST + PAUSE).await;
    flush(&mut schedule, 5, Duration::ZERO, Ending::UpToDate).await;
    assert_eq!(wait(&mut schedule, 6, 5), Some(SHORTEST_REST));
}

mod failure {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn is_tried_again_after_waits_that_double() {
        let mut schedule = Schedule::default();
        for seconds in [15, 30, 60, 120, 240, 300, 300] {
            flush(&mut schedule, 1, Duration::ZERO, Ending::Failed).await;
            let retry = Duration::from_secs(seconds);
            assert_eq!(wait(&mut schedule, 1, 0), Some(retry));
            advance(retry).await;
        }
    }

    /// A local change can fix the failure, such as correcting `.yonderignore`.
    #[tokio::test(start_paused = true)]
    async fn is_tried_again_after_the_next_change() {
        let mut schedule = Schedule::default();
        for (count, rest) in [(1, SHORTEST_REST), (2, SHORTEST_REPEATED_REST)] {
            flush(&mut schedule, count, Duration::ZERO, Ending::Failed).await;
            assert_eq!(wait(&mut schedule, count + 1, 0), Some(rest));
        }

        flush(&mut schedule, 3, Duration::ZERO, Ending::Failed).await;
        assert_eq!(wait(&mut schedule, 3, 0), Some(FIRST_RETRY));
    }

    #[tokio::test(start_paused = true)]
    async fn of_a_connection_waits_15_seconds_also_after_a_change() {
        let mut schedule = Schedule::default();
        flush(&mut schedule, 1, Duration::ZERO, Ending::Unreachable).await;
        assert_eq!(wait(&mut schedule, 2, 0), Some(FIRST_RETRY));
        assert!(schedule.waits_for_server());
    }

    #[tokio::test(start_paused = true)]
    async fn of_a_connection_ends_when_a_command_reaches_the_server() {
        let mut schedule = Schedule::default();
        flush(&mut schedule, 1, Duration::ZERO, Ending::Unreachable).await;

        schedule.retry_now();
        assert_eq!(wait(&mut schedule, 1, 0), Some(Duration::ZERO));
        assert!(!schedule.waits_for_server());

        // Another unreachable failure still waits `FIRST_RETRY` instead of retrying immediately.
        flush(&mut schedule, 1, Duration::ZERO, Ending::Unreachable).await;
        assert_eq!(wait(&mut schedule, 1, 0), Some(FIRST_RETRY));
    }
}
