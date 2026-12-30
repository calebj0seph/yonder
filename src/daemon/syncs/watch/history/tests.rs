use super::*;

fn paths(names: impl IntoIterator<Item = &'static str>) -> Vec<String> {
    names.into_iter().map(str::to_owned).collect()
}

fn failure() -> Option<CliError> {
    Some(CliError::unexpected("path-failed", String::new()))
}

#[test]
fn adds_up_what_was_sent() {
    let mut history = History::default();
    assert_eq!(history.report(), None);

    history.add_sent(paths(["log", "once"]), 100);
    history.add_flush(None);
    history.add_sent(paths(["log"]), 20);
    history.add_flush(failure());

    let report = history.report().unwrap();
    assert_eq!((report.flush_count, report.sent_files), (2, 3));
    assert_eq!(report.sent_bytes, 120);
    assert_eq!(report.error, failure());

    let log = SentPath {
        path: "log".to_owned(),
        count: 2,
    };
    assert_eq!(report.most_sent, [log]);
}

/// After a command brings the server up to date, only a prior automatic-flush failure is cleared.
#[test]
fn forgets_a_failure_but_no_success() {
    let mut history = History::default();
    history.add_flush(None);
    history.forget_failure();
    assert!(history.report().unwrap().last_seconds_ago.is_some());

    history.add_flush(failure());
    history.forget_failure();
    let report = history.report().unwrap();
    assert_eq!((report.last_seconds_ago, report.error), (None, None));
}

/// The first sync of a large directory sends more distinct paths than [`MAX_PATHS`] can track.
#[test]
fn finds_a_path_that_is_sent_again_and_again_among_many() {
    let mut history = History::default();
    let others = |round: usize| (0..700).map(move |number| format!("{round}/{number}"));

    // Even paths sent twice must not crowd out a newly frequent path permanently.
    for _ in 0..2 {
        history.add_sent(others(0).chain(others(1)), 0);
    }

    for round in 0..20 {
        history.add_sent(others(round), 0);
        history.add_sent(paths(["log", "log"]), 0);
    }

    history.add_flush(None);
    assert!(history.paths.len() <= MAX_PATHS);
    assert_eq!(history.report().unwrap().most_sent[0].path, "log");
}
