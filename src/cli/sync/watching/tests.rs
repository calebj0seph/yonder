use super::*;
use crate::cli::sync::tests::report;

#[test]
fn an_age_has_the_unit_that_fits() {
    let ages = [0, 59, 60, 3599, 3600, 86399, 86400, 172_800].map(age_text);
    let expected = [
        "0 s ago",
        "59 s ago",
        "1 min ago",
        "59 min ago",
        "1 h ago",
        "23 h ago",
        "1 day ago",
        "2 days ago",
    ];
    assert_eq!(ages, expected);
}

#[test]
fn names_the_paths_that_were_sent_most_often() {
    let text = automatic_text(&report(State::Connected, Watching::On, None));
    let expected = "

Automatic flushes to devbox since the watch started:
  count  14 (last: 1 min ago)
  sent   20 files (1.2 MB of content after compression)
  sent most often, so leave them out with `.yonderignore` if the server does not need them:
    at least 12 times  build/log.txt";
    assert_eq!(text, expected);
}
