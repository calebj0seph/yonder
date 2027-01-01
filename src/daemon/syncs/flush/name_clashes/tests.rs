use std::sync::Arc;

use super::*;
use crate::sync::{
    index::Entry,
    path::WirePath,
    scan::{LeftOut, Reason},
};

/// Returns a scan that could not read `unread`.
fn scan(names: &[&str], unread: &[&str]) -> Scan {
    let path = |name: &&str| WirePath::try_from((*name).to_owned()).unwrap();
    let left_out = unread.iter().map(|name| LeftOut {
        path: (*name).to_owned(),
        reason: Reason::Unreadable,
        message: "locked".to_owned(),
    });

    Scan {
        started: 0,
        index: Arc::new(
            names
                .iter()
                .map(|name| (path(name), Entry::Directory))
                .collect(),
        ),
        size: 0,
        large: Arc::default(),
        link_targets: HashSet::default(),
        left_out: left_out.collect(),
        patterns: None,
        ignore_file: None,
    }
}

#[test]
fn finds_two_directories_but_not_what_is_in_them() {
    let scan = scan(&["Src", "Src/x", "src", "src/x", "src/y"], &[]);
    assert_eq!(find(&scan), [("Src", "src")]);
}

#[test]
fn finds_a_name_that_could_not_be_read() {
    assert_eq!(find(&scan(&["X"], &["x"])), [("X", "x")]);
}

#[test]
fn names_only_the_first_pairs() {
    let refuse = |names: &[&str]| {
        let [name, server] = ["my-project", "devbox"].map(str::to_owned);
        let refused = refuse(
            &scan(names, &[]),
            &name.try_into().unwrap(),
            &server.try_into().unwrap(),
        );
        refused.map_err(|error| error.message)
    };

    assert_eq!(refuse(&["a", "b", "d/a"]), Ok(()));
    let message = refuse(&["A", "B", "C", "D", "E", "a", "b", "c", "d", "e"]).unwrap_err();
    assert!(
        message.ends_with(": `A` and `a`, `B` and `b`, `C` and `c`, and 2 more pairs"),
        "{message}"
    );
}
