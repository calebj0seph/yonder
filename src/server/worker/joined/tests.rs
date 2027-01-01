use super::*;
use crate::{
    protocol::{
        change::{Put, Removal},
        content::Compressed,
        message::FileCheck,
    },
    sync::{
        id::Id,
        index::{Digest, Entry, Index},
        path::WirePath,
    },
};

fn key() -> SyncKey {
    SyncKey {
        name: "my-project".to_owned().try_into().unwrap(),
        id: "a".repeat(32).try_into().unwrap(),
    }
}

fn path(path: &str) -> WirePath {
    path.to_owned().try_into().unwrap()
}

/// Changes that send a directory for each of `paths`.
fn changes(paths: &[&str]) -> Changes {
    let puts = paths.iter().map(|one| Put {
        path: path(one),
        entry: Entry::Directory,
        source: ContentSource::Sent(0),
    });
    Changes {
        removals: Vec::new(),
        puts: puts.collect(),
        contents: Compressed::new(b""),
    }
}

fn apply(changes: Changes) -> Request {
    Request::Apply {
        key: key(),
        base: None,
        changes,
    }
}

/// Returns how many of `requests` are answered together with the first.
fn count(requests: impl IntoIterator<Item = Request>) -> usize {
    let mut requests = requests.into_iter().map(|message| Frame {
        request_id: 0,
        message,
    });
    let mut joined = Joined::new(requests.next().unwrap());
    let other = requests.find_map(|request| joined.add(request));
    assert!(other.is_none_or(|other| matches!(other.message, Request::Apply { .. })));
    joined.requests.len()
}

#[test]
fn requests_that_only_send_files_are_joined() {
    let requests = [&["a", "a/b"][..], &["a/c"], &["b"]].map(|paths| apply(changes(paths)));
    assert_eq!(count(requests), 3);
}

#[test]
fn a_request_of_another_kind_is_answered_on_its_own() {
    let compare = Request::CompareIndex {
        key: key(),
        digest: Digest::of(&Index::new()),
        check: FileCheck::None,
    };
    assert_eq!(count([compare, apply(changes(&["a"]))]), 1);
}

/// A step has room for each path once, and a directory has to come before what is in it.
#[test]
fn a_request_with_earlier_paths_is_not_joined() {
    for second in ["a", "b"] {
        let requests = [&["b"], &[second]].map(|paths| apply(changes(paths)));
        assert_eq!(count(requests), 1);
    }
}

/// What these do depends on the files that are in place before them.
#[test]
fn a_request_that_does_more_than_send_files_is_not_joined() {
    let with_removal = Changes {
        removals: vec![Removal::Remove(path("old"))],
        ..changes(&["b"])
    };
    let with_source = |source| {
        let mut changes = changes(&["b"]);
        changes.puts[0].source = source;
        apply(changes)
    };
    let copy = ContentSource::Copy {
        from: path("old"),
        size: 1,
    };
    let from_base = Request::Apply {
        key: key(),
        base: Some(key()),
        changes: changes(&["b"]),
    };

    for other in [
        apply(with_removal),
        with_source(ContentSource::InPlace),
        with_source(copy),
        from_base,
    ] {
        assert_eq!(count([apply(changes(&["a"])), other.clone()]), 1);
        assert_eq!(count([other, apply(changes(&["c"]))]), 1);
    }
}

#[test]
fn a_request_for_a_new_sync_with_the_same_name_is_not_joined() {
    let other = Request::Apply {
        key: SyncKey {
            id: Id::random(),
            ..key()
        },
        base: None,
        changes: changes(&["b"]),
    };
    assert_eq!(count([apply(changes(&["a"])), other]), 1);
}

mod limits {
    use super::*;

    /// Returns requests with one directory each, whose path has at least `length` bytes.
    fn requests(length: usize) -> impl Iterator<Item = Request> {
        (0..2 * MAX_CHANGES).map(move |number| {
            let names = format!("/{number:0100}").repeat(length / 101);
            apply(changes(&[&format!("{number:0100}{names}")]))
        })
    }

    #[test]
    fn of_the_number_of_changes_are_those_of_one_message() {
        assert_eq!(count(requests(0)), MAX_CHANGES);
    }

    #[test]
    fn of_the_length_of_the_paths_are_those_of_one_message() {
        let length = 3 * 101;
        assert_eq!(count(requests(length)), MAX_PATHS_LENGTH / (length + 100));
    }

    #[test]
    fn of_the_content_apply_to_its_uncompressed_length() {
        let content = Compressed::new(&[0; 512 * 1024]);
        let requests = requests(0).map(|request| match request {
            Request::Apply { changes, .. } => apply(Changes {
                contents: content.clone(),
                ..changes
            }),
            request => request,
        });
        assert_eq!(count(requests), 16);
    }
}
