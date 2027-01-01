use super::*;
use crate::sync::index::ContentId;

fn scan(index: Index) -> Scan {
    Scan {
        started: 0,
        index: Arc::new(index),
        size: 0,
        large: Arc::default(),
        link_targets: HashSet::default(),
        left_out: Vec::new(),
        patterns: None,
        ignore_file: None,
    }
}

/// Index comparison can succeed while out of sync unless an unread path accounts for every entry kept from
/// the server.
#[test]
fn every_entry_that_an_expectation_takes_from_the_server_has_a_name() {
    let path = |path: &str| WirePath::try_from(path.to_owned()).unwrap();
    let file = |content: &[u8]| Entry::file(ContentId::of(content));

    let scan = scan([(path("a"), file(b"new")), (path("b"), file(b"new"))].into());

    let server = [
        (path("a"), Entry::Directory),
        (path("a/x"), file(b"old")),
        (path("b"), file(b"old")),
    ]
    .into();

    let sent = Sent {
        unread: vec![(path("b"), Unread::Changing)],
        ..Sent::default()
    };

    let kept = ["a", "a/x"].map(path);
    let expected = Expectation::new(&scan, &server, &kept, &[], Vec::new(), sent);

    assert_eq!(expected.index, Some(server));
    let names: Vec<_> = expected.unread.iter().map(|one| &one.path).collect();
    assert_eq!(names, ["b", "a"]);
}

/// Nothing is wrong with them, so they are no failure, and the server need not send its whole index because of
/// them.
#[test]
fn an_expectation_has_the_held_paths_as_they_are_on_the_server() {
    let index = |paths: &[&str]| -> Index {
        let entry = |path: &&str| {
            let content = ContentId::of(path.as_bytes());
            (path.to_string().try_into().unwrap(), Entry::file(content))
        };
        paths.iter().map(entry).collect()
    };
    let scan = scan(index(&["waiting", "new"]));
    let server = index(&["to-delete"]);

    let held = ["to-delete", "waiting"].map(|path| path.to_owned().try_into().unwrap());
    let expected = Expectation::new(&scan, &server, &[], &held, Vec::new(), Sent::default());
    assert_eq!(expected.index, Some(index(&["new", "to-delete"])));
    assert!(expected.unread.is_empty());
}

/// A server can refuse a large file before any of its content is sent, or fail in the middle of it.
#[test]
fn a_large_file_counts_as_sent_from_its_first_content() {
    let key = SyncKey {
        name: "my-project".to_owned().try_into().unwrap(),
        id: crate::sync::id::Id::random(),
    };

    let start = |path: &str| Request::StartFile {
        key: key.clone(),
        number: 1,
        path: path.to_owned().try_into().unwrap(),
        size: 1,
        block_length: 8192,
        copies: Vec::new(),
    };

    let part = Request::FileData {
        key: key.clone(),
        content: crate::protocol::content::Compressed::new(b"content"),
    };

    let mut sent = SentContent::default();
    for request in [start("refused"), start("broken-off"), part.clone(), part] {
        sent.add(SentContent::of(&request));
    }

    assert_eq!(sent.paths, ["broken-off"]);
    assert!(sent.bytes > 0);
}
