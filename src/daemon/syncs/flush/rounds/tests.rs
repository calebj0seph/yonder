use super::*;
use crate::sync::index::ContentId;

/// Index comparison can succeed while out of sync unless an unread path accounts for every entry kept from
/// the server.
#[test]
fn every_entry_that_an_expectation_takes_from_the_server_has_a_name() {
    let path = |path: &str| WirePath::try_from(path.to_owned()).unwrap();
    let file = |content: &[u8]| Entry::file(ContentId::of(content));

    let scan = Scan {
        started: 0,
        index: Arc::new([(path("a"), file(b"new")), (path("b"), file(b"new"))].into()),
        size: 0,
        large: Arc::default(),
        link_targets: HashSet::default(),
        left_out: Vec::new(),
        patterns: None,
        ignore_file: None,
    };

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
    let expected = Expectation::new(&scan, &server, &kept, Vec::new(), sent);

    assert_eq!(expected.index, Some(server));
    let names: Vec<_> = expected.unread.iter().map(|one| &one.path).collect();
    assert_eq!(names, ["b", "a"]);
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
        transfer: crate::protocol::message::Transfer::whole(1),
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
