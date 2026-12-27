use super::*;
use crate::sync::index::ContentId;

/// The comparison agrees with whatever we expect, so a path that has no name would make the flush succeed
/// while the server has something else.
#[test]
fn every_entry_that_an_expectation_takes_from_the_server_has_a_name() {
    let path = |path: &str| WirePath::try_from(path.to_owned()).unwrap();
    let file = |content: &[u8]| Entry::file(ContentId::of(content));
    let scan = Scan {
        index: Arc::new([(path("a"), file(b"new")), (path("b"), file(b"new"))].into()),
        size: 0,
        left_out: Vec::new(),
        patterns: None,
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
