use std::sync::Arc;

use super::*;
use crate::sync::{
    ignore::Patterns,
    index::{ContentId, Executable},
    scan::{LeftOut, Reason},
};

fn path(path: &str) -> WirePath {
    path.to_owned().try_into().unwrap()
}

/// Builds an [`Index`] from `(path, content)` pairs, treating paths ending in `/` as directories.
fn index(paths: &[(&str, &str)]) -> Index {
    paths
        .iter()
        .map(|(text, content)| match text.strip_suffix('/') {
            Some(directory) => (path(directory), Entry::Directory),
            None => (path(text), Entry::file(ContentId::of(content.as_bytes()))),
        })
        .collect()
}

/// The client's directory after the scan.
#[derive(Default)]
struct Now {
    existing: Vec<&'static str>,
}

impl Client for Now {
    fn find(&self, path: &WirePath) -> io::Result<Option<bool>> {
        Ok(self.existing.contains(&path.as_str()).then_some(true))
    }
}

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

fn removed(plan: &Plan) -> Vec<&str> {
    plan.removals
        .iter()
        .map(|removal| removal.path().as_str())
        .collect()
}

fn put(plan: &Plan) -> Vec<(&str, bool)> {
    plan.puts
        .iter()
        .map(|put| (put.path.as_str(), put.replaces_file))
        .collect()
}

#[test]
fn removes_first_what_changes_between_a_file_and_a_directory() {
    let client = scan(index(&[
        ("a", "new"),
        ("b/", ""),
        ("b/c", ""),
        ("d", "new"),
    ]));
    let server = index(&[("a/", ""), ("a/x", ""), ("b", ""), ("d", "old")]);

    let plan = Plan::new(&client, &server, &BTreeSet::new(), &Now::default());
    assert_eq!(removed(&plan), ["b", "a/x", "a"]);
    let expected = [("a", false), ("b", true), ("b/c", false), ("d", true)];
    assert_eq!(put(&plan), expected);
    assert_eq!(plan.kept, []);
}

/// A switch of branches can bring the directory back after the scan has seen a file there.
#[test]
fn keeps_a_directory_that_is_back_in_the_place_of_a_file() {
    let client = scan(index(&[("a", "new")]));
    let server = index(&[("a/", ""), ("a/x", "")]);
    let now = Now {
        existing: vec!["a", "a/x"],
    };

    let plan = Plan::new(&client, &server, &BTreeSet::new(), &now);
    assert_eq!(removed(&plan), [""; 0]);
    assert_eq!(put(&plan), []);
    assert_eq!(plan.unread, [(path("a"), Unread::Changing)]);
}

#[test]
fn sends_a_drifted_file_again_if_the_client_has_it() {
    let client = scan(index(&[("a", "")]));
    let server = index(&[("a", ""), ("gone", "")]);
    let drifted = BTreeSet::from(["a", "gone", "never-there"].map(path));

    let plan = Plan::new(&client, &server, &drifted, &Now::default());
    assert_eq!(put(&plan), [("a", true)]);
    assert_eq!(removed(&plan), ["gone"]);
}

#[test]
fn sends_no_content_for_a_new_executable_bit() {
    let mut executable = index(&[("a", "1"), ("b", "1"), ("c", "2"), ("d", "1")]);
    for entry in executable.values_mut() {
        if let Entry::File { executable, .. } = entry {
            *executable = Executable::Yes;
        }
    }

    let server = index(&[("a", "1"), ("b", "1"), ("c", "old")]);
    // The server's file `b` can have any content.
    let drifted = BTreeSet::from([path("b")]);

    let plan = Plan::new(&scan(executable), &server, &drifted, &Now::default());
    let has_content = plan.puts.iter().map(|put| put.has_content);
    assert!(has_content.eq([true, false, false, false]));
    let is_copied = plan.puts.iter().map(|put| put.copied_from.is_some());
    assert!(is_copied.eq([false, true, false, true]));
}

/// The server deletes the source file with the last copy, and on a case- or normalisation-insensitive disk
/// both spellings of `caf\u{e9}` can refer to the directory being removed.
#[test]
fn copies_a_file_unless_something_that_goes_is_in_its_way() {
    let files = [
        ("a", "1"),
        ("b", "1"),
        ("c", "2"),
        ("caf\u{e9}/", ""),
        ("caf\u{e9}/a", "1"),
    ];

    let client = scan(index(&files));
    let server = index(&[
        ("CAFE\u{301}/", ""),
        ("CAFE\u{301}/a", "1"),
        ("drifted", "2"),
    ]);
    let drifted = BTreeSet::from([path("drifted")]);

    let plan = Plan::new(&client, &server, &drifted, &Now::default());

    let copies: Vec<_> = plan
        .puts
        .iter()
        .filter_map(|put| {
            let source = put.copied_from.as_ref()?;
            Some((put.path.as_str(), source.is_last_use))
        })
        .collect();
    assert_eq!(copies, [("a", false), ("b", true)]);
}

/// The user may be deleting the whole local directory.
#[test]
fn can_leave_everything_that_has_to_wait_for_a_deletion() {
    let client = scan(index(&[
        ("New/", ""),
        ("New/a", "1"),
        ("directory", "2"),
        ("edited", "new"),
        ("file/", ""),
        ("file/inside", "3"),
        ("renamed", "4"),
    ]));
    let server = index(&[
        ("directory/", ""),
        ("directory/inside", "5"),
        ("edited", "old"),
        ("file", "6"),
        ("new/", ""),
        ("new/a", "1"),
        ("old-name", "4"),
    ]);

    let mut plan = Plan::new(&client, &server, &BTreeSet::new(), &Now::default());
    plan.hold_removals();
    assert_eq!(plan.removals, []);
    assert_eq!(put(&plan), [("edited", true), ("renamed", false)]);
    // The server must not delete the source of the copy.
    let source = CopySource {
        path: path("old-name"),
        is_last_use: false,
    };
    assert_eq!(plan.puts[1].copied_from, Some(source));

    // After the flush, the server has what it had and the two files.
    let held: HashSet<_> = plan.held.iter().map(WirePath::as_str).collect();
    let waiting = ["New", "New/a", "directory", "file", "file/inside"];
    let to_delete = ["directory/inside", "new", "new/a", "old-name"];
    assert_eq!(held, waiting.into_iter().chain(to_delete).collect());
}

/// The server refuses to forget a directory while its index has something inside.
#[test]
fn forgets_what_contains_nothing_to_delete_without_waiting() {
    let mut client = scan(index(&[("New/", ""), ("New/stays", "")]));
    client.patterns = Some(Arc::new(Patterns::parse(b"excluded\n").unwrap()));
    let server = index(&[
        ("New/", ""),
        ("New/stays", ""),
        ("directory/", ""),
        ("directory/excluded", ""),
        ("excluded/", ""),
        ("excluded/inside", ""),
        ("new/", ""),
        ("new/gone", ""),
        ("new/stays", ""),
    ]);

    let mut plan = Plan::new(&client, &server, &BTreeSet::new(), &Now::default());
    plan.keep_shared_files(&server);
    plan.hold_removals();
    let forgotten = [
        "new/stays",
        "excluded/inside",
        "excluded",
        "directory/excluded",
    ];
    assert_eq!(
        plan.removals,
        forgotten.map(|name| Removal::Forget(path(name)))
    );
    assert_eq!(plan.held, ["new/gone", "new", "directory"].map(path));
}

/// That would take longer than sending them, and there can be many.
#[test]
fn copies_no_empty_files() {
    let client = scan(index(&[("a", ""), ("b", "")]));
    let server = index(&[("a", "")]);
    let plan = Plan::new(&client, &server, &BTreeSet::new(), &Now::default());
    assert_eq!(plan.puts[0].copied_from, None);
}

/// The scan can miss a path while another file is being moved into its place.
#[test]
fn removes_nothing_that_is_there_after_all() {
    let client = scan(index(&[("other", "")]));
    let server = index(&[("a/", ""), ("a/x", ""), ("gone", ""), ("other", "")]);
    let now = Now {
        existing: vec!["a", "a/x"],
    };

    let plan = Plan::new(&client, &server, &BTreeSet::new(), &now);
    assert_eq!(removed(&plan), ["gone"]);
    assert_eq!(plan.unread, [(path("a"), Unread::Changing)]);
    assert_eq!(plan.kept, ["a", "a/x"].map(path));
}

/// The ignore pattern matches only a directory (`a/`), so the existing file `a` on the server should still
/// be removed.
#[test]
fn removes_a_file_whose_place_an_ignored_directory_took() {
    let mut client = scan(Index::new());
    client.patterns = Some(Arc::new(Patterns::parse(b"a/\n").unwrap()));
    let now = Now {
        existing: vec!["a"],
    };

    let plan = Plan::new(&client, &index(&[("a", "")]), &BTreeSet::new(), &now);
    assert_eq!(removed(&plan), ["a"]);
    assert_eq!(plan.unread, []);
}

/// A name that is not valid Unicode can look like another one when it is shown.
#[test]
fn keeps_an_unreadable_file_beside_a_name_that_looks_the_same() {
    for lookalike_count in 1..4 {
        let left_out = |reason| LeftOut {
            path: "report-\u{fffd}".to_owned(),
            reason,
            message: String::new(),
        };
        let mut client = scan(Index::new());
        client.left_out = vec![left_out(Reason::Unreadable)];
        client
            .left_out
            .resize(1 + lookalike_count, left_out(Reason::UnsupportedName));

        let server = index(&[("report-\u{fffd}", "")]);
        let plan = Plan::new(&client, &server, &BTreeSet::new(), &Now::default());
        assert_eq!(plan.removals, []);
        assert_eq!(plan.kept, [path("report-\u{fffd}")]);
    }
}

/// When the scan misses `x` and a new `X` has the same content, the server records both names for one file.
/// `x` is gone later.
#[test]
fn keeps_a_file_that_the_server_also_has_under_a_name_that_stays() {
    let client = scan(index(&[("X", ""), ("copy", "")]));
    let server = index(&[("X", ""), ("gone", ""), ("x", "")]);

    let mut plan = Plan::new(&client, &server, &BTreeSet::new(), &Now::default());
    plan.puts[0].copied_from = Some(CopySource {
        path: path("x"),
        is_last_use: true,
    });
    plan.keep_shared_files(&server);

    let expected = [Removal::Forget(path("x")), Removal::Remove(path("gone"))];
    assert_eq!(plan.removals, expected);
    let source = plan.puts[0].copied_from.as_ref().unwrap();
    assert!(!source.is_last_use);

    // `x` is excluded now, so its file has to stay when `X` is deleted.
    let mut client = scan(Index::new());
    client.patterns = Some(Arc::new(Patterns::parse(b"x\n").unwrap()));
    let server = index(&[("X", ""), ("x", "")]);
    let mut plan = Plan::new(&client, &server, &BTreeSet::new(), &Now::default());
    plan.keep_shared_files(&server);
    let expected = ["x", "X"].map(|name| Removal::Forget(path(name)));
    assert_eq!(plan.removals, expected);
}

/// The client would otherwise compare its file with a version that the server no longer has.
#[test]
fn the_index_does_not_tell_the_content_of_a_file_that_was_modified_on_the_server() {
    let client = scan(index(&[
        ("changed", "new"),
        ("drifted", "new"),
        ("other", "new"),
    ]));
    let server = index(&[("changed", "old"), ("drifted", "old"), ("other/", "")]);
    let drifted = BTreeSet::from([path("drifted")]);

    let plan = Plan::new(&client, &server, &drifted, &Now::default());
    let contents: Vec<_> = plan
        .puts
        .iter()
        .map(|put| (put.path.as_str(), put.server_content))
        .collect();
    let old = Some(ContentId::of(b"old"));
    assert_eq!(
        contents,
        [("changed", old), ("drifted", None), ("other", None)]
    );
}
