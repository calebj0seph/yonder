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
    unreadable: Vec<&'static str>,
    /// Whether the filesystem treats paths as case-insensitive.
    ignores_case: bool,
}

impl Client for Now {
    fn find(&self, path: &WirePath) -> io::Result<Option<bool>> {
        Ok(self.existing.contains(&path.as_str()).then_some(true))
    }

    fn has_other_name(&self, _path: &WirePath) -> bool {
        self.ignores_case
    }

    fn read_error(&self, path: &WirePath) -> Option<String> {
        let is_unreadable = self.unreadable.contains(&path.as_str());
        is_unreadable.then(|| "locked".to_owned())
    }
}

fn scan(index: Index) -> Scan {
    Scan {
        index: Arc::new(index),
        size: 0,
        large: Arc::default(),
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

/// The server would otherwise lose the directory and get nothing in its place.
#[test]
fn keeps_a_directory_whose_new_file_cannot_be_read() {
    let client = scan(index(&[("a", "new"), ("ab", "")]));
    let server = index(&[("a/", ""), ("a/x", ""), ("b", "")]);
    let now = Now {
        unreadable: vec!["a"],
        ..Now::default()
    };

    let plan = Plan::new(&client, &server, &BTreeSet::new(), &now);
    assert_eq!(plan.unread.len(), 1);
    assert_eq!(plan.unread[0].0, path("a"));
    assert_eq!(removed(&plan), ["b"]);
    assert_eq!(put(&plan), [("ab", false)]);

    let kept: BTreeSet<_> = plan.kept.into_iter().collect();
    assert_eq!(kept, BTreeSet::from(["a", "a/x"].map(path)));
}

/// A switch of branches can bring the directory back after the scan has seen a file there.
#[test]
fn keeps_a_directory_that_is_back_in_the_place_of_a_file() {
    let client = scan(index(&[("a", "new")]));
    let server = index(&[("a/", ""), ("a/x", "")]);
    let now = Now {
        existing: vec!["a", "a/x"],
        ..Now::default()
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
    let mut executable = index(&[("a", ""), ("b", ""), ("c", "new"), ("d", "")]);
    for entry in executable.values_mut() {
        if let Entry::File { executable, .. } = entry {
            *executable = Executable::Yes;
        }
    }

    let server = index(&[("a", ""), ("b", ""), ("c", "old")]);
    // The server's file `b` can have any content.
    let drifted = BTreeSet::from([path("b")]);

    let plan = Plan::new(&scan(executable), &server, &drifted, &Now::default());
    let has_content: Vec<_> = plan.puts.iter().map(|put| put.has_content).collect();
    assert_eq!(has_content, [true, false, false, false]);
}

/// The server deletes the source file with the last copy, and on a case- or normalisation-insensitive disk
/// both spellings of `caf\u{e9}` can refer to the directory being removed.
#[test]
fn copies_a_large_file_unless_something_that_goes_is_in_its_way() {
    let files = [
        ("a", "1"),
        ("b", "1"),
        ("c", "2"),
        ("caf\u{e9}/", ""),
        ("caf\u{e9}/a", "1"),
    ];

    let mut client = scan(index(&files));
    let seen = Stat::of(&std::fs::metadata("Cargo.toml").unwrap()).unwrap();
    let large = client.index.keys().map(|path| (path.clone(), seen));
    client.large = Arc::new(large.collect());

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

/// The scan can miss a path while another file is being moved into its place.
#[test]
fn removes_nothing_that_is_there_after_all() {
    let client = scan(index(&[("other", "")]));
    let server = index(&[("a/", ""), ("a/x", ""), ("gone", ""), ("other", "")]);
    let now = Now {
        existing: vec!["a", "a/x"],
        ..Now::default()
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
        ..Now::default()
    };

    let plan = Plan::new(&client, &index(&[("a", "")]), &BTreeSet::new(), &now);
    assert_eq!(removed(&plan), ["a"]);
    assert_eq!(plan.unread, []);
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

/// Renaming a file only in case keeps the file locally, so the server must not remove the old name until it
/// receives the new one.
mod another_capitalisation {
    use super::*;

    #[test]
    fn keeps_a_file_that_the_scan_could_not_read() {
        let mut client = scan(index(&[("other", "")]));
        client.left_out.push(LeftOut {
            path: "FILE".to_owned(),
            reason: Reason::Unreadable,
            message: "locked".to_owned(),
        });

        let server = index(&[("file", ""), ("gone", ""), ("other", "")]);
        let mut now = Now {
            ignores_case: true,
            ..Now::default()
        };

        let plan = Plan::new(&client, &server, &BTreeSet::new(), &now);
        assert_eq!(removed(&plan), ["gone"]);
        assert_eq!(plan.kept, [path("file")]);
        let reason = Unread::Unreadable("locked".to_owned());
        assert_eq!(plan.unread, [(path("file"), reason)]);

        // On a case-sensitive filesystem, `file` and `FILE` are separate files, so `file` really is gone.
        now.ignores_case = false;
        let plan = Plan::new(&client, &server, &BTreeSet::new(), &now);
        assert_eq!(removed(&plan), ["gone", "file"]);
    }

    /// The scan can still know the file's content from before another program locked it.
    #[test]
    fn keeps_a_file_that_cannot_be_read_any_more() {
        let client = scan(index(&[("Docs/", ""), ("Docs/a", ""), ("Docs/b", "")]));
        let server = index(&[("docs/", ""), ("docs/a", ""), ("docs/b", "")]);
        let now = Now {
            unreadable: vec!["Docs/a"],
            ignores_case: true,
            ..Now::default()
        };

        let plan = Plan::new(&client, &server, &BTreeSet::new(), &now);
        assert_eq!(removed(&plan), ["docs/b"]);
        let kept: BTreeSet<_> = plan.kept.into_iter().collect();
        assert_eq!(kept, BTreeSet::from(["docs", "docs/a"].map(path)));
    }
}
