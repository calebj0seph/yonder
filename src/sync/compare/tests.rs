use proptest::{collection::btree_map, prelude::*, sample::select};

use super::*;
use crate::sync::index::ContentId;

const FILE: Entry = Entry::File(ContentId([0; 32]));

fn path(path: &str) -> WirePath {
    path.to_owned().try_into().unwrap()
}

/// An index that a directory can have, over a few paths and contents, so that two of them have much in
/// common.
fn index() -> impl Strategy<Value = Index> {
    let paths = select(vec!["a", "a/b", "a/b/c", "a/d", "ab", "e", "e/f"]);
    let entries = select(vec![
        FILE,
        Entry::File(ContentId([1; 32])),
        Entry::Symlink(ContentId([0; 32])),
        Entry::Directory,
    ]);
    btree_map(paths.prop_map(path), entries, 0..8).prop_map(|mut index| {
        let paths: Vec<_> = index.keys().cloned().collect();
        for path in paths {
            let mut parts: Vec<_> = path.with_parents().collect();
            parts.pop();
            for parent in parts {
                index.insert(self::path(parent), Entry::Directory);
            }
        }
        index
    })
}

/// Checks the paths to create, change, remove and keep. Everything called `left` is left alone.
#[track_caller]
fn expect(client: &[(&str, Entry)], server: &[(&str, Entry)], expected: [&[&str]; 4]) {
    let index = |entries: &[(&str, Entry)]| {
        let entries = entries.iter().map(|&(text, entry)| (path(text), entry));
        entries.collect::<Index>()
    };
    let is_left_alone = |path: &WirePath, _: &Entry| path.as_str().ends_with("left");
    let differences = compare(&index(client), &index(server), is_left_alone);
    let [create, change, remove, keep] =
        expected.map(|paths| paths.iter().map(|text| path(text)).collect());
    let expected = Differences {
        create,
        change,
        remove,
        keep,
    };
    assert_eq!(differences, expected);
}

proptest! {
    #[test]
    fn makes_the_server_equal_to_the_client(client in index(), mut server in index()) {
        let is_left_alone = |path: &WirePath, _: &Entry| path.as_str() == "a/b/c";
        let before = server.clone();
        let differences = compare(&client, &server, is_left_alone);
        let Differences { create, change, remove, keep } = &differences;

        for path in create {
            prop_assert_eq!(server.insert(path.clone(), client[path]), None);
        }
        for path in change {
            let old = server.insert(path.clone(), client[path]);
            prop_assert!(old.is_some_and(|old| old != client[path]));
        }
        for path in remove {
            prop_assert!(!is_left_alone(path, &FILE));
            prop_assert!(server.remove(path).is_some());
        }
        for path in keep {
            // It is left alone, or it is a directory that holds such a path.
            let left = keep.iter().find(|kept| is_left_alone(kept, &FILE));
            prop_assert!(left.unwrap().with_parents().any(|part| part == path.as_str()));
            prop_assert!(server.remove(path).is_some());
        }
        prop_assert_eq!(server, client);
        for list in [create, change, remove, keep] {
            prop_assert!(list.is_sorted());
        }
        // No removal takes away what stays.
        for path in remove.iter().filter(|path| before[*path] == Entry::Directory) {
            let inside = format!("{}/", path.as_str());
            prop_assert!(!keep.iter().any(|kept| kept.as_str().starts_with(&inside)));
        }
    }
}

#[test]
fn a_directory_that_becomes_a_file_loses_what_is_in_it() {
    expect(
        &[("a", FILE)],
        &[
            ("a", Entry::Directory),
            ("a/b", Entry::Directory),
            ("a/b/c", FILE),
        ],
        [&[], &["a"], &["a/b", "a/b/c"], &[]],
    );
}

#[test]
fn a_file_that_becomes_a_directory_gets_what_is_in_it() {
    expect(
        &[("a", Entry::Directory), ("a/b", FILE)],
        &[("a", FILE)],
        [&["a/b"], &["a"], &[], &[]],
    );
}

/// Yonder cannot delete a directory whose content stays.
#[test]
fn a_directory_stays_with_what_is_left_alone_in_it() {
    expect(
        &[],
        &[
            ("a", Entry::Directory),
            ("a/b", Entry::Directory),
            ("a/b/left", FILE),
            ("a/c", FILE),
        ],
        [&[], &[], &["a/c"], &["a", "a/b", "a/b/left"]],
    );
}
