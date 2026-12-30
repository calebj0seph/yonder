use proptest::{collection::btree_map, prelude::*, sample::select};

use super::*;
use crate::sync::index::ContentId;

const FILE: Entry = Entry::file(ContentId([0; 32]));

fn path(path: &str) -> WirePath {
    path.to_owned().try_into().unwrap()
}

/// Generates valid directory indexes from a small set of paths and entries so two indexes overlap
/// heavily.
fn index() -> impl Strategy<Value = Index> {
    let paths = select(vec!["a", "a/b", "a/b/c", "a/d", "ab", "e", "e/f"]);
    let entries = select(vec![
        FILE,
        Entry::file(ContentId([1; 32])),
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

/// Paths called `d` are left out, and paths called `f` cannot be read.
fn absence(path: &WirePath, _: &Entry) -> Absence {
    match path.name() {
        "d" => Absence::LeftOut,
        "f" => Absence::Unread,
        _ => Absence::Gone,
    }
}

/// Checks the paths to create, change, remove, forget and keep.
#[track_caller]
fn expect(client: &[(&str, Entry)], server: &[(&str, Entry)], expected: [&[&str]; 5]) {
    let index = |entries: &[(&str, Entry)]| {
        entries
            .iter()
            .map(|&(text, entry)| (path(text), entry))
            .collect::<Index>()
    };
    let differences = compare(&index(client), &index(server), absence);

    let [create, change, remove, forget, keep] =
        expected.map(|paths| paths.iter().map(|text| path(text)).collect());
    let expected = Differences {
        create,
        change,
        remove,
        forget,
        keep,
    };

    assert_eq!(differences, expected);
}

proptest! {
    #[test]
    fn makes_the_server_equal_to_the_client(mut client in index(), mut server in index()) {
        let differences = compare(&client, &server, absence);
        let Differences { create, change, remove, forget, keep } = &differences;

        for path in create {
            prop_assert_eq!(server.insert(path.clone(), client[path]), None);
        }

        for path in change {
            let old = server.insert(path.clone(), client[path]);
            prop_assert!(old.is_some_and(|old| old != client[path]));
        }

        for (list, reason) in [(remove, Absence::Gone), (forget, Absence::LeftOut)] {
            for path in list {
                prop_assert_eq!(absence(path, &FILE), reason);
                prop_assert!(server.remove(path).is_some());
            }
        }

        for path in keep {
            prop_assert_eq!(absence(path, &FILE), Absence::Unread);
            prop_assert_eq!(client.insert(path.clone(), server[path]), None);
        }

        prop_assert_eq!(server, client);
        for list in [create, change, remove, forget, keep] {
            prop_assert!(list.is_sorted());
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
        [&[], &["a"], &["a/b", "a/b/c"], &[], &[]],
    );
}

#[test]
fn a_file_that_becomes_a_directory_gets_what_is_in_it() {
    expect(
        &[("a", Entry::Directory), ("a/b", FILE)],
        &[("a", FILE)],
        [&["a/b"], &["a"], &[], &[], &[]],
    );
}
