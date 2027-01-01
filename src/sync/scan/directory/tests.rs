use std::{
    fs,
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime},
};

use cap_std::fs::Dir;

use super::*;
use crate::{
    sync::{
        index::Executable,
        scan::Root,
        source::{self, Kind, Stat},
    },
    test_directory::{TestDirectory, open},
};

type Listed = (String, Kind, (Stat, Executable));

/// Lists `path` in `root`, sorted by name.
fn list_all(root: &Path, path: &str) -> Vec<Listed> {
    let handle: Arc<Dir> = open(root);
    let root = Root {
        handle: &handle,
        path: root,
    };

    let mut listed = Vec::new();
    list(root, path, |entry| {
        listed.push((
            entry.name().to_str().unwrap().to_owned(),
            entry.kind().unwrap(),
            entry.metadata().unwrap(),
        ));
    })
    .unwrap();
    listed.sort_by(|(a, ..), (b, ..)| a.cmp(b));
    listed
}

/// Otherwise a scan would read a file again whose metadata comes from the opened file.
#[test]
fn has_the_metadata_that_the_opened_file_has() {
    let directory = TestDirectory::new();
    let epoch = SystemTime::UNIX_EPOCH;
    let times = [
        epoch - Duration::from_millis(1500),
        epoch,
        epoch + Duration::new(1_700_000_000, 123_456_700),
        epoch + Duration::from_secs(5_000_000_000),
    ];
    for (number, time) in times.into_iter().enumerate() {
        let path = directory.path().join(number.to_string());
        fs::write(&path, "x".repeat(number)).unwrap();
        let file = fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(time).unwrap();
    }

    let listed = list_all(directory.path(), "");
    assert_eq!(listed.len(), times.len());
    for (name, kind, metadata) in listed {
        let opened = fs::File::open(directory.path().join(&name)).unwrap();
        let expected = opened.metadata().unwrap();
        let executable = source::executable(&expected);
        assert_eq!(kind, Kind::File);
        assert_eq!(
            metadata,
            (Stat::of(&expected).unwrap(), executable),
            "{name}"
        );
    }
}

#[test]
fn has_the_entries_of_a_nested_directory() {
    let directory = TestDirectory::new();
    fs::create_dir_all(directory.path().join("a/b/c")).unwrap();
    fs::write(directory.path().join("a/b/file"), "").unwrap();

    let listed = list_all(directory.path(), "a/b");
    let names: Vec<_> = listed
        .iter()
        .map(|(name, kind, _)| (&**name, *kind))
        .collect();
    assert_eq!(names, [("c", Kind::Directory), ("file", Kind::File)]);
}

#[cfg(unix)]
#[test]
fn does_not_follow_a_symlink() {
    let directory = TestDirectory::new();
    std::os::unix::fs::symlink("missing", directory.path().join("link")).unwrap();

    let [(_, kind, (stat, _))] = list_all(directory.path(), "").try_into().unwrap();
    assert_eq!(kind, Kind::Symlink);
    assert_eq!(stat.size, "missing".len() as u64);
}
