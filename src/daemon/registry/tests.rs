use std::{
    sync::atomic::{AtomicBool, Ordering},
    thread,
};

use super::*;
use crate::test_directory::TestDirectory;

fn registry() -> (TestDirectory, Registry) {
    let directory = TestDirectory::new();
    let registry = Registry::open(directory.path().join("syncs.json")).unwrap();
    (directory, registry)
}

fn add_sync(registry: &mut Registry) -> io::Result<()> {
    let sync = Sync {
        id: Id::random(),
        directory: LocalDirectory::find(&std::env::temp_dir()).unwrap(),
        servers: BTreeSet::from(["devbox".to_owned().try_into().unwrap()]),
        direction: Direction::ClientToServer,
        state: SyncState::Started,
        has_seen_ignore_file: false,
    };
    registry.change(|syncs| {
        syncs.insert("my-project".to_owned().try_into().unwrap(), sync);
    })
}

#[test]
fn keeps_its_content_after_a_restart() {
    let (_directory, mut registry) = registry();
    add_sync(&mut registry).unwrap();
    let reopened = Registry::open(registry.path.clone()).unwrap();
    assert_eq!(reopened.syncs(), registry.syncs());
    assert_eq!(reopened.client(), registry.client());
}

#[test]
fn does_not_replace_a_damaged_file() {
    let (_directory, registry) = registry();
    fs::write(&registry.path, "{").unwrap();
    assert!(Registry::open(registry.path.clone()).is_err());
    assert_eq!(fs::read_to_string(&registry.path).unwrap(), "{");
}

#[test]
fn stays_the_same_when_the_disk_fails() {
    let (directory, mut registry) = registry();
    std::fs::remove_dir_all(directory.path()).unwrap();
    assert!(add_sync(&mut registry).is_err());
    assert!(registry.syncs().is_empty());
}

/// A daemon that dies at a moment without the file would come back as another client.
#[test]
fn is_never_missing_during_a_change() {
    let (_directory, mut registry) = registry();
    add_sync(&mut registry).unwrap();
    let path = registry.path.clone();
    let is_done = AtomicBool::new(false);
    let missing_count = thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let mut missing_count = 0;
            while !is_done.load(Ordering::Relaxed) {
                let found = fs::metadata(&path);
                let is_missing = |error: io::Error| error.kind() == io::ErrorKind::NotFound;
                missing_count += usize::from(found.is_err_and(is_missing));
            }
            missing_count
        });
        let added = (0..200).try_for_each(|_| add_sync(&mut registry));
        // The thread would otherwise go on for ever after a failure.
        is_done.store(true, Ordering::Relaxed);
        let missing_count = watcher.join().unwrap();
        added.unwrap();
        missing_count
    });
    assert_eq!(missing_count, 0);
}
