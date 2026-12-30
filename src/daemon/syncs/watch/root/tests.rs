use std::fs;

use super::*;
use crate::{daemon::local::LocalDirectory, test_directory::TestDirectory};

#[test]
fn keeps_no_directory_whose_file_system_counts_no_links() {
    let place = TestDirectory::new();
    let path = place.path().join("root");
    fs::create_dir(&path).unwrap();
    let directory = LocalDirectory::find(&path).unwrap();
    let open_directory = directory.open().unwrap().unwrap();

    // Removing the directory makes `is_deleted()` true immediately, as on a file system that does not track
    // link counts.
    fs::remove_dir(&path).unwrap();

    let root = WatchedRoot::default();
    root.keep(open_directory);
    assert!(root.is_closed());
    assert!(!root.is_deleted());
}

/// The caller that closes [`WatchedRoot`] may not know the directory was deleted.
#[test]
fn keeps_the_proof_of_a_deletion_until_it_is_stored() {
    let place = TestDirectory::new();
    let path = place.path().join("root");
    fs::create_dir(&path).unwrap();
    let directory = LocalDirectory::find(&path).unwrap();

    let root = WatchedRoot::default();
    root.keep(directory.open().unwrap().unwrap());

    fs::remove_dir(&path).unwrap();
    root.close();
    assert!(root.is_deleted());
}
