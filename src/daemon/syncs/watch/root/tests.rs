use std::fs;

use super::*;
use crate::{daemon::local::LocalDirectory, test_directory::TestDirectory};

#[test]
fn keeps_no_directory_whose_file_system_counts_no_links() {
    let place = TestDirectory::new();
    let path = place.path().join("root");
    fs::create_dir(&path).unwrap();
    let directory = LocalDirectory::find(&path).unwrap();
    let directory = directory.open().unwrap().unwrap();
    // From here on, the count is 0, as it always is on such a file system.
    fs::remove_dir(&path).unwrap();
    let root = WatchedRoot::default();
    root.keep(directory);
    assert!(root.is_closed());
    assert!(!root.is_deleted());
}

/// Whoever closes it may not know that the directory was deleted.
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
