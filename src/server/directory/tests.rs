use std::fs;

use super::*;
use crate::server::apply::tests::{Place, path};

/// A process may have only 1,024 open files on many systems, and several threads check the files.
#[test]
fn keeps_few_directories_open_in_a_deep_tree() {
    let place = Place::new();
    let deep = ["d"; 50].join("/");
    fs::create_dir_all(place.path(&deep)).unwrap();
    let files = [
        format!("{deep}/file"),
        "d/d/file".to_owned(),
        "file".to_owned(),
    ];
    for file in &files {
        place.write(file, file);
    }

    let directory = place.directory();
    let mut position = directory.position();
    for file in files.iter().chain(&files) {
        let found = position
            .find(&path(file))
            .ok()
            .and_then(|place| place.found);
        assert_eq!(found.unwrap().size, file.len() as u64);
        assert!(position.open.len() <= MAX_OPEN, "{}", position.open.len());
    }
}
