use std::fs;

use super::*;
use crate::{
    server::apply::tests::{Place, path},
    sync::blocks::tests::noise,
    threads::start_threads,
};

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

mod hash {
    use super::*;

    /// Returns the hash of a file with `content` and the number of steps when several threads read the file.
    /// Another program replaces the content with `later` while they do.
    fn hash(content: &[u8], later: &[u8]) -> (ContentId, u64) {
        let place = Place::new();
        let file = place.path("file");
        fs::write(&file, content).unwrap();
        let steps = Steps::default();
        let counted = Counted {
            file: File::open(&file).unwrap(),
            steps: &steps,
        };

        let later = later.to_owned();
        DURING_READ.set(Some(Box::new(move || fs::write(file, later).unwrap())));
        let pool = start_threads().unwrap();
        (counted.hash_with(Some(&pool)).unwrap(), steps.count())
    }

    /// The client gives up a request that reports no progress.
    #[test]
    fn of_a_large_file_counts_as_progress() {
        let content = noise(1, 1_000_000);
        let (id, step_count) = hash(&content, &content);
        assert_eq!(id, ContentId::of(&content));
        assert!(step_count > 0);
    }

    #[test]
    fn covers_the_file_to_the_end_that_it_has_now() {
        let long = noise(1, 1_000_000);
        let short = &long[..500_000];
        assert_eq!(hash(&long, short).0, ContentId::of(short));
        assert_eq!(hash(short, &long).0, ContentId::of(&long));
    }
}
