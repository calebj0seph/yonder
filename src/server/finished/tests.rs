use std::fs;

use super::*;
use crate::{
    protocol::{change::FailureReason, content::Compressed},
    server::apply::tests::{Place, Wanted, path, whole},
    sync::{
        blocks::{MIN_COMPARED, tests::noise},
        index::ContentId,
    },
    test_moments,
};

/// Sends the large file `name` with the number `number` up to its end.
fn finish(place: &mut Place, number: u64, name: &str, content: &[u8]) {
    let directory = place.directory();
    place.sync.file_number = number;
    let announced = whole(path(name), content.len() as u64);
    let started = place.sync.start_file(&directory, announced).unwrap();
    assert_eq!(started.failed, []);

    let content_id = ContentId::of(content);
    let content = Compressed::new(content);
    place.sync.add_to_file(&directory, &content).unwrap();
    let ended = place.sync.end_file(Entry::file(content_id)).unwrap();
    assert_eq!(ended.failed, []);
}

fn put_in_place(place: &mut Place, first: u64) -> Result<Applied, IndexError> {
    let directory = place.directory();
    place.sync.place_files(&directory, first)
}

fn staged_count(place: &Place) -> usize {
    place.sync.staging.directory.entries().unwrap().count()
}

/// Returns a new version of a file that the server has to flush to disk.
fn new_content(seed: u64) -> Vec<u8> {
    noise(seed, MIN_COMPARED as usize)
}

fn read(place: &Place, name: &str) -> Vec<u8> {
    fs::read(place.path(name)).unwrap()
}

const NAMES: [&str; 3] = ["directory/b", "directory/z", "file"];

/// Creates a place with the old versions of [`NAMES`], and finishes a new version of each, in another order.
fn with_finished() -> Place {
    let mut place = Place::with(&[
        ("directory", Wanted::Directory),
        (NAMES[0], Wanted::File("old")),
        (NAMES[1], Wanted::File("old")),
        (NAMES[2], Wanted::File("old")),
    ]);
    for number in [2, 0, 1] {
        let name = NAMES[number as usize];
        finish(&mut place, 10 + number, name, &new_content(number));
    }
    place
}

#[test]
fn files_wait_until_they_get_into_place_together() {
    let mut place = with_finished();
    for name in NAMES {
        assert_eq!(place.read(name), "old");
    }
    assert_eq!(staged_count(&place), 3);
    assert!(place.sync.is_receiving());

    let applied = put_in_place(&mut place, 10).unwrap();
    assert_eq!(applied.failed, []);
    for (name, seed) in NAMES.into_iter().zip(0..) {
        assert!(read(&place, name) == new_content(seed));
        let record = place.sync.index.get(&path(name)).unwrap().unwrap();
        assert_eq!(record.entry, Entry::file(ContentId::of(&new_content(seed))));
    }
    assert_eq!(staged_count(&place), 0);
    assert!(!place.sync.is_receiving());
}

/// The user's umask can withhold the permission to write even from the owner.
#[cfg(unix)]
#[test]
fn files_get_into_place_although_nobody_may_write_to_them() {
    use std::os::unix::fs::PermissionsExt;

    let mut place = with_finished();
    let id = place.sync.key.id.as_str();
    let staged = place.path("../.yonder/staging").join(id);
    for file in fs::read_dir(staged).unwrap() {
        fs::set_permissions(file.unwrap().path(), fs::Permissions::from_mode(0o444)).unwrap();
    }

    let applied = put_in_place(&mut place, 10).unwrap();
    assert_eq!(applied.failed, []);
    assert!(read(&place, NAMES[0]) == new_content(0));
}

/// Something can get in the way after the file has started.
#[test]
fn a_file_that_cannot_be_placed_does_not_hold_up_the_others() {
    let mut place = with_finished();
    fs::remove_file(place.path(NAMES[1])).unwrap();
    fs::create_dir(place.path(NAMES[1])).unwrap();
    place.write("directory/z/file", "someone's");

    let applied = put_in_place(&mut place, 10).unwrap();
    let [failure] = &*applied.failed else {
        panic!("{:?}", applied.failed);
    };
    assert_eq!(failure.path, path(NAMES[1]));
    assert!(matches!(failure.reason, FailureReason::Blocked(_)));
    assert!(read(&place, NAMES[0]) == new_content(0));
    assert!(read(&place, NAMES[2]) == new_content(2));
}

/// Some file systems look for room only when we flush the file.
#[test]
fn a_file_without_room_does_not_hold_up_the_others() {
    // Other tests share the hook, so the path belongs to this one.
    const FULL: &str = "a-file-without-room";

    let mut place = with_finished();
    place.put(&[(FULL, Wanted::File("old"))]);
    finish(&mut place, 20, FULL, &new_content(3));

    let disk_full = if cfg!(windows) { 112 } else { 28 };
    test_moments::fail_access(FULL, Some(disk_full));
    let applied = put_in_place(&mut place, 10).unwrap();
    test_moments::fail_access(FULL, None);

    let [failure] = &*applied.failed else {
        panic!("{:?}", applied.failed);
    };
    assert_eq!(failure.path, path(FULL));
    assert!(matches!(failure.reason, FailureReason::DiskFull(_)));
    assert_eq!(place.read(FULL), "old");
    for (name, seed) in NAMES.into_iter().zip(0..) {
        assert!(read(&place, name) == new_content(seed));
    }
    assert_eq!(staged_count(&place), 0);
}

/// A disk that cannot flush one file can lose others as well.
#[test]
fn a_broken_disk_leaves_all_old_files() {
    let mut place = with_finished();
    let staging = &place.sync.staging;
    let staged = staging.names().unwrap().into_iter().next().unwrap();
    staging.directory.remove_file(staged).unwrap();

    assert!(put_in_place(&mut place, 10).is_err());
    for name in NAMES {
        assert_eq!(place.read(name), "old");
    }
}

/// A flush can end early, and its last request can arrive after the next flush has started.
#[test]
fn files_from_an_earlier_flush_never_get_into_place() {
    let mut place = with_finished();
    finish(&mut place, 20, "new", b"new");

    put_in_place(&mut place, 20).unwrap();
    assert_eq!(place.read("new"), "new");
    for name in NAMES {
        assert_eq!(place.read(name), "old");
    }
    assert_eq!(staged_count(&place), 0);
}

#[test]
fn only_the_files_that_the_client_gives_up_are_discarded() {
    let mut place = with_finished();
    place.sync.give_up_files(11);
    assert_eq!(staged_count(&place), 1);

    put_in_place(&mut place, 0).unwrap();
    assert_eq!(place.read(NAMES[0]), "old");
    assert_eq!(place.read(NAMES[1]), "old");
    assert!(read(&place, NAMES[2]) == new_content(2));
}

mod a_client_that_breaks_the_rules {
    use super::*;

    /// The index could not tell which of the two is in place after an interruption.
    #[test]
    fn cannot_place_two_files_at_one_path() {
        let mut place = Place::with(&[("file", Wanted::File("old"))]);
        finish(&mut place, 1, "file", b"first");
        finish(&mut place, 2, "file", b"second");
        assert!(put_in_place(&mut place, 1).is_err());
        assert_eq!(place.read("file"), "old");
    }

    /// The server remembers each file until it gets into place.
    #[test]
    fn cannot_finish_files_without_end() {
        let mut place = Place::new();
        for number in 0..MAX_FINISHED_FILES as u64 {
            finish(&mut place, number, &format!("file-{number}"), b"new");
        }

        let directory = place.directory();
        let announced = whole(path("last"), 3);
        place.sync.start_file(&directory, announced).unwrap();
        let content = Compressed::new(b"new");
        place.sync.add_to_file(&directory, &content).unwrap();
        let ended = place.sync.end_file(Entry::file(ContentId::of(b"new")));
        assert!(ended.is_err());
    }
}
