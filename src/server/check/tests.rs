use std::{fs, time::SystemTime};

use super::*;
use crate::{
    server::apply::tests::{
        Place,
        Wanted::{self, Directory, File},
        path,
    },
    test_moments,
};

const FILES: &[(&str, Wanted<'_>)] = &[
    ("a", Directory),
    ("a/b", File("content")),
    ("c", File("content")),
];

/// Runs [`check`], persists the confirmed and disproved records it learned, and returns the drifted paths.
fn drifted(place: &Place, reads_all: bool) -> Vec<String> {
    let mut drifted = Vec::new();
    let mut learned = Learned::default();

    let index = &place.sync.index;
    let digest = check(&place.directory(), index, reads_all, &mut learned, |part| {
        let (Reply::Drifted(paths) | Reply::OtherModes(paths)) = part else {
            panic!("{part:?}");
        };
        drifted.extend(paths);
        true
    })
    .unwrap();

    assert_eq!(digest, index.digest().unwrap());
    index.set_all(&learned.confirmed).unwrap();
    index.set_all(&learned.disproved).unwrap();

    drifted
        .iter()
        .map(|path| path.as_str().to_owned())
        .collect()
}

fn set_time(place: &Place, name: &str, time: SystemTime) {
    let file = fs::File::options()
        .write(true)
        .open(place.path(name))
        .unwrap();
    file.set_modified(time).unwrap();
}

fn has_been_seen(place: &Place, name: &str) -> bool {
    let record = place.sync.index.get(&path(name)).unwrap().unwrap();
    record.seen.is_some()
}

mod drift {
    use super::*;

    #[test]
    fn is_not_found_in_what_yonder_wrote() {
        let place = Place::with(FILES);
        assert_eq!(drifted(&place, false), [""; 0]);
        assert_eq!(drifted(&place, true), [""; 0]);
    }

    #[test]
    fn is_not_found_in_files_of_someone_else() {
        let place = Place::with(FILES);
        place.write("a/other", "someone's");
        assert_eq!(drifted(&place, false), [""; 0]);
    }

    #[test]
    fn is_found_when_a_file_has_other_content() {
        let place = Place::with(FILES);
        place.write("a/b", "CONTENT");
        assert_eq!(drifted(&place, false), ["a/b"]);

        // The file continues to report as drifted until the client updates it.
        assert_eq!(drifted(&place, false), ["a/b"]);
    }

    #[test]
    fn is_found_when_a_file_is_missing() {
        let place = Place::with(FILES);
        fs::remove_file(place.path("c")).unwrap();
        assert_eq!(drifted(&place, false), ["c"]);
    }

    #[test]
    fn is_found_for_everything_in_a_missing_directory() {
        let place = Place::with(FILES);
        fs::remove_dir_all(place.path("a")).unwrap();
        assert_eq!(drifted(&place, false), ["a", "a/b"]);
    }

    #[test]
    fn is_found_when_a_file_and_a_directory_have_changed_places() {
        let place = Place::with(FILES);
        fs::remove_dir_all(place.path("a")).unwrap();
        fs::remove_file(place.path("c")).unwrap();
        place.write("a", "content");
        fs::create_dir(place.path("c")).unwrap();

        assert_eq!(drifted(&place, false), ["a", "a/b", "c"]);
    }

    /// The index has so many entries that several threads check them at the same time.
    #[test]
    fn is_found_in_the_order_of_the_paths() {
        let place = Place::with(FILES);
        let missing: Vec<_> = (0..5_000).map(|number| format!("b/{number:04}")).collect();
        let records: Vec<_> = missing
            .iter()
            .map(|name| (path(name), Some(Record::unread(Entry::Directory))))
            .collect();
        place.sync.index.set_all(&records).unwrap();
        place.write("a/b", "CONTENT");
        place.write("c", "CONTENT");

        let drifted = drifted(&place, false);
        let missing = missing.iter().map(String::as_str);
        let expected = ["a/b"].into_iter().chain(missing).chain(["c"]);
        assert!(drifted.iter().map(String::as_str).eq(expected));
    }

    #[test]
    fn cannot_be_ruled_out_when_looking_fails() {
        const FILE: &str = "on-a-broken-disk";
        const ON_SERVER: &str = "server:on-a-broken-disk";

        let place = Place::with(&[(FILE, File("content"))]);
        let disk_error = io::Error::from_raw_os_error(5);
        test_moments::fail_access(ON_SERVER, disk_error.raw_os_error());
        let mut learned = Learned::default();
        let directory = place.directory();
        let checked = check(&directory, &place.sync.index, false, &mut learned, |_| true);
        test_moments::fail_access(ON_SERVER, None);

        let expected = format!("could not check `{FILE}`: {disk_error}");
        assert_eq!(checked.unwrap_err().to_string(), expected);
    }

    #[test]
    fn stops_when_the_client_has_gone() {
        let place = Place::new();
        let long = "directory/".repeat(99);
        let records: Vec<_> = (0..600)
            .map(|number| {
                let path = path(&format!("{long}{number:010}"));
                (path, Some(Record::unread(Entry::Directory)))
            })
            .collect();
        place.sync.index.set_all(&records).unwrap();

        let mut count = 0;
        let mut learned = Learned::default();
        let directory = place.directory();
        check(&directory, &place.sync.index, false, &mut learned, |part| {
            assert!(matches!(part, Reply::Drifted(paths) if paths.len() < 600));
            count += 1;
            false
        })
        .unwrap();

        assert_eq!(count, 1);
    }

    #[cfg(has_server)]
    #[test]
    fn is_found_when_a_link_leads_elsewhere() {
        use std::os::unix::fs::symlink;

        let place = Place::with(&[("link", Wanted::Link("old"))]);
        assert_eq!(drifted(&place, false), [""; 0]);

        fs::remove_file(place.path("link")).unwrap();
        symlink("new", place.path("link")).unwrap();
        assert_eq!(drifted(&place, false), ["link"]);
    }
}

mod reading {
    use super::*;

    #[test]
    fn is_repeated_while_a_file_is_so_new_that_a_change_may_not_show() {
        let place = Place::with(FILES);
        let time = fs::metadata(place.path("c")).unwrap().modified().unwrap();
        assert_eq!(drifted(&place, false), [""; 0]);
        assert!(!has_been_seen(&place, "c"));

        place.write("c", "CONTENT");
        set_time(&place, "c", time);
        assert_eq!(drifted(&place, false), ["c"]);
    }

    #[test]
    fn is_skipped_for_a_file_that_looks_as_before_unless_the_client_wants_it() {
        let place = Place::with(FILES);
        set_time(&place, "c", SystemTime::UNIX_EPOCH + Duration::from_secs(1));
        assert_eq!(drifted(&place, false), [""; 0]);
        assert!(has_been_seen(&place, "c"));

        place.write("c", "CONTENT");
        set_time(&place, "c", SystemTime::UNIX_EPOCH + Duration::from_secs(1));
        assert_eq!(drifted(&place, false), [""; 0]);
        assert_eq!(drifted(&place, true), ["c"]);
        // Having disproved the file once, subsequent checks no longer trust its unchanged size and mtime.
        assert_eq!(drifted(&place, false), ["c"]);
    }

    #[test]
    fn accepts_a_file_that_has_only_a_new_time() {
        let place = Place::with(FILES);
        for seconds in [1, 2] {
            let time = SystemTime::UNIX_EPOCH + Duration::from_secs(seconds);
            set_time(&place, "c", time);
            assert_eq!(drifted(&place, false), [""; 0]);
            assert!(has_been_seen(&place, "c"));
        }
    }
}
