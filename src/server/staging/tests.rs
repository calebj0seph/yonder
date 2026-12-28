use cap_std::ambient_authority;

use super::*;
use crate::test_directory::TestDirectory;

const CONTENT: &[u8] = b"content of a large file";

fn entry() -> Entry {
    Entry::file(ContentId::of(CONTENT))
}

fn private() -> (Dir, TestDirectory) {
    let directory = TestDirectory::new();
    let handle = Dir::open_ambient_dir(directory.path(), ambient_authority()).unwrap();
    (handle, directory)
}

fn count(staging: &Staging) -> usize {
    staging.directory.entries().unwrap().count()
}

#[test]
fn nothing_is_left_of_an_earlier_connection() {
    let (private, _directory) = private();
    let id = Id::random();
    let mut staging = Staging::open(&private, &id).unwrap();
    staging.add(&entry(), CONTENT).unwrap();
    drop(staging);
    remove_all(&private).unwrap();
    assert_eq!(count(&Staging::open(&private, &id).unwrap()), 0);
}

mod incoming {
    use super::*;

    /// Receives these parts of a file, and returns the result of the check.
    fn receive(size: usize, parts: &[&[u8]]) -> Result<(), &'static str> {
        let (private, _directory) = private();
        let mut staging = Staging::open(&private, &Id::random()).unwrap();
        let path = "file".to_owned().try_into().unwrap();
        let mut incoming = staging.receive(path, size as u64).unwrap();
        for part in parts {
            incoming.add(part, &staging).unwrap();
        }
        incoming.check(&entry())
    }

    #[test]
    fn is_accepted_when_it_is_complete() {
        let (first, rest) = CONTENT.split_at(5);
        assert_eq!(receive(CONTENT.len(), &[first, rest]), Ok(()));
    }

    #[test]
    fn is_refused_when_a_part_is_missing() {
        assert!(receive(CONTENT.len() + 1, &[CONTENT]).is_err());
    }

    #[test]
    fn is_refused_when_the_content_differs() {
        let content = CONTENT.to_ascii_uppercase();
        assert_eq!(receive(CONTENT.len(), &[&content]), Err(OTHER_CONTENT));
    }

    #[test]
    fn cannot_grow_beyond_its_announced_size() {
        let (private, _directory) = private();
        let mut staging = Staging::open(&private, &Id::random()).unwrap();
        let path = "file".to_owned().try_into().unwrap();
        let mut incoming = staging.receive(path, 1).unwrap();
        incoming.add(CONTENT, &staging).unwrap_err();
    }

    /// The space was there when the file started.
    #[test]
    fn stops_when_another_upload_has_taken_the_space() {
        let (private, _directory) = private();
        let mut staging = Staging::open(&private, &Id::random()).unwrap();
        let path = "file".to_owned().try_into().unwrap();
        let mut incoming = staging.receive(path, CONTENT.len() as u64).unwrap();
        let (first, rest) = CONTENT.split_at(5);
        incoming.add(first, &staging).unwrap();
        private.write(ROOM, "0").unwrap();
        let error = incoming.add(rest, &staging).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
    }
}
