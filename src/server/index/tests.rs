use std::fs;

use cap_std::ambient_authority;
use redb::Database;
use tempfile::TempDir;

use super::*;
use crate::sync::{
    index::{ContentId, Index},
    scan::Scan,
};

/// Adds files to the index of a sync, as a transfer will do. `private` is the path of `.yonder`.
pub fn write(private: &std::path::Path, id: &Id, files: &Index) {
    let database = Database::open(private.join(path(id))).unwrap();
    let transaction = database.begin_write().unwrap();
    {
        let mut table = transaction.open_table(ENTRIES).unwrap();
        for (path, entry) in files {
            let entry = postcard::to_stdvec(entry).unwrap();
            table.insert(path.as_str(), entry.as_slice()).unwrap();
        }
    }
    transaction.commit().unwrap();
}

/// Returns an index with this number of files, whose paths are 1,000 bytes long.
pub fn many_files(count: usize) -> Index {
    let long = "directory/".repeat(99);
    let files = (0..count).map(|number| {
        let path = format!("{long}{number:010}").try_into().unwrap();
        (path, Entry::File(ContentId([7; 32])))
    });
    files.collect()
}

/// A `.yonder` with the empty index of one sync.
struct Private {
    /// Windows deletes the directory only after this handle is closed, so it comes first.
    handle: Dir,
    directory: TempDir,
    id: Id,
}

impl Private {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let handle = Dir::open_ambient_dir(directory.path(), ambient_authority()).unwrap();
        let id = Id::random();
        create(&handle, &id).unwrap();
        Self {
            handle,
            directory,
            id,
        }
    }

    fn with(files: &Index) -> Self {
        let private = Self::new();
        write(private.directory.path(), &private.id, files);
        private
    }

    fn file(&self) -> std::path::PathBuf {
        self.directory.path().join(path(&self.id))
    }

    fn open(&self) -> Result<ServerIndex, IndexError> {
        ServerIndex::open(&self.handle, &self.id)
    }

    /// Checks that the index is lost, and returns the reason.
    #[track_caller]
    fn expect_lost(&self) -> String {
        match self.open() {
            Err(IndexError::Lost(reason)) => reason,
            Err(error) => panic!("{error:?}"),
            Ok(_) => panic!("the index was opened"),
        }
    }
}

mod content {
    use super::*;

    #[test]
    fn has_the_digest_of_the_client() {
        for files in [Index::new(), many_files(3)] {
            let index = Private::with(&files).open().unwrap();
            assert_eq!(index.digest().unwrap(), Digest::of(&files));
        }
    }

    #[test]
    fn is_sent_in_parts_that_fit_into_frames() {
        let files = many_files(1_000);
        let mut parts = Vec::new();
        let index = Private::with(&files).open().unwrap();
        index
            .send_parts(|part| {
                parts.push(part);
                true
            })
            .unwrap();
        for part in &parts {
            let size = postcard::to_stdvec(part).unwrap().len();
            assert!(size <= PART_SIZE + 4096, "{size}");
        }
        assert_eq!(parts.len(), 4);
        assert_eq!(parts.into_iter().flatten().collect::<Index>(), files);
    }

    #[test]
    fn is_not_sent_to_a_client_that_has_gone() {
        let index = Private::with(&many_files(1_000)).open().unwrap();
        let mut count = 0;
        index
            .send_parts(|_| {
                count += 1;
                false
            })
            .unwrap();
        assert_eq!(count, 1);
    }
}

mod loss {
    use super::*;

    #[test]
    fn is_noticed_when_the_file_is_missing() {
        let private = Private::new();
        fs::remove_file(private.file()).unwrap();
        let reason = private.expect_lost();
        let file = format!("`.yonder/indexes/{}.redb`", private.id.as_str());
        assert!(reason.contains(&file), "{reason}");
        assert!(reason.contains("missing"), "{reason}");
    }

    /// The two files have the same extension, and a user could mix them up.
    #[test]
    fn is_noticed_when_the_file_is_the_cache_of_a_client() {
        let private = Private::new();
        let directory = tempfile::tempdir().unwrap();
        let file = fs::File::create(directory.path().join("file")).unwrap();
        // A client keeps nothing about a file that is new.
        file.set_modified(std::time::UNIX_EPOCH).unwrap();
        fs::remove_file(private.file()).unwrap();
        Scan::run(directory.path(), &private.file()).unwrap();
        private.expect_lost();
    }

    #[test]
    fn is_noticed_when_the_file_is_empty() {
        let private = Private::new();
        fs::write(private.file(), "").unwrap();
        assert!(private.expect_lost().contains("damaged"));
    }

    /// `redb` keeps an older state, to which it can go back. That state has fewer files.
    #[test]
    fn is_noticed_when_any_part_of_the_file_is_damaged() {
        let files = many_files(20);
        let private = Private::with(&files);
        let content = fs::read(private.file()).unwrap();
        let mut lost_count = 0;
        for start in (0..content.len()).step_by(512) {
            let mut damaged = content.clone();
            for byte in &mut damaged[start..start + 512] {
                *byte = !*byte;
            }
            fs::write(private.file(), damaged).unwrap();
            match private.open().and_then(|index| index.digest()) {
                // The part was not in use.
                Ok(digest) => assert_eq!(digest, Digest::of(&files), "{start}"),
                Err(IndexError::Lost(_)) => lost_count += 1,
                Err(error) => panic!("{start}: {error:?}"),
            }
        }
        assert!(lost_count > 0);
    }

    #[test]
    fn is_noticed_when_the_file_was_cut_off() {
        let private = Private::with(&many_files(20));
        let content = fs::read(private.file()).unwrap();
        for length in (0..content.len()).step_by(4096) {
            fs::write(private.file(), &content[..length]).unwrap();
            private.expect_lost();
        }
    }
}

#[test]
fn creation_replaces_what_an_interrupted_one_left() {
    let private = Private::new();
    fs::write(private.file(), "text").unwrap();
    create(&private.handle, &private.id).unwrap();
    let digest = private.open().unwrap().digest().unwrap();
    assert_eq!(digest, Digest::of(&Index::new()));
}
