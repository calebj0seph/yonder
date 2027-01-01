use std::fs;

use cap_std::ambient_authority;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::sync::scan::tests::scan_directory;
use crate::sync::{
    index::{ContentId, Executable, Index},
    scan::{Reads, Threads},
};
use crate::test_directory::TestDirectory;

/// Writes `files` into the sync's index in `.yonder` (`private`) without creating the files on disk.
pub fn write(private: &std::path::Path, id: &Id, files: &Index) {
    let private = Dir::open_ambient_dir(private, ambient_authority()).unwrap();
    let index = ServerIndex::open(&private, id).unwrap();
    index.set_all(&records(files)).unwrap();
}

fn records(files: &Index) -> Vec<(WirePath, Option<Record>)> {
    files
        .iter()
        .map(|(path, entry)| (path.clone(), Some(Record::unread(*entry))))
        .collect()
}

/// Returns an [`Index`] with `count` entries, each having a 1,000-byte path.
pub fn many_files(count: usize) -> Index {
    let long = "directory/".repeat(99);
    (0..count)
        .map(|number| {
            let path = format!("{long}{number:010}").try_into().unwrap();
            (path, Entry::file(ContentId([7; 32])))
        })
        .collect()
}

/// A `.yonder` with the empty index of one sync.
struct Private {
    /// Windows deletes the directory only after this handle is closed, so it comes first.
    handle: Dir,
    directory: TestDirectory,
    id: Id,
}

impl Private {
    fn new() -> Self {
        let directory = TestDirectory::new();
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

    /// Asserts that opening the index fails with [`IndexError::Lost`] and returns the reason.
    #[track_caller]
    fn expect_lost(&self) -> String {
        match self.open() {
            Err(IndexError::Lost(reason)) => reason,
            Err(error) => panic!("{error:?}"),
            Ok(_) => panic!("the index was opened"),
        }
    }
}

/// Another version of Yonder can have written the index.
#[test]
fn has_a_fixed_encoding() {
    const ADVICE: &str = "the encoding has changed, so raise `FORMAT` in `src/server/records.rs`, make sure that \
                          data roots with the old format still work, and then adapt this test";

    let content = ContentId([7; 32]);
    let seen = Seen {
        size: 300,
        modified: -1,
        inode: 5,
    };
    let file = |executable| Entry::File {
        content,
        executable,
    };

    // Kind, length of the hash, hash and executable bit, then whether there is metadata, with its size, time
    // and inode.
    for (entry, seen, expected) in [
        (
            file(Executable::Yes),
            Some(seen),
            [&[0, 32][..], &[7; 32], &[0, 1, 172, 2, 1, 5]].concat(),
        ),
        (
            file(Executable::No),
            None,
            [&[0, 32][..], &[7; 32], &[1, 0]].concat(),
        ),
        (
            file(Executable::NotSpecified),
            None,
            [&[0, 32][..], &[7; 32], &[2, 0]].concat(),
        ),
        (
            Entry::Symlink(content),
            None,
            [&[1, 32][..], &[7; 32], &[0]].concat(),
        ),
        (Entry::Directory, None, vec![2, 0]),
    ] {
        let record = Record { entry, seen };
        assert_eq!(postcard::to_stdvec(&record).unwrap(), expected, "{ADVICE}");
    }

    let unplaced = [Some(Record::unread(Entry::Directory)), None].map(|previous| Unplaced {
        staged: "new".to_owned(),
        path: "a/b".to_owned().try_into().unwrap(),
        previous,
    });
    assert_eq!(
        postcard::to_stdvec(&unplaced[..]).unwrap(),
        b"\x02\x03new\x03a/b\x01\x02\x00\x03new\x03a/b\x00",
        "{ADVICE}"
    );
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

        let directory = TestDirectory::new();
        let file = fs::File::create(directory.path().join("file")).unwrap();
        // Backdate mtime so the client scan writes the file into its cache.
        file.set_modified(std::time::UNIX_EPOCH).unwrap();

        fs::remove_file(private.file()).unwrap();
        scan_directory(
            directory.path(),
            &private.file(),
            Reads::Changed,
            Threads::Many,
            &CancellationToken::new(),
        )
        .unwrap();

        private.expect_lost();
    }

    #[test]
    fn is_noticed_when_the_file_is_empty() {
        let private = Private::new();
        fs::write(private.file(), "").unwrap();
        assert!(private.expect_lost().contains("damaged"));
    }

    /// `redb` retains an older commit slot it could otherwise roll back to, which would silently drop newer
    /// files.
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
                // Unused pages in the database file do not affect reading the index.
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

/// Windows does not let us copy the file while it is open.
#[cfg(unix)]
mod after_a_crash {
    use super::*;

    /// Applies `changes` sequentially, then snapshots the open database file to simulate what a crash leaves
    /// on disk.
    fn crash_after(changes: &[Index]) -> Private {
        let private = Private::new();
        let index = private.open().unwrap();

        for files in changes {
            index.set_all(&records(files)).unwrap();
        }

        let left = fs::read(private.file()).unwrap();
        drop(index);
        fs::write(private.file(), left).unwrap();

        private
    }

    #[test]
    fn the_index_has_every_change_that_was_made() {
        let files = many_files(40);
        let changes: Vec<_> = files
            .clone()
            .into_iter()
            .map(|file| Index::from([file]))
            .collect();

        let private = crash_after(&changes);
        let digest = private.open().unwrap().digest().unwrap();
        assert_eq!(digest, Digest::of(&files));
    }

    /// `redb` could mistake corruption for an interrupted commit and roll back to an older state.
    #[test]
    fn a_damaged_index_does_not_go_back_to_an_older_state() {
        let files = many_files(40);
        let changes: Vec<_> = files
            .clone()
            .into_iter()
            .map(|file| Index::from([file]))
            .collect();

        let private = crash_after(&changes);
        let left = fs::read(private.file()).unwrap();

        let mut lost_count = 0;
        // The first page has the magic number, so damage there is always noticed.
        for start in (4096..left.len()).step_by(4096) {
            let mut damaged = left.clone();
            for byte in &mut damaged[start..start + 4096] {
                *byte = !*byte;
            }

            fs::write(private.file(), damaged).unwrap();
            match private.open().and_then(|index| index.digest()) {
                // Unused pages in the database file do not affect reading the index.
                Ok(digest) => assert_eq!(digest, Digest::of(&files), "{start}"),
                Err(IndexError::Lost(_)) => lost_count += 1,
                Err(error) => panic!("{start}: {error:?}"),
            }
        }

        assert!(lost_count > 0);
    }
}

mod change {
    use super::*;

    fn path(path: &str) -> WirePath {
        path.to_owned().try_into().unwrap()
    }

    #[test]
    fn that_fails_leaves_the_index_as_it_was() {
        let files = many_files(3);
        let private = Private::with(&files);
        let index = private.open().unwrap();

        let failed = index.change(|entries| {
            for path in files.keys() {
                entries.set(path, None)?;
            }
            Err::<(), _>(io::Error::other("failed").into())
        });

        assert!(failed.is_err());
        assert_eq!(index.digest().unwrap(), Digest::of(&files));
    }

    /// Files without their directory would otherwise stay in the index.
    #[test]
    fn that_takes_back_a_directory_also_takes_back_what_is_in_it() {
        let private = Private::new();
        let index = private.open().unwrap();

        let record = Some(Record::unread(Entry::Directory));
        let paths = ["a", "a-b", "a/b", "a/c"].map(path);
        let records = paths.clone().map(|path| (path, record));
        index.set_all(&records).unwrap();

        let [a, _, _, c] = paths;
        index.set_all(&[(a, None), (c, record)]).unwrap();

        let mut left = Vec::new();
        index
            .for_each(|path, _| {
                left.push(path.clone());
                Ok(true)
            })
            .unwrap();

        assert_eq!(left, [path("a-b")]);
    }

    #[test]
    fn finds_what_is_in_a_directory() {
        let private = Private::new();
        let index = private.open().unwrap();
        let record = Record::unread(Entry::Directory);

        index
            .change(|entries| {
                for other in ["a", "a-b", "a0", "b/c"] {
                    entries.set(&path(other), Some(&record))?;
                }
                assert!(!entries.has_any_in(&path("a"))?);

                entries.set(&path("a/b/c"), Some(&record))?;
                assert!(entries.has_any_in(&path("a"))?);

                entries.set(&path("a/b/c"), None)?;
                assert!(!entries.has_any_in(&path("a"))?);

                Ok(())
            })
            .unwrap();
    }
}
