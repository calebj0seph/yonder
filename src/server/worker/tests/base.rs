//! Tests of copying synced files from a base sync on the server.

use std::{fs, path::PathBuf, time::SystemTime};

use super::*;
use crate::{
    protocol::change::{ContentSource, Put},
    server::{directory::DURING_READ, staging::ROOM},
    sync::index::Executable,
};

/// The syncs `base` and `new` on one server, and the worker of the new one.
struct Place {
    worker: Worker,
    base: SyncKey,
    new: SyncKey,
    directory: TestDirectory,
}

impl Place {
    async fn new() -> Self {
        let (root, directory) = root().await;
        let (base, new) = (named("base"), named("new"));
        for key in [&base, &new] {
            root.records
                .create(&root.client, key, None)
                .unwrap()
                .unwrap();
        }

        Self {
            worker: Worker::new(root),
            base,
            new,
            directory,
        }
    }

    /// Creates a `Place` with `base/file` containing `content`.
    async fn with_file(content: &str) -> Self {
        let place = Self::new().await;
        fs::write(place.path("base/file"), content).unwrap();
        place
    }

    fn path(&self, path: &str) -> PathBuf {
        self.directory.path().join(path)
    }

    /// Requests `files` from `base` using [`ContentSource::Base`] and returns the worker's reply.
    fn take(&mut self, files: &[(&str, &str)], executable: Executable) -> Reply {
        let puts: Vec<_> = files
            .iter()
            .map(|(path, content)| Put {
                path: (*path).to_owned().try_into().unwrap(),
                entry: Entry::File {
                    content: ContentId::of(content.as_bytes()),
                    executable,
                },
                source: ContentSource::Base(content.len() as u64),
            })
            .collect();

        let apply = Request::Apply {
            key: self.new.clone(),
            base: Some(self.base.clone()),
            changes: Changes {
                removals: Vec::new(),
                puts,
                contents: Compressed::new(b""),
            },
        };

        self.worker.answer(apply, &|_| true)
    }

    /// Requests `file` from `base` and asserts no error, checking that `new/file` and its index entry exist
    /// only when `is_taken` is true.
    #[track_caller]
    fn expect(&mut self, content: &str, is_taken: bool) {
        let answer = self.take(&[("file", content)], Executable::No);
        assert_eq!(answer, nothing_failed());

        let taken = fs::read_to_string(self.path("new/file")).ok();
        assert_eq!(taken.as_deref(), is_taken.then_some(content));

        let open = self.worker.open.as_ref().unwrap();
        let path = "file".to_owned().try_into().unwrap();
        assert_eq!(open.index.get(&path).unwrap().is_some(), is_taken);
        assert_eq!(open.staging.directory.entries().unwrap().count(), 0);
    }
}

fn nothing_failed() -> Reply {
    Reply::Changed {
        failed: Vec::new(),
        overwritten: Vec::new(),
    }
}

/// Otherwise a build system would treat every copied file as newly modified.
#[tokio::test]
async fn a_file_is_copied_with_its_time() {
    let mut place = Place::with_file("content").await;

    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1);
    fs::File::options()
        .write(true)
        .open(place.path("base/file"))
        .unwrap()
        .set_modified(old)
        .unwrap();

    place.expect("content", true);

    let modified = |path| fs::metadata(place.path(path)).unwrap().modified().unwrap();
    assert_eq!(modified("new/file"), old);
    assert_eq!(modified("base/file"), old);
    let base_content = fs::read_to_string(place.path("base/file")).unwrap();
    assert_eq!(base_content, "content");
}

/// A build system must see a newer mtime when the file's content actually changed.
#[tokio::test]
async fn a_file_that_replaces_another_one_is_new() {
    let mut place = Place::with_file("before").await;
    place.expect("before", true);

    let base = place.path("base/file");
    fs::write(&base, "content").unwrap();
    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1);
    let file = fs::File::options().write(true).open(base).unwrap();
    file.set_modified(old).unwrap();

    place.expect("content", true);
    let new = fs::metadata(place.path("new/file")).unwrap();
    assert!(new.modified().unwrap() > old);
}

#[tokio::test]
async fn a_file_without_the_right_content_is_not_there_afterwards() {
    // Same size as expected, so only hashing detects the mismatch.
    let mut place = Place::with_file("CONTENT").await;
    place.expect("content", false);

    fs::remove_file(place.path("base/file")).unwrap();
    place.expect("content", false);
}

#[tokio::test]
async fn a_base_that_is_gone_has_no_files() {
    let mut place = Place::with_file("content").await;

    let base = place.base.clone();
    place.base.id = Id::random();
    place.expect("content", false);

    place.base = base.clone();
    let deletion = place.worker.root.records.delete(&base).unwrap();
    let had_directory = true;
    assert_eq!(deletion, Deletion::Done { had_directory });
    place.expect("content", false);
}

/// The file keeps its size while its tail changes mid-copy after the start has already been read.
#[tokio::test]
async fn a_large_file_that_changes_during_the_copy_is_not_there_afterwards() {
    let content = "a".repeat(600_000);
    let mut place = Place::with_file(&content).await;

    let path = place.path("base/file");
    let changed = content[..599_999].to_owned() + "b";
    DURING_READ.set(Some(Box::new(move || fs::write(path, changed).unwrap())));

    place.expect(&content, false);
}

/// The base can have a larger file at the path of a smaller one, and checking size first avoids copying it
/// onto a nearly full disk.
#[tokio::test]
async fn a_file_of_another_size_takes_up_no_space() {
    let mut place = Place::with_file("much longer").await;
    fs::write(place.path(".yonder").join(ROOM), "7").unwrap();
    place.expect("content", false);
}

/// Smaller files in the same `Apply` message can still fit on the disk.
#[tokio::test]
async fn a_file_without_space_fails_alone() {
    let mut place = Place::with_file("content").await;
    fs::write(place.path("base/other"), "fit").unwrap();
    fs::write(place.path(".yonder").join(ROOM), "3").unwrap();

    let answer = place.take(&[("file", "content"), ("other", "fit")], Executable::No);
    let Reply::Changed { failed, .. } = answer else {
        panic!("{answer:?}");
    };

    let [failed] = failed.try_into().unwrap();
    assert_eq!(failed.path.as_str(), "file");
    assert!(
        matches!(failed.reason, FailureReason::DiskFull(_)),
        "{failed:?}"
    );

    let other_content = fs::read_to_string(place.path("new/other")).unwrap();
    assert_eq!(other_content, "fit");

    let index = &place.worker.open.as_ref().unwrap().index;
    let has_record = |path: &str| {
        let path = path.to_owned().try_into().unwrap();
        index.get(&path).unwrap().is_some()
    };
    assert_eq!(["file", "other"].map(has_record), [false, true]);
}

#[cfg(has_server)]
mod on_a_server {
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

    use rustix::fs::{CWD, FileType, Mode, mknodat};

    use super::*;
    use Executable::{No, NotSpecified, Yes};

    /// The client could otherwise learn what a file outside of its data root contains.
    #[tokio::test]
    async fn a_link_is_not_followed() {
        let mut place = Place::new().await;
        let outside = TestDirectory::new();
        fs::write(outside.path().join("file"), "content").unwrap();
        symlink(outside.path().join("file"), place.path("base/file")).unwrap();
        place.expect("content", false);

        symlink(outside.path(), place.path("base/directory")).unwrap();

        let directory = Request::Apply {
            key: place.new.clone(),
            base: None,
            changes: Changes {
                removals: Vec::new(),
                puts: vec![Put {
                    path: "directory".to_owned().try_into().unwrap(),
                    entry: Entry::Directory,
                    source: ContentSource::Sent(0),
                }],
                contents: Compressed::new(b""),
            },
        };
        assert_eq!(place.worker.answer(directory, &|_| true), nothing_failed());

        let answer = place.take(&[("directory/file", "content")], No);
        assert_eq!(answer, nothing_failed());
        assert!(!place.path("new/directory/file").exists());
    }

    #[tokio::test]
    async fn a_pipe_holds_nothing_up() {
        let mut place = Place::new().await;
        let pipe = place.path("base/file");
        mknodat(CWD, &pipe, FileType::Fifo, Mode::RWXU, 0).unwrap();
        place.expect("", false);
    }

    #[tokio::test]
    async fn the_mode_of_the_base_counts_only_when_the_client_does_not_know_it() {
        let modes = [
            (0o755, No, 0),
            (0o644, Yes, 0o100),
            (0o755, NotSpecified, 0o100),
            (0o644, NotSpecified, 0),
        ];
        for (before, executable, after) in modes {
            let mut place = Place::with_file("content").await;
            let mode = fs::Permissions::from_mode(before);
            fs::set_permissions(place.path("base/file"), mode).unwrap();

            place.take(&[("file", "content")], executable);
            let taken = fs::metadata(place.path("new/file")).unwrap();
            assert_eq!(taken.mode() & 0o100, after, "{before:o} {executable:?}");
        }
    }

    /// An unrelated file with the same content does not determine the permissions of a newly sent file.
    #[tokio::test]
    async fn a_copy_within_a_sync_has_the_mode_of_a_file_that_is_sent() {
        for mode in [0o755, 0o444] {
            let mut place = Place::with_file("content").await;
            let permissions = fs::Permissions::from_mode(mode);
            fs::set_permissions(place.path("base/file"), permissions).unwrap();

            let from = "file".to_owned().try_into().unwrap();
            let copy = ContentSource::Copy { from, size: 7 };
            let sources = [("copy", copy), ("sent", ContentSource::Sent(7))];
            let puts = sources.map(|(path, source)| Put {
                path: path.to_owned().try_into().unwrap(),
                entry: Entry::file(ContentId::of(b"content")),
                source,
            });

            let apply = Request::Apply {
                key: place.base.clone(),
                base: None,
                changes: Changes {
                    removals: Vec::new(),
                    puts: puts.into(),
                    contents: Compressed::new(b"content"),
                },
            };
            assert_eq!(place.worker.answer(apply, &|_| true), nothing_failed());

            let [copied, sent] = ["base/copy", "base/sent"]
                .map(|path| fs::metadata(place.path(path)).unwrap().mode());
            assert_eq!(copied, sent, "{mode:o}");
        }
    }
}
