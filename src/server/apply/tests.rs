use std::{fs, path::PathBuf, sync::Arc};

use super::*;
use crate::test_directory::TestDirectory;
use crate::{
    creation_time,
    protocol::{
        change::{Changes, ContentSource, Put},
        content::Compressed,
        message::SyncKey,
    },
    server::{
        check::{Learned, check},
        directory::DURING_READ,
        incoming::Announced,
        open_sync::{LargeFile, OpenSync},
        records::Records,
    },
    sync::{
        blocks::block_length,
        id::Id,
        index::{ContentId, Index},
    },
};

/// A server's copy of the sync `my-project`.
pub struct Place {
    /// Windows deletes the directory only after these handles are closed, so they come first.
    pub sync: OpenSync,
    records: Records,
    root: TestDirectory,
}

#[derive(Clone, Copy)]
pub enum Wanted<'a> {
    File(&'a str),
    #[cfg(has_server)]
    Link(&'a str),
    Directory,
}
use Wanted::{Directory, File};

/// Announces a file of `size` bytes of which the client sends every block.
pub fn whole(path: WirePath, size: u64) -> Announced {
    Announced {
        path,
        size,
        block_length: block_length(size),
        copies: Vec::new(),
    }
}

impl Place {
    pub fn new() -> Self {
        Self::named("my-project")
    }

    /// Creates a place for a sync with a name of its own, which the hooks of [`test_moments`] need.
    fn named(name: &str) -> Self {
        let root = TestDirectory::new();
        fs::create_dir(root.path().join(".yonder")).unwrap();

        let records = Records::open(root.path()).unwrap();
        let key = SyncKey {
            name: name.to_owned().try_into().unwrap(),
            id: Id::random(),
        };
        records.create(&Id::random(), &key, None).unwrap().unwrap();

        Self {
            sync: records.open_sync(&key).unwrap(),
            records,
            root,
        }
    }

    /// Creates a `Place` and applies `new` to it.
    pub fn with(new: &[(&str, Wanted<'_>)]) -> Self {
        let mut place = Self::new();
        place.put(new);
        place
    }

    pub fn path(&self, path: &str) -> PathBuf {
        self.root
            .path()
            .join(self.sync.key.name.as_str())
            .join(path)
    }

    pub fn directory(&self) -> SyncDirectory {
        self.records
            .directory(&self.sync.key, &Arc::default())
            .unwrap()
    }

    pub fn write(&self, path: &str, content: &str) {
        fs::write(self.path(path), content).unwrap();
    }

    pub fn read(&self, path: &str) -> String {
        fs::read_to_string(self.path(path)).unwrap()
    }

    #[track_caller]
    pub fn put(&mut self, new: &[(&str, Wanted<'_>)]) {
        assert_eq!(self.apply(&[], new), []);
    }

    /// Applies `removals` and `new` entries, updating the index with corrections and returning any failed
    /// paths.
    fn apply(&mut self, removals: &[Removal], new: &[(&str, Wanted<'_>)]) -> Vec<FailedPath> {
        let applied = self
            .sync
            .apply(&self.directory(), None, &[changes(removals, new)])
            .unwrap();
        self.sync.index.set_all(&applied.corrections).unwrap();
        applied.failed
    }

    /// Asserts that `blocked` is the only failed path and failed with [`FailureReason::Blocked`].
    #[track_caller]
    fn expect_blocked(&mut self, removals: &[Removal], new: &[(&str, Wanted<'_>)], blocked: &str) {
        let failed = self.apply(removals, new);
        let [FailedPath { path, reason }] = failed.as_slice() else {
            panic!("{failed:?}");
        };

        assert_eq!(path.as_str(), blocked);
        assert!(matches!(reason, FailureReason::Blocked(_)), "{reason:?}");
    }

    /// Completes the large file that is on its way and puts it into place. Returns the paths that failed.
    pub fn end_file(&mut self, entry: Entry) -> Result<Vec<FailedPath>, IndexError> {
        let mut failed = self.sync.end_file(entry)?.failed;
        let directory = self.directory();
        let placed = self.sync.place_files(&directory, 0)?;
        self.sync.index.set_all(&placed.confirmed)?;
        failed.extend(placed.failed);
        Ok(failed)
    }

    /// Returns the paths in the index.
    fn indexed(&self) -> Vec<String> {
        let mut index = Index::new();
        self.sync
            .index
            .send_parts(|part| {
                index.extend(part);
                true
            })
            .unwrap();

        index.keys().map(|path| path.as_str().to_owned()).collect()
    }
}

pub fn path(path: &str) -> WirePath {
    path.to_owned().try_into().unwrap()
}

fn changes(removals: &[Removal], new: &[(&str, Wanted<'_>)]) -> Changes {
    let mut contents = Vec::new();
    let puts = new
        .iter()
        .map(|(name, wanted)| {
            let (entry, content) = match wanted {
                File(content) => (Entry::file(ContentId::of(content.as_bytes())), *content),
                #[cfg(has_server)]
                Wanted::Link(target) => (Entry::Symlink(ContentId::of(target.as_bytes())), *target),
                Directory => (Entry::Directory, ""),
            };

            contents.extend_from_slice(content.as_bytes());
            Put {
                path: path(name),
                entry,
                source: ContentSource::Sent(content.len() as u32),
            }
        })
        .collect();

    Changes {
        puts,
        removals: removals.to_vec(),
        contents: Compressed::new(&contents),
    }
}

fn remove(name: &str) -> Removal {
    Removal::Remove(path(name))
}

mod our_paths {
    use super::*;

    #[test]
    fn get_new_files_and_directories() {
        let mut place = Place::new();
        place.put(&[("a", Directory), ("a/b", File("one")), ("c", File(""))]);

        assert_eq!(place.read("a/b"), "one");
        assert_eq!(place.read("c"), "");
        assert_eq!(place.indexed(), ["a", "a/b", "c"]);
    }

    #[test]
    fn are_replaced_whatever_someone_did_to_the_file() {
        type Change = fn(&Place);
        let changes: [Change; 4] = [
            |_| {},
            |place| place.write("file", "someone's"),
            |place| fs::remove_file(place.path("file")).unwrap(),
            |place| {
                fs::remove_file(place.path("file")).unwrap();
                fs::create_dir(place.path("file")).unwrap();
            },
        ];

        for change in changes {
            let mut place = Place::with(&[("file", File("old"))]);
            change(&place);
            place.put(&[("file", File("new"))]);

            assert_eq!(place.read("file"), "new");
        }
    }

    #[test]
    fn are_deleted_even_when_someone_changed_the_file() {
        let mut place = Place::with(&[("file", File("old"))]);
        place.write("file", "someone's");

        assert_eq!(place.apply(&[remove("file")], &[]), []);
        assert!(!place.path("file").exists());
        assert_eq!(place.indexed(), [""; 0]);
    }

    #[test]
    fn become_a_directory_again_after_someone_put_a_file_there() {
        let mut place = Place::with(&[("a", Directory)]);
        fs::remove_dir(place.path("a")).unwrap();
        place.write("a", "someone's");

        place.put(&[("a", Directory), ("a/b", File("new"))]);
        assert_eq!(place.read("a/b"), "new");
    }

    #[test]
    fn change_between_a_file_and_a_directory() {
        let mut place = Place::with(&[("a", Directory), ("a/b", File("old")), ("c", File("old"))]);

        let removals = ["c", "a/b", "a"].map(remove);
        let new = [("a", File("new")), ("c", Directory), ("c/d", File("new"))];
        assert_eq!(place.apply(&removals, &new), []);

        assert_eq!(place.read("a"), "new");
        assert_eq!(place.read("c/d"), "new");
        assert_eq!(place.indexed(), ["a", "c", "c/d"]);
    }

    /// Removing the path from the index means any file someone puts there later belongs to them.
    #[test]
    fn are_given_up_together_with_the_directory_that_someone_deleted() {
        let mut place = Place::with(&[("a", Directory), ("a/b", File("old"))]);
        fs::remove_dir_all(place.path("a")).unwrap();

        assert_eq!(place.apply(&["a/b", "a"].map(remove), &[]), []);
        assert_eq!(place.indexed(), [""; 0]);
    }

    #[test]
    fn stay_without_a_change_when_they_are_forgotten() {
        let mut place = Place::with(&[("file", File("content"))]);
        assert_eq!(place.apply(&[Removal::Forget(path("file"))], &[]), []);

        assert_eq!(place.read("file"), "content");
        assert_eq!(place.indexed(), [""; 0]);
    }

    pub fn forgotten() -> Place {
        let mut place = Place::with(&[("file", File("content"))]);
        assert_eq!(place.apply(&[Removal::Forget(path("file"))], &[]), []);
        place
    }

    /// A `.yonderignore` pattern temporarily excluded the file.
    #[test]
    fn are_replaced_when_they_come_back_after_they_were_forgotten() {
        let mut place = forgotten();
        place.put(&[("file", File("new"))]);

        assert_eq!(place.read("file"), "new");
        assert_eq!(place.indexed(), ["file"]);
    }

    #[test]
    fn are_someones_when_they_changed_after_they_were_forgotten() {
        let mut place = forgotten();
        place.write("file", "someone's");

        let failed = place.apply(&[], &[("file", File("new"))]);
        let FailureReason::Blocked(reason) = &failed[0].reason else {
            panic!("{failed:?}");
        };
        assert!(reason.0.contains("modified on the server"), "{reason:?}");
        assert_eq!(place.read("file"), "someone's");
    }

    /// The server writes its index to disk between looking at the file and replacing it.
    #[test]
    fn are_someones_when_they_change_at_the_last_moment_after_they_were_forgotten() {
        let mut place = Place::named("edited-at-the-last-moment");
        place.put(&[("file", File("content"))]);
        assert_eq!(place.apply(&[Removal::Forget(path("file"))], &[]), []);

        let file = place.path("file");
        let edit = move |moment| {
            if moment == Moment::Between {
                fs::write(&file, "someone's").unwrap();
            }
        };
        let name = place.directory().name.as_str().to_owned();
        test_moments::set(Path::new(&name), Some(Arc::new(edit)));
        place.expect_blocked(&[], &[("file", File("new"))], "file");
        test_moments::set(Path::new(&name), None);

        assert_eq!(place.read("file"), "someone's");
        assert_eq!(place.indexed(), [""; 0]);
        place.expect_blocked(&[], &[("file", File("new"))], "file");
    }

    /// A program can append to a log after we have read what the record describes. The log can also lack only
    /// its last newline, which the program then adds first.
    #[test]
    fn are_someones_when_they_grow_while_we_read_them() {
        for start in ["log\n", "log"] {
            let mut place = Place::with(&[("file", File("log\n"))]);
            assert_eq!(place.apply(&[Removal::Forget(path("file"))], &[]), []);
            place.write("file", start);

            let file = place.path("file");
            let grown = start.to_owned() + "\nmore";
            let expected = grown.clone();
            DURING_READ.set(Some(Box::new(move || fs::write(file, grown).unwrap())));

            place.expect_blocked(&[], &[("file", File("new"))], "file");
            assert_eq!(place.read("file"), expected);
        }
    }

    #[test]
    fn can_become_a_directory_after_they_were_forgotten() {
        let mut place = forgotten();
        place.put(&[("file", Directory), ("file/nested", File("new"))]);
        assert_eq!(place.read("file/nested"), "new");
        assert_eq!(place.indexed(), ["file", "file/nested"]);

        // A file edited on the server after being forgotten must not be replaced by a directory.
        let mut place = forgotten();
        place.write("file", "someone's");

        let failed = place.apply(&[], &[("file", Directory), ("file/nested", File("new"))]);
        assert!(
            matches!(failed[0].reason, FailureReason::Blocked(_)),
            "{failed:?}"
        );
        assert_eq!(place.read("file"), "someone's");
    }

    /// Yonder deleted the forgotten record when replacing the path with a directory, so a file created there
    /// later belongs to someone else.
    #[test]
    fn are_not_known_any_more_after_a_directory_took_their_place() {
        let mut place = forgotten();
        place.put(&[("file", Directory)]);
        fs::remove_dir(place.path("file")).unwrap();
        assert_eq!(place.apply(&[Removal::Forget(path("file"))], &[]), []);

        place.write("file", "content");
        place.expect_blocked(&[], &[("file", File("new"))], "file");
    }

    #[cfg(has_server)]
    #[test]
    fn can_change_between_a_link_and_other_things_after_they_were_forgotten() {
        use Wanted::Link;

        for (old, new) in [
            (File("content"), Link("z")),
            (Link("z"), File("new")),
            (Link("z"), Directory),
        ] {
            let mut place = Place::with(&[("a", old), ("z", Directory)]);
            assert_eq!(place.apply(&[Removal::Forget(path("a"))], &[]), []);

            place.put(&[("a", new)]);
            let found = fs::symlink_metadata(place.path("a")).unwrap();
            assert_eq!(found.is_symlink(), matches!(new, Link(_)));
            assert_eq!(found.is_dir(), matches!(new, Directory));
            assert!(place.path("z").is_dir());
        }
    }

    /// Yonder originally created the empty directory, so it can replace it without asking the user to move
    /// it.
    #[test]
    fn can_take_the_place_of_an_empty_directory_that_was_forgotten() {
        let mut place = Place::with(&[("a", Directory)]);
        assert_eq!(place.apply(&[Removal::Forget(path("a"))], &[]), []);

        let find = |place: &Place| {
            find_blocked(&place.directory(), &place.sync.index, &path("a"), 3).unwrap()
        };
        assert_eq!(find(&place), None);

        place.write("a/b", "someone's");
        assert!(find(&place).is_some());
        place.expect_blocked(&[], &[("a", File("new"))], "a");
        assert_eq!(place.read("a/b"), "someone's");

        fs::remove_file(place.path("a/b")).unwrap();
        place.put(&[("a", File("new"))]);
        assert_eq!(place.read("a"), "new");
    }

    /// Someone else created the directory in place of the forgotten file, so Yonder refuses to delete it
    /// even though it is empty.
    #[test]
    fn are_blocked_by_a_directory_in_the_place_of_a_file_that_was_forgotten() {
        let mut place = forgotten();
        fs::remove_file(place.path("file")).unwrap();
        fs::create_dir(place.path("file")).unwrap();

        place.expect_blocked(&[], &[("file", File("new"))], "file");
        assert!(place.path("file").is_dir());
    }

    /// A file now sits where Yonder originally created a directory, so Yonder refuses to replace it.
    #[test]
    fn are_blocked_by_a_file_in_the_place_of_a_directory_that_was_forgotten() {
        let mut place = Place::with(&[("a", Directory)]);
        assert_eq!(place.apply(&[Removal::Forget(path("a"))], &[]), []);
        fs::remove_dir(place.path("a")).unwrap();
        place.write("a", "someone's");

        for new in [File("new"), Directory] {
            place.expect_blocked(&[], &[("a", new)], "a");
        }

        assert_eq!(place.read("a"), "someone's");
    }

    /// Replacing the forgotten directory `a` with a file must not delete the forgotten file `a/b` inside it.
    #[test]
    fn stay_in_their_directory_after_they_were_forgotten() {
        let mut place = Place::with(&[("a", Directory), ("a/b", File("content"))]);
        assert_eq!(
            place.apply(&["a/b", "a"].map(|one| Removal::Forget(path(one))), &[]),
            []
        );

        place.expect_blocked(&[], &[("a", File("new"))], "a");
        assert_eq!(place.read("a/b"), "content");
    }

    /// An editor can preserve the file's size, modification time and inode when modifying it.
    #[test]
    fn are_someones_when_only_their_content_changed_after_they_were_forgotten() {
        for new in ["another", "longer than the old one"] {
            let mut place = Place::with(&[("file", File("content"))]);

            let set_time = |place: &Place| {
                let file = fs::File::options()
                    .write(true)
                    .open(place.path("file"))
                    .unwrap();
                file.set_modified(std::time::UNIX_EPOCH).unwrap();
            };
            set_time(&place);

            // Record the file's size and modification time in the index via a check.
            let mut learned = Learned::default();
            check(
                &place.directory(),
                &place.sync.index,
                false,
                &mut learned,
                |_| true,
            )
            .unwrap();
            place.sync.index.set_all(&learned.confirmed).unwrap();
            assert_eq!(place.apply(&[Removal::Forget(path("file"))], &[]), []);

            place.write("file", "someone");
            set_time(&place);
            place.expect_blocked(&[], &[("file", File(new))], "file");
            place.expect_blocked(&[], &[("file", Directory)], "file");

            let directory = place.directory();
            let failed = place
                .sync
                .start_file(&directory, whole(path("file"), 99))
                .unwrap()
                .failed;
            assert!(matches!(failed[0].reason, FailureReason::Blocked(_)));

            assert_eq!(place.read("file"), "someone");
        }
    }

    /// After Yonder deletes a file, a file someone else puts there later must not be mistaken for a
    /// forgotten one even if it has the same content.
    #[test]
    fn are_someones_after_yonder_has_deleted_them() {
        let mut place = forgotten();
        place.put(&[("file", File("new"))]);
        assert_eq!(place.apply(&[remove("file")], &[]), []);

        place.write("file", "content");
        place.expect_blocked(&[], &[("file", File("new"))], "file");
        assert_eq!(place.read("file"), "content");
    }
}

mod other_paths {
    use super::*;

    #[test]
    fn are_never_replaced() {
        for new in [File("new"), Directory] {
            let mut place = Place::new();
            place.write("file", "someone's");

            place.expect_blocked(&[], &[("file", new)], "file");
            assert_eq!(place.read("file"), "someone's");
            assert_eq!(place.indexed(), [""; 0]);
        }
    }

    #[test]
    fn are_never_deleted() {
        let mut place = Place::new();
        place.write("file", "someone's");
        assert_eq!(place.apply(&[remove("file")], &[]), []);
        assert_eq!(place.read("file"), "someone's");
    }

    #[test]
    fn are_adopted_when_the_file_has_the_new_content() {
        let mut place = Place::new();
        place.write("file", "content");
        let before = creation_time::at(&place.path("file")).unwrap();

        place.put(&[("file", File("content"))]);
        assert_eq!(creation_time::at(&place.path("file")), Some(before));
        assert_eq!(place.indexed(), ["file"]);
        assert_eq!(place.sync.staging.directory.entries().unwrap().count(), 0);
    }

    #[test]
    fn are_adopted_when_a_directory_is_there() {
        let mut place = Place::new();
        fs::create_dir(place.path("a")).unwrap();
        place.write("a/file", "someone's");

        place.put(&[("a", Directory), ("a/b", File("new"))]);
        assert_eq!(place.read("a/file"), "someone's");
        assert_eq!(place.indexed(), ["a", "a/b"]);
    }

    #[test]
    fn keep_a_directory_that_holds_them() {
        let mut place = Place::with(&[("a", Directory), ("a/b", File("old"))]);
        place.write("a/file", "someone's");

        assert_eq!(place.apply(&["a/b", "a"].map(remove), &[]), []);
        assert!(!place.path("a/b").exists());
        assert_eq!(place.read("a/file"), "someone's");
        assert_eq!(place.indexed(), [""; 0]);

        place.expect_blocked(&[], &[("a", File("new"))], "a");
        assert_eq!(place.read("a/file"), "someone's");
    }

    #[test]
    fn block_a_file_when_someone_filled_a_directory_in_its_place() {
        let mut place = Place::with(&[("a", File("old"))]);
        fs::remove_file(place.path("a")).unwrap();
        fs::create_dir(place.path("a")).unwrap();
        place.write("a/file", "someone's");

        place.expect_blocked(&[], &[("a", File("new"))], "a");
        assert_eq!(place.read("a/file"), "someone's");

        // It is still our path, so the file comes back when the directory is gone.
        assert_eq!(place.indexed(), ["a"]);
    }

    /// Another program can create a file at the destination after the pre-placement check.
    #[test]
    fn are_not_replaced_when_the_file_appears_at_the_last_moment() {
        let mut place = Place::new();
        let entry = Entry::file(ContentId::of(b"new"));
        let staged = place.sync.staging.add(&entry, b"new").unwrap();
        place.write("file", "someone's");

        for (entry, staged) in [(entry, Some(staged)), (Entry::Directory, None)] {
            let planned = Planned {
                new: New {
                    path: path("file"),
                    entry,
                    staged,
                },
                decision: Decision {
                    placement: Placement::Create,
                    previous: None,
                    is_undoing: false,
                },
            };

            let directory = place.directory();
            let staging = &place.sync.staging;
            let placed = super::super::place(&mut directory.position(), staging, &planned);

            let reason = placed.unwrap_err().reason;
            assert!(matches!(reason, FailureReason::Blocked(_)), "{reason:?}");
            assert_eq!(place.read("file"), "someone's");
        }
    }

    /// Windows treats `FILE` and `file` as the same file, which the pre-placement check does not detect.
    #[cfg(windows)]
    #[test]
    fn leave_the_index_when_the_last_step_fails() {
        let mut place = Place::new();
        place.expect_blocked(&[], &[("FILE", File("one")), ("file", File("two"))], "file");

        assert_eq!(place.read("file"), "one");
        assert_eq!(place.indexed(), ["FILE"]);
    }
}

mod failures {
    use super::*;

    #[test]
    fn of_a_directory_are_not_repeated_for_what_is_below_it() {
        let mut place = Place::new();
        place.write("a", "someone's");

        let new = [
            ("a", Directory),
            ("a/b", Directory),
            ("a/b/c", File("new")),
            ("d", File("new")),
        ];
        place.expect_blocked(&[], &new, "a");
        assert_eq!(place.indexed(), ["d"]);
        assert_eq!(place.sync.staging.directory.entries().unwrap().count(), 0);
    }

    #[test]
    fn name_the_directory_that_is_not_part_of_the_sync() {
        let mut place = Place::new();
        fs::create_dir(place.path("a")).unwrap();

        let failed = place.apply(&[], &[("a/b", File("new"))]);
        assert_eq!(failed[0].path, path("a"));
        assert!(!place.path("a/b").exists());
    }

    #[test]
    fn name_the_directory_that_someone_deleted() {
        let mut place = Place::with(&[("a", Directory)]);
        fs::remove_dir(place.path("a")).unwrap();

        let failed = place.apply(&[], &[("a/b", File("new"))]);
        assert_eq!(failed[0].path, path("a"));
        assert_eq!(place.indexed(), ["a"]);
    }

    /// The index would otherwise have files without their directory.
    #[test]
    fn keep_a_directory_whose_files_are_still_in_the_index() {
        let mut place = Place::with(&[("a", Directory), ("a/b", File("old"))]);

        for removal in [remove("a"), Removal::Forget(path("a"))] {
            let failed = place.apply(&[removal], &[]);
            assert_eq!(failed[0].path, path("a"));
        }

        fs::remove_dir_all(place.path("a")).unwrap();
        let failed = place.apply(&[], &[("a", File("new"))]);
        assert_eq!(failed[0].path, path("a"));
        assert_eq!(place.indexed(), ["a", "a/b"]);
    }

    #[test]
    fn of_one_file_do_not_stop_the_others() {
        let mut place = Place::new();
        let mut changes = changes(&[], &[("a", File("new")), ("b", File("new"))]);
        changes.puts[0].entry = Entry::file(ContentId::of(b"other"));

        let applied = place
            .sync
            .apply(&place.directory(), None, &[changes])
            .unwrap();

        assert_eq!(applied.failed[0].path, path("a"));
        assert!(!place.path("a").exists());
        assert_eq!(place.indexed(), ["b"]);
    }

    #[test]
    fn come_from_messages_that_no_client_sends() {
        let mut place = Place::with(&[("b", File("old"))]);
        let file = ("b", File("new"));

        let mut too_short = changes(&[], &[file]);
        too_short.puts[0].source = ContentSource::Sent(4);

        let mut too_long = changes(&[], &[file]);
        too_long.puts[0].source = ContentSource::Sent(2);

        for changes in [
            changes(&[], &[file, ("a", File("new"))]),
            changes(&[], &[file, file]),
            changes(&["a", "b"].map(remove), &[]),
            too_short,
            too_long,
        ] {
            let applied = place.sync.apply(&place.directory(), None, &[changes]);
            assert!(applied.is_err());
            assert_eq!(place.read("b"), "old");
        }
    }
}

/// The client reports overwritten paths to the user as replaced edits, so failed replacements must not be
/// listed.
#[test]
fn only_what_is_replaced_counts_as_overwritten() {
    let mut place = Place::with(&[("kept", File("ours")), ("replaced", File("ours"))]);
    fs::remove_file(place.path("kept")).unwrap();
    fs::create_dir(place.path("kept")).unwrap();
    place.write("kept/file", "someone's");
    place.write("replaced", "someone's");

    let changes = changes(&[], &[("kept", File("new")), ("replaced", File("new"))]);
    let applied = place
        .sync
        .apply(&place.directory(), None, &[changes])
        .unwrap();

    assert_eq!(applied.failed[0].path, path("kept"));
    assert_eq!(applied.overwritten, [path("replaced")]);
}

mod large_files {
    use super::*;

    #[test]
    fn are_blocked_before_they_are_sent() {
        let mut place = Place::with(&["emptied", "filled", "ours"].map(|path| (path, File("old"))));
        // A program on the server put directories in the place of our files.
        for name in ["emptied", "filled"] {
            fs::remove_file(place.path(name)).unwrap();
            fs::create_dir(place.path(name)).unwrap();
        }
        place.write("filled/file", "someone's");
        place.write("same-size", "someone's");
        place.write("other-size", "file");
        fs::create_dir(place.path("directory")).unwrap();

        let directory = place.directory();
        let is_blocked = |name: &str, place: &mut Place| {
            let failed = place
                .sync
                .start_file(&directory, whole(path(name), 9))
                .unwrap()
                .failed;
            let is_accepted = matches!(place.sync.incoming, LargeFile::Incoming(_));
            assert_eq!(is_accepted, failed.is_empty());
            !failed.is_empty()
        };

        assert!(is_blocked("other-size", &mut place));
        assert!(is_blocked("directory", &mut place));
        assert!(is_blocked("filled", &mut place));
        assert!(!is_blocked("emptied", &mut place));
        assert!(!is_blocked("same-size", &mut place));
        assert!(!is_blocked("new", &mut place));
        assert!(!is_blocked("ours", &mut place));
    }

    /// `root` can list every directory.
    #[cfg(unix)]
    #[test]
    fn replace_an_empty_directory_that_cannot_be_listed() {
        use std::os::unix::fs::PermissionsExt;

        let mut place = Place::with(&[("file", File("old"))]);
        fs::remove_file(place.path("file")).unwrap();
        fs::create_dir(place.path("file")).unwrap();
        fs::set_permissions(place.path("file"), fs::Permissions::from_mode(0o111)).unwrap();

        let directory = place.directory();
        let started = place
            .sync
            .start_file(&directory, whole(path("file"), 3))
            .unwrap();
        assert_eq!(started.failed, []);

        place
            .sync
            .add_to_file(&directory, &Compressed::new(b"new"))
            .unwrap();
        let entry = Entry::file(ContentId::of(b"new"));
        let ended = place.end_file(entry).unwrap();
        assert_eq!(ended, []);
        assert_eq!(place.read("file"), "new");
    }

    /// The client can have sent `FileData` and `EndFile` before learning that `StartFile` was blocked.
    #[test]
    fn that_are_blocked_can_still_arrive() {
        let mut place = Place::new();
        place.write("file", "someone's");

        let directory = place.directory();
        let started = place
            .sync
            .start_file(&directory, whole(path("file"), 3))
            .unwrap();
        assert_eq!(started.failed.len(), 1);

        for _ in 0..2 {
            let added = place
                .sync
                .add_to_file(&directory, &Compressed::new(b"new"))
                .unwrap();
            assert_eq!(added.failed, []);
        }

        let entry = Entry::file(ContentId::of(b"new"));
        let ended = place.end_file(entry).unwrap();
        assert_eq!(ended, []);
        assert_eq!(place.read("file"), "someone's");
        assert_eq!(place.indexed(), [""; 0]);

        let ended_again = place.end_file(entry);
        assert!(ended_again.is_err());
    }

    #[test]
    fn are_given_up_when_another_one_starts() {
        let mut place = Place::new();
        let directory = place.directory();

        for content in ["first", "last"] {
            let started = place
                .sync
                .start_file(&directory, whole(path("file"), content.len() as u64))
                .unwrap();
            assert_eq!(started.failed, []);

            place
                .sync
                .add_to_file(&directory, &Compressed::new(content.as_bytes()))
                .unwrap();
        }

        let entry = Entry::file(ContentId::of(b"last"));
        let ended = place.end_file(entry).unwrap();
        assert_eq!(ended, []);

        assert_eq!(place.read("file"), "last");
        assert_eq!(place.sync.staging.directory.entries().unwrap().count(), 0);
    }

    #[test]
    fn with_other_content_leave_the_old_file() {
        let mut place = Place::with(&[("file", File("old"))]);

        let directory = place.directory();
        place
            .sync
            .start_file(&directory, whole(path("file"), 3))
            .unwrap();
        place
            .sync
            .add_to_file(&directory, &Compressed::new(b"new"))
            .unwrap();

        let entry = Entry::file(ContentId::of(b"other"));
        let failed = place.end_file(entry).unwrap();

        assert_eq!(failed[0].path, path("file"));
        assert_eq!(place.read("file"), "old");
        assert_eq!(place.sync.staging.directory.entries().unwrap().count(), 0);
    }
}

#[cfg(has_server)]
mod on_a_server {
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

    use super::{Wanted::Link, *};

    /// Makes a directory next to the sync, with a file that must not change.
    fn outside(place: &Place) -> PathBuf {
        let outside = place.root.path().join("outside");
        fs::create_dir(&outside).unwrap();
        fs::write(outside.join("file"), "someone's").unwrap();
        outside
    }

    #[test]
    fn links_lead_where_the_client_says() {
        let mut place = Place::with(&[("link", Link("old"))]);
        place.put(&[("link", Link("../missing"))]);
        let target = fs::read_link(place.path("link")).unwrap();
        assert_eq!(target, PathBuf::from("../missing"));
    }

    #[test]
    fn a_link_can_take_the_place_of_a_file_that_was_forgotten() {
        let mut place = our_paths::forgotten();
        place.put(&[("file", Link("target"))]);
        let target = fs::read_link(place.path("file")).unwrap();
        assert_eq!(target, PathBuf::from("target"));
    }

    #[test]
    fn a_file_and_a_link_can_take_each_others_place() {
        let mut place = Place::with(&[("path", File("old"))]);

        place.put(&[("path", Link("target"))]);
        let target = fs::read_link(place.path("path")).unwrap();
        assert_eq!(target, PathBuf::from("target"));

        place.put(&[("path", File("new"))]);
        assert_eq!(place.read("path"), "new");
    }

    #[test]
    fn a_link_that_the_system_does_not_accept_fails_alone() {
        let mut place = Place::new();
        let too_long = "a".repeat(5000);
        let failed = place.apply(&[], &[("bad", Link(&too_long)), ("good", Link("a"))]);

        assert_eq!(failed.len(), 1);
        assert_eq!(place.indexed(), ["good"]);
    }

    #[test]
    fn a_link_to_a_directory_is_never_followed() {
        let mut place = Place::with(&[("a", Directory), ("a/file", File("old"))]);
        let outside = outside(&place);
        fs::remove_dir_all(place.path("a")).unwrap();
        symlink(&outside, place.path("a")).unwrap();

        let failed = place.apply(&[], &[("a/file", File("new"))]);
        assert_eq!(failed[0].path, path("a"));

        assert_eq!(place.apply(&[remove("a/file")], &[]), []);

        place.put(&[("a", Directory), ("a/file", File("new"))]);
        assert!(!fs::symlink_metadata(place.path("a")).unwrap().is_symlink());
        assert_eq!(place.read("a/file"), "new");
        assert_eq!(
            fs::read_to_string(outside.join("file")).unwrap(),
            "someone's"
        );
    }

    #[test]
    fn a_link_in_the_place_of_our_file_is_replaced_and_not_followed() {
        let mut place = Place::with(&[("file", File("old"))]);
        let outside = outside(&place);
        fs::remove_file(place.path("file")).unwrap();
        symlink(outside.join("file"), place.path("file")).unwrap();

        place.put(&[("file", File("new"))]);
        assert!(
            !fs::symlink_metadata(place.path("file"))
                .unwrap()
                .is_symlink()
        );
        assert_eq!(
            fs::read_to_string(outside.join("file")).unwrap(),
            "someone's"
        );
    }

    #[test]
    fn a_new_version_keeps_the_mode_of_the_file() {
        let mut place = Place::with(&[("file", File("old"))]);
        let mode = |place: &Place| fs::metadata(place.path("file")).unwrap().mode() & 0o777;
        assert_eq!(mode(&place) & 0o111, 0);

        for (before, after) in [(0o755, 0o755), (0o044, 0o444)] {
            fs::set_permissions(place.path("file"), fs::Permissions::from_mode(before)).unwrap();
            place.put(&[("file", File(&format!("{before}")))]);
            assert_eq!(mode(&place), after);
        }
    }

    #[test]
    fn adopting_a_file_does_not_replace_it() {
        let mut place = Place::new();
        place.write("file", "content");
        let before = fs::metadata(place.path("file")).unwrap().ino();
        place.put(&[("file", File("content"))]);
        assert_eq!(fs::metadata(place.path("file")).unwrap().ino(), before);
    }
}

#[cfg(has_server)]
mod executable_bits {
    use std::{
        os::unix::fs::{MetadataExt, PermissionsExt},
        time::{Duration, SystemTime},
    };

    use super::*;
    use Executable::{No, NotSpecified, Yes};

    impl Place {
        /// Applies `file` with the given executable bit, returning `(failed, overwritten)`. When
        /// `has_content` is `false`, sends `ContentSource::InPlace` to update only the mode.
        fn send(
            &mut self,
            content: &str,
            executable: Executable,
            has_content: bool,
        ) -> (Vec<FailedPath>, Vec<WirePath>) {
            let entry = Entry::File {
                content: ContentId::of(content.as_bytes()),
                executable,
            };
            let mut changes = changes(&[], &[("file", File(content))]);
            changes.puts[0].entry = entry;

            if !has_content {
                changes.puts[0].source = ContentSource::InPlace;
                changes.contents = Compressed::new(&[]);
            }

            let directory = self.directory();
            let applied = self.sync.apply(&directory, None, &[changes]).unwrap();
            self.sync.index.set_all(&applied.corrections).unwrap();

            (applied.failed, applied.overwritten)
        }

        #[track_caller]
        fn expect_sent(&mut self, content: &str, executable: Executable, has_content: bool) {
            let sent = self.send(content, executable, has_content);
            assert_eq!(sent, (Vec::new(), Vec::new()));
        }

        fn mode(&self) -> u32 {
            fs::metadata(self.path("file")).unwrap().mode() & 0o7777
        }

        fn set_mode(&self, mode: u32) {
            fs::set_permissions(self.path("file"), fs::Permissions::from_mode(mode)).unwrap();
        }

        fn has_drifted(&self) -> bool {
            let mut has_drifted = false;
            let directory = self.directory();
            let mut learned = Learned::default();
            check(&directory, &self.sync.index, false, &mut learned, |_| {
                has_drifted = true;
                true
            })
            .unwrap();

            self.sync.index.set_all(&learned.confirmed).unwrap();
            self.sync.index.set_all(&learned.disproved).unwrap();

            has_drifted
        }
    }

    #[test]
    fn are_set_on_a_new_file() {
        for (executable, bits) in [(Yes, 0o111), (No, 0), (NotSpecified, 0)] {
            let mut place = Place::new();
            place.expect_sent("one", executable, true);
            // For an executable file, everyone who can read it under the test process's umask can run it.
            assert_eq!(place.mode() & 0o111, (place.mode() >> 2) & bits);
            assert!(!place.has_drifted());
        }
    }

    #[test]
    fn are_set_on_a_large_file() {
        let mut place = Place::new();
        let directory = place.directory();
        place
            .sync
            .start_file(&directory, whole(path("file"), 3))
            .unwrap();

        let content = Compressed::new(b"new");
        place.sync.add_to_file(&directory, &content).unwrap();

        let entry = Entry::File {
            content: ContentId::of(b"new"),
            executable: Yes,
        };
        let ended = place.end_file(entry).unwrap();

        assert_eq!(ended, []);
        assert_eq!(place.mode() & 0o100, 0o100);
    }

    #[test]
    fn change_without_the_content() {
        let mut place = Place::new();
        place.expect_sent("one", No, true);
        place.set_mode(0o640);

        let before = fs::metadata(place.path("file")).unwrap();
        place.expect_sent("one", Yes, false);
        assert_eq!(place.mode(), 0o750);

        place.expect_sent("one", No, false);
        assert_eq!(place.mode(), 0o640);

        let after = fs::metadata(place.path("file")).unwrap();
        assert_eq!(
            (after.ino(), after.modified().unwrap()),
            (before.ino(), before.modified().unwrap())
        );
    }

    #[test]
    fn stay_when_the_client_cannot_tell() {
        let mut place = Place::new();
        place.expect_sent("one", Yes, true);
        place.expect_sent("one", NotSpecified, false);
        assert_eq!(place.mode() & 0o100, 0o100);

        place.set_mode(0o600);
        assert!(!place.has_drifted());

        place.expect_sent("two", NotSpecified, true);
        assert_eq!(place.mode(), 0o600);
    }

    #[test]
    fn never_come_with_those_that_run_a_program_as_another_user() {
        let mut place = Place::new();
        place.expect_sent("one", No, true);

        for (content, has_content) in [("one", false), ("two", true)] {
            place.set_mode(0o6644);
            place.expect_sent(content, Yes, has_content);
            assert_eq!(place.mode(), 0o755);
            place.expect_sent(content, No, false);
        }
    }

    /// Permissions live on the inode, so `chmod` in place would also change hard links outside the sync.
    #[test]
    fn do_not_reach_another_name_of_the_file() {
        for is_ours in [true, false] {
            let mut place = Place::new();
            if is_ours {
                place.expect_sent("one", No, true);
            } else {
                place.write("file", "one");
                place.set_mode(0o644);
            }

            let outside = place.root.path().join("outside");
            fs::hard_link(place.path("file"), &outside).unwrap();

            // The client sends the content of a file that is new to Yonder.
            let (failed, _) = place.send("one", Yes, !is_ours);
            assert_eq!(failed.len(), 1);
            assert_eq!(failed[0].reason, FailureReason::NeedsNewFile);

            let inode = |path: PathBuf| fs::metadata(path).unwrap().ino();
            assert_eq!(inode(place.path("file")), inode(outside.clone()));
            assert!(!place.has_drifted());
            assert_eq!(place.sync.staging.directory.entries().unwrap().count(), 0);

            // Now that the path is owned, replacing it with a new staged file breaks the hard link safely.
            place.expect_sent("one", Yes, true);
            assert_eq!(place.mode(), 0o755);
            assert_eq!(fs::metadata(&outside).unwrap().mode() & 0o777, 0o644);
        }
    }

    /// An automatic flush also sends content for a returning forgotten file, and must not replace it only to
    /// change its executable bit.
    #[test]
    fn keep_a_file_that_comes_back_after_it_was_forgotten() {
        for mode in [0o644, 0] {
            let mut place = Place::new();
            place.expect_sent("one", No, true);

            // Backdate mtime so the check records the file's size and modification time.
            let file = fs::File::open(place.path("file")).unwrap();
            file.set_modified(std::time::UNIX_EPOCH).unwrap();
            assert!(!place.has_drifted());

            let outside = place.root.path().join("outside");
            fs::hard_link(place.path("file"), &outside).unwrap();
            place.set_mode(mode);
            assert_eq!(place.apply(&[Removal::Forget(path("file"))], &[]), []);

            let (failed, _) = place.send("one", Yes, true);
            assert_eq!(failed.len(), 1);
            assert_eq!(failed[0].reason, FailureReason::NeedsNewFile);

            let inode = |path: PathBuf| fs::metadata(path).unwrap().ino();
            assert_eq!(inode(place.path("file")), inode(outside));
        }
    }

    #[test]
    fn stay_open_in_a_directory_that_cannot_be_entered() {
        if rustix::process::geteuid().is_root() {
            // `root` can enter every directory.
            return;
        }

        let mut place = Place::with(&[("a", Directory), ("a/b", File("one"))]);
        let directory = place.path("a");
        let set_mode = |mode| fs::set_permissions(&directory, fs::Permissions::from_mode(mode));
        set_mode(0o600).unwrap();

        let mut changes = changes(&[], &[("a/b", File("one"))]);
        changes.puts[0].entry = Entry::File {
            content: ContentId::of(b"one"),
            executable: Yes,
        };
        changes.puts[0].source = ContentSource::InPlace;
        changes.contents = Compressed::new(&[]);

        let applied = place.sync.apply(&place.directory(), None, &[changes]);
        set_mode(0o700).unwrap();

        let failed = applied.unwrap().failed;
        assert_eq!(failed.len(), 1);
        assert!(matches!(failed[0].reason, FailureReason::Failed(_)));

        let record = place.sync.index.get(&path("a/b")).unwrap().unwrap();
        assert_eq!(record.entry.executable(), NotSpecified);
    }

    /// Yonder created the file without the executable bit, so someone else on the server must have set it.
    #[test]
    fn that_someone_set_are_named_when_the_client_learns_that_the_file_has_none() {
        let mut place = Place::new();
        place.expect_sent("one", NotSpecified, true);
        place.expect_sent("one", No, false);
        place.expect_sent("one", NotSpecified, false);

        place.set_mode(0o755);
        let sent = place.send("one", No, false);
        assert_eq!(sent, (Vec::new(), vec![path("file")]));
    }

    #[test]
    fn that_someone_set_are_named_when_a_new_file_takes_their_place() {
        for content in ["one", "two"] {
            let mut place = Place::new();
            place.expect_sent("one", NotSpecified, true);
            place.set_mode(0o755);
            fs::hard_link(place.path("file"), place.path("other")).unwrap();

            let sent = place.send(content, No, true);
            assert_eq!(sent, (Vec::new(), vec![path("file")]), "{content}");
            assert_eq!(place.mode() & 0o111, 0);
        }
    }

    #[test]
    fn that_someone_set_are_named_after_the_file_was_forgotten() {
        for content in ["one", "two"] {
            let mut place = Place::new();
            place.expect_sent("one", No, true);
            assert_eq!(place.apply(&[Removal::Forget(path("file"))], &[]), []);
            place.set_mode(0o755);

            let sent = place.send(content, No, true);
            assert_eq!(sent, (Vec::new(), vec![path("file")]), "{content}");
            assert_eq!(place.mode(), 0o644);
        }
    }

    /// The first attempt only reports `NeedsNewFile` without changing the file, so the overwrite is reported
    /// only once the replacement succeeds.
    #[test]
    fn that_stay_until_a_new_file_comes_are_named_only_then() {
        let mut place = Place::new();
        place.expect_sent("one", No, true);
        assert_eq!(place.apply(&[Removal::Forget(path("file"))], &[]), []);

        place.set_mode(0o755);
        fs::hard_link(place.path("file"), place.path("other")).unwrap();

        let (failed, overwritten) = place.send("one", No, true);
        assert_eq!(failed[0].reason, FailureReason::NeedsNewFile);
        assert_eq!(overwritten, []);

        let sent = place.send("one", No, true);
        assert_eq!(sent, (Vec::new(), vec![path("file")]));
    }

    /// Even when size and modification time look unchanged, replacing a hard-linked file must still report
    /// an edited file as overwritten.
    #[test]
    fn name_an_edit_when_only_a_new_file_can_have_them() {
        let mut place = Place::new();
        place.expect_sent("one", No, true);

        let set_time = |place: &Place| {
            let file = fs::File::options()
                .write(true)
                .open(place.path("file"))
                .unwrap();
            let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1);
            file.set_modified(old).unwrap();
        };
        set_time(&place);
        assert!(!place.has_drifted());

        fs::hard_link(place.path("file"), place.path("other")).unwrap();
        place.write("file", "two");
        set_time(&place);

        let sent = place.send("one", Yes, true);
        assert_eq!(sent, (Vec::new(), vec![path("file")]));
        assert_eq!(place.read("file"), "one");
    }

    /// The mode that someone set is the one that the client wants now, so nothing was undone.
    #[test]
    fn that_stay_are_not_named_as_restored() {
        for content in ["one", "two"] {
            let mut place = Place::new();
            place.expect_sent("one", No, true);

            place.set_mode(0o755);
            place.expect_sent(content, Yes, true);
            assert_eq!(place.mode(), 0o755);
        }
    }

    /// The content is unchanged, so updating the mode in place keeps the same inode and avoids triggering
    /// rebuilds.
    #[test]
    fn are_restored_without_a_new_file() {
        let mut place = Place::new();
        place.expect_sent("one", No, true);
        let before = fs::metadata(place.path("file")).unwrap().ino();

        place.set_mode(0o755);
        assert!(place.has_drifted());

        let sent = place.send("one", No, true);
        assert_eq!(sent, (Vec::new(), vec![path("file")]));
        assert_eq!(place.mode(), 0o644);
        assert_eq!(fs::metadata(place.path("file")).unwrap().ino(), before);
        assert_eq!(place.sync.staging.directory.entries().unwrap().count(), 0);
        assert!(!place.has_drifted());
    }

    #[test]
    fn are_set_on_a_file_that_someone_else_put_there() {
        let mut place = Place::new();
        place.write("file", "one");
        place.set_mode(0o644);

        place.expect_sent("one", Yes, true);
        assert_eq!(place.mode(), 0o755);
    }

    /// A mode-only update leaves external changes untouched so the next check detects them and the client
    /// restores the file.
    #[test]
    fn change_nothing_else_that_someone_did() {
        type Change = fn(&Place);
        let changes: [Change; 4] = [
            |place| place.write("file", "someone's"),
            |place| fs::remove_file(place.path("file")).unwrap(),
            |place| {
                fs::remove_file(place.path("file")).unwrap();
                fs::create_dir(place.path("file")).unwrap();
            },
            |place| {
                fs::remove_file(place.path("file")).unwrap();
                std::os::unix::fs::symlink("elsewhere", place.path("file")).unwrap();
            },
        ];

        for change in changes {
            for executable in [Yes, NotSpecified] {
                let mut place = Place::new();
                place.expect_sent("one", No, true);
                assert!(!place.has_drifted());

                change(&place);
                let found = |place: &Place| {
                    let found = fs::symlink_metadata(place.path("file")).ok()?;
                    Some((found.ino(), found.len(), found.modified().unwrap()))
                };
                let before = found(&place);

                place.expect_sent("one", executable, false);
                assert_eq!(found(&place), before);
                assert!(place.has_drifted());

                let sent = place.send("one", executable, true);
                assert_eq!(sent, (Vec::new(), vec![path("file")]));
                assert_eq!(place.read("file"), "one");
            }
        }
    }

    #[test]
    fn need_the_content_when_nobody_may_read_the_file() {
        if rustix::process::geteuid().is_root() {
            // `root` can read everything.
            return;
        }

        let mut place = Place::new();
        place.expect_sent("one", No, true);

        let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1);
        let file = fs::File::options()
            .write(true)
            .open(place.path("file"))
            .unwrap();
        file.set_modified(old).unwrap();
        assert!(!place.has_drifted());

        place.set_mode(0o000);
        let (failed, _) = place.send("one", Yes, false);
        assert_eq!(failed[0].reason, FailureReason::NeedsNewFile);

        assert_eq!(place.send("one", Yes, true).0, []);
        assert_eq!(place.mode() & 0o100, 0o100);
    }

    #[test]
    fn that_someone_changed_are_named_when_the_file_is_deleted() {
        for (mode, named) in [(0o755, vec![path("file")]), (0o600, Vec::new())] {
            let mut place = Place::new();
            place.expect_sent("one", No, true);
            place.set_mode(mode);

            let directory = place.directory();
            let removal = changes(&[remove("file")], &[]);
            let applied = place.sync.apply(&directory, None, &[removal]).unwrap();

            assert_eq!(applied.overwritten, named);
        }
    }
}
