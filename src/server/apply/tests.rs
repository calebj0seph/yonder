use std::{fs, path::PathBuf, sync::Arc};

use tokio::sync::Semaphore;

use super::*;
use crate::test_directory::TestDirectory;
use crate::{
    protocol::{
        change::{Changes, Put},
        content::Compressed,
        message::{SyncKey, Transfer},
        recipe::MAX_CHUNKS,
    },
    server::{
        check::{Learned, check},
        open_sync::{LargeFile, OpenSync},
        records::Records,
    },
    sync::{
        id::Id,
        index::{ContentId, Index},
    },
};

/// A server's copy of the sync `my-project`.
pub struct Place {
    /// Windows deletes the directory only after these handles are closed, so they come first.
    pub sync: OpenSync,
    records: Records,
    pub recipe_room: Arc<Semaphore>,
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

impl Place {
    pub fn new() -> Self {
        let root = TestDirectory::new();
        fs::create_dir(root.path().join(".yonder")).unwrap();
        let records = Records::open(root.path()).unwrap();
        let key = SyncKey {
            name: "my-project".to_owned().try_into().unwrap(),
            id: Id::random(),
        };
        records.create(&Id::random(), &key).unwrap().unwrap();
        Self {
            sync: records.open_sync(&key).unwrap(),
            records,
            recipe_room: Arc::new(Semaphore::new(MAX_CHUNKS)),
            root,
        }
    }

    /// Returns a place in which Yonder has put these files.
    pub fn with(new: &[(&str, Wanted<'_>)]) -> Self {
        let mut place = Self::new();
        place.put(new);
        place
    }

    pub fn path(&self, path: &str) -> PathBuf {
        self.root.path().join("my-project").join(path)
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

    /// Makes changes, and returns the paths that failed.
    fn apply(&mut self, removals: &[Removal], new: &[(&str, Wanted<'_>)]) -> Vec<FailedPath> {
        let applied = self
            .sync
            .apply(&self.directory(), &changes(removals, new), &mut Vec::new());
        let applied = applied.unwrap();
        self.sync.index.set_all(&applied.corrections).unwrap();
        applied.failed
    }

    /// Checks that only this path failed because something is in the way.
    #[track_caller]
    fn expect_blocked(&mut self, removals: &[Removal], new: &[(&str, Wanted<'_>)], blocked: &str) {
        let failed = self.apply(removals, new);
        let [FailedPath { path, reason }] = failed.as_slice() else {
            panic!("{failed:?}");
        };
        assert_eq!(path.as_str(), blocked);
        assert!(matches!(reason, FailureReason::Blocked(_)), "{reason:?}");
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
    let puts = new.iter().map(|(name, new)| {
        let (entry, content) = match new {
            File(content) => (Entry::file(ContentId::of(content.as_bytes())), *content),
            #[cfg(has_server)]
            Wanted::Link(target) => (Entry::Symlink(ContentId::of(target.as_bytes())), *target),
            Directory => (Entry::Directory, ""),
        };
        contents.extend_from_slice(content.as_bytes());
        Put {
            path: path(name),
            entry,
            length: content.len() as u32,
        }
    });
    Changes {
        puts: puts.collect(),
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

    /// The path is the user's if someone puts a file there later.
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

    /// A pattern left them out for a while.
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
        assert!(reason.0.contains("changed it"), "{reason:?}");
        assert_eq!(place.read("file"), "someone's");
    }

    #[test]
    fn can_become_a_directory_after_they_were_forgotten() {
        let mut place = forgotten();
        place.put(&[("file", Directory), ("file/nested", File("new"))]);
        assert_eq!(place.read("file/nested"), "new");
        assert_eq!(place.indexed(), ["file", "file/nested"]);

        // An edit stays.
        let mut place = forgotten();
        place.write("file", "someone's");
        let failed = place.apply(&[], &[("file", Directory), ("file/nested", File("new"))]);
        assert!(
            matches!(failed[0].reason, FailureReason::Blocked(_)),
            "{failed:?}"
        );
        assert_eq!(place.read("file"), "someone's");
    }

    /// Yonder has deleted it, so a file that comes later is someone's.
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

    /// The file has gone on the client, and Yonder does not delete a forgotten file because of that.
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

    /// An editor can keep the size, the time and the inode.
    #[test]
    fn are_someones_when_only_their_content_changed_after_they_were_forgotten() {
        for new in ["another", "longer than the old one"] {
            let mut place = Place::with(&[("file", File("content"))]);
            let set_time = |place: &Place| {
                let file = fs::File::options().write(true).open(place.path("file"));
                file.unwrap().set_modified(std::time::UNIX_EPOCH).unwrap();
            };
            set_time(&place);
            // The record gets the size and the time from a check.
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
            let (directory, room) = (place.directory(), Arc::clone(&place.recipe_room));
            let large = place
                .sync
                .start_file(&directory, path("file"), 99, Transfer::Whole, &room);
            let failed = large.unwrap().failed;
            assert!(matches!(failed[0].reason, FailureReason::Blocked(_)));
            assert_eq!(place.read("file"), "someone");
        }
    }

    /// Someone can put a file there later that happens to have the old content.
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
        let before = fs::metadata(place.path("file")).unwrap();
        place.put(&[("file", File("content"))]);
        let after = fs::metadata(place.path("file")).unwrap();
        assert_eq!(after.created().unwrap(), before.created().unwrap());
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

    /// Another program can make a file after the check.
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

    /// The names are one file in the file system of Windows, which the check does not see.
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
            .apply(&place.directory(), &changes, &mut Vec::new())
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
        too_short.puts[0].length += 1;
        let mut too_long = changes(&[], &[file]);
        too_long.puts[0].length -= 1;
        for changes in [
            changes(&[], &[file, ("a", File("new"))]),
            changes(&[], &[file, file]),
            changes(&["a", "b"].map(remove), &[]),
            too_short,
            too_long,
        ] {
            assert!(
                place
                    .sync
                    .apply(&place.directory(), &changes, &mut Vec::new())
                    .is_err()
            );
            assert_eq!(place.read("b"), "old");
        }
    }
}

/// The client tells the user that these are gone.
#[test]
fn only_what_is_replaced_counts_as_overwritten() {
    let mut place = Place::with(&[("kept", File("ours")), ("replaced", File("ours"))]);
    fs::remove_file(place.path("kept")).unwrap();
    fs::create_dir(place.path("kept")).unwrap();
    place.write("kept/file", "someone's");
    place.write("replaced", "someone's");
    let changes = changes(&[], &[("kept", File("new")), ("replaced", File("new"))]);
    let mut overwritten = Vec::new();
    let applied = place
        .sync
        .apply(&place.directory(), &changes, &mut overwritten);
    assert_eq!(applied.unwrap().failed[0].path, path("kept"));
    assert_eq!(overwritten, [path("replaced")]);
}

mod large_files {
    use super::{Transfer::Whole, *};

    #[test]
    fn are_blocked_before_they_are_sent() {
        let mut place = Place::with(&[("ours", File("old"))]);
        place.write("same-size", "someone's");
        place.write("other-size", "file");
        fs::create_dir(place.path("directory")).unwrap();
        let directory = place.directory();
        let is_blocked = |name: &str, place: &mut Place| {
            let started =
                place
                    .sync
                    .start_file(&directory, path(name), 9, Whole, &place.recipe_room);
            let failed = started.unwrap().failed;
            let is_accepted = matches!(place.sync.incoming, LargeFile::Whole(_));
            assert_eq!(is_accepted, failed.is_empty());
            !failed.is_empty()
        };
        assert!(is_blocked("other-size", &mut place));
        assert!(is_blocked("directory", &mut place));
        assert!(!is_blocked("same-size", &mut place));
        assert!(!is_blocked("new", &mut place));
        assert!(!is_blocked("ours", &mut place));
    }

    /// The client can have sent them before it learns that the file is blocked.
    #[test]
    fn that_are_blocked_can_still_arrive() {
        let mut place = Place::new();
        place.write("file", "someone's");
        let directory = place.directory();
        let started = place
            .sync
            .start_file(&directory, path("file"), 3, Whole, &place.recipe_room)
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
        assert_eq!(
            place
                .sync
                .end_file(&directory, entry, &mut Vec::new())
                .unwrap()
                .failed,
            []
        );
        assert_eq!(place.read("file"), "someone's");
        assert_eq!(place.indexed(), [""; 0]);
        assert!(
            place
                .sync
                .end_file(&directory, entry, &mut Vec::new())
                .is_err()
        );
    }

    #[test]
    fn are_given_up_when_another_one_starts() {
        let mut place = Place::new();
        let directory = place.directory();
        for content in ["first", "last"] {
            let started = place.sync.start_file(
                &directory,
                path("file"),
                content.len() as u64,
                Whole,
                &place.recipe_room,
            );
            assert_eq!(started.unwrap().failed, []);
            place
                .sync
                .add_to_file(&directory, &Compressed::new(content.as_bytes()))
                .unwrap();
        }
        let entry = Entry::file(ContentId::of(b"last"));
        assert_eq!(
            place
                .sync
                .end_file(&directory, entry, &mut Vec::new())
                .unwrap()
                .failed,
            []
        );
        assert_eq!(place.read("file"), "last");
        assert_eq!(place.sync.staging.directory.entries().unwrap().count(), 0);
    }

    #[test]
    fn with_other_content_leave_the_old_file() {
        let mut place = Place::with(&[("file", File("old"))]);
        let directory = place.directory();
        place
            .sync
            .start_file(&directory, path("file"), 3, Whole, &place.recipe_room)
            .unwrap();
        place
            .sync
            .add_to_file(&directory, &Compressed::new(b"new"))
            .unwrap();
        let entry = Entry::file(ContentId::of(b"other"));
        let failed = place
            .sync
            .end_file(&directory, entry, &mut Vec::new())
            .unwrap()
            .failed;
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
    fn a_link_that_linux_does_not_accept_fails_alone() {
        let mut place = Place::new();
        let failed = place.apply(&[], &[("bad", Link("")), ("good", Link("a"))]);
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
