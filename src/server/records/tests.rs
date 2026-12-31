use std::{
    fs,
    panic::{AssertUnwindSafe, catch_unwind},
};

use super::*;
use crate::{test_directory::TestDirectory, test_moments};

/// A data root, with the client to which it belongs.
struct Root {
    /// Windows deletes the directory only after these handles are closed, so they come first.
    records: Records,
    client: Id,
    directory: TestDirectory,
}

impl Root {
    fn new() -> Self {
        let directory = TestDirectory::new();
        fs::create_dir(directory.path().join(".yonder")).unwrap();
        Self {
            records: Records::open(directory.path()).unwrap(),
            client: Id::random(),
            directory,
        }
    }

    fn create(&self, key: &SyncKey) -> Result<(), CreationRefusal> {
        self.records
            .create(&self.client, key, None)
            .unwrap()
            .map(drop)
    }

    /// Overwrites the sync record directly to simulate an interrupted state.
    fn interrupt(&self, key: &SyncKey, state: RecordState) {
        self.records.write(key, state).unwrap();
    }

    fn state(&self, key: &SyncKey) -> Option<RecordState> {
        let syncs = self.records.list().unwrap();
        syncs
            .iter()
            .find(|sync| sync.key == *key)
            .map(|sync| sync.state)
    }

    /// Returns whether the sync's index can be opened.
    fn has_index(&self, key: &SyncKey) -> bool {
        self.records.open_sync(key).is_ok()
    }

    fn path(&self, path: &str) -> std::path::PathBuf {
        self.directory.path().join(path)
    }
}

fn key(name: &str) -> SyncKey {
    SyncKey {
        name: name.to_owned().try_into().unwrap(),
        id: Id::random(),
    }
}

mod create {
    use super::*;

    #[test]
    fn makes_a_directory_with_a_record() {
        let (root, key) = (Root::new(), key("my-project"));

        assert_eq!(root.create(&key), Ok(()));
        assert!(root.path("my-project").is_dir());
        assert_eq!(root.state(&key), Some(RecordState::Created));
        assert!(root.has_index(&key));
    }

    /// Replacing a missing index on re-create would hide that the index was lost.
    #[test]
    fn does_not_replace_a_lost_index() {
        let (root, key) = (Root::new(), key("my-project"));
        root.create(&key).unwrap();
        fs::remove_dir_all(root.path(".yonder/indexes")).unwrap();

        assert_eq!(root.create(&key), Ok(()));
        assert!(!root.has_index(&key));
    }

    #[test]
    fn makes_the_data_root_belong_to_the_first_client() {
        let root = Root::new();
        assert_eq!(root.records.client().unwrap(), None);

        root.create(&key("first")).unwrap();
        assert_eq!(root.records.client().unwrap(), Some(root.client.clone()));
        assert_eq!(fs::read(root.path(".yonder/format")).unwrap(), b"1");
    }

    /// Without this, another client could take the data root and delete its syncs as orphans.
    #[test]
    fn restores_a_lost_client_file_for_a_sync_that_exists() {
        let (root, key) = (Root::new(), key("my-project"));
        root.create(&key).unwrap();
        fs::remove_file(root.path(".yonder/client.json")).unwrap();

        root.create(&key).unwrap();
        assert_eq!(root.records.client().unwrap(), Some(root.client.clone()));
    }

    #[test]
    fn keeps_the_files_of_a_sync_that_exists() {
        let (root, key) = (Root::new(), key("my-project"));
        root.create(&key).unwrap();
        fs::write(root.path("my-project/file"), "").unwrap();

        assert_eq!(root.create(&key), Ok(()));
        assert!(root.path("my-project/file").exists());
    }

    #[test]
    fn replaces_a_directory_that_someone_deleted() {
        let (root, key) = (Root::new(), key("my-project"));
        root.create(&key).unwrap();
        fs::remove_dir(root.path("my-project")).unwrap();

        assert_eq!(root.create(&key), Ok(()));
        assert!(root.path("my-project").is_dir());
    }

    #[test]
    fn refuses_a_directory_that_yonder_did_not_create() {
        let (root, key) = (Root::new(), key("my-project"));
        fs::create_dir(root.path("my-project")).unwrap();

        assert_eq!(root.create(&key), Err(CreationRefusal::DirectoryExists));
        assert_eq!(root.state(&key), None);
    }

    #[test]
    fn refuses_a_file_in_the_place_of_the_directory() {
        let (root, key) = (Root::new(), key("my-project"));
        root.create(&key).unwrap();
        fs::remove_dir(root.path("my-project")).unwrap();
        fs::write(root.path("my-project"), "content").unwrap();

        assert_eq!(root.create(&key), Err(CreationRefusal::DirectoryExists));
        let content = fs::read_to_string(root.path("my-project")).unwrap();
        assert_eq!(content, "content");
    }

    #[cfg(unix)]
    #[test]
    fn refuses_a_link_in_the_place_of_the_directory() {
        let (root, key) = (Root::new(), key("my-project"));
        root.create(&key).unwrap();
        fs::rename(root.path("my-project"), root.path("moved")).unwrap();
        std::os::unix::fs::symlink("moved", root.path("my-project")).unwrap();

        assert_eq!(root.state(&key), Some(RecordState::Creating));
        assert_eq!(root.create(&key), Err(CreationRefusal::DirectoryExists));
    }

    #[test]
    fn refuses_the_name_of_another_sync() {
        let (root, first) = (Root::new(), key("my-project"));
        root.create(&first).unwrap();

        let refused = root.create(&key("my-project"));
        assert_eq!(refused, Err(CreationRefusal::NameTaken));
        assert_eq!(root.state(&first), Some(RecordState::Created));
    }
}

mod interrupted_creation {
    use super::*;

    #[test]
    fn continues_before_the_directory_exists() {
        let (root, key) = (Root::new(), key("my-project"));
        root.interrupt(&key, RecordState::Creating);

        assert_eq!(root.create(&key), Ok(()));
        assert!(root.path("my-project").is_dir());
        assert_eq!(root.state(&key), Some(RecordState::Created));
        assert!(root.has_index(&key));
    }

    #[test]
    fn continues_after_the_directory_exists() {
        let (root, key) = (Root::new(), key("my-project"));
        root.interrupt(&key, RecordState::Creating);
        fs::create_dir(root.path("my-project")).unwrap();

        assert_eq!(root.create(&key), Ok(()));
        assert_eq!(root.state(&key), Some(RecordState::Created));
    }

    #[test]
    fn refuses_a_directory_that_someone_else_has_filled() {
        let (root, key) = (Root::new(), key("my-project"));
        root.create(&key).unwrap();
        root.interrupt(&key, RecordState::Creating);
        fs::write(root.path("my-project/file"), "").unwrap();

        assert_eq!(root.create(&key), Err(CreationRefusal::DirectoryExists));
        assert_eq!(root.state(&key), None);

        for left in [".yonder/indexes", ".yonder/staging"] {
            assert_eq!(fs::read_dir(root.path(left)).unwrap().count(), 0);
        }
        assert!(root.path("my-project/file").exists());
    }

    #[test]
    fn ignores_a_record_that_was_not_completely_written() {
        let (root, key) = (Root::new(), key("my.project"));
        root.create(&key).unwrap();
        fs::write(root.path(".yonder/syncs/my.project.json.new"), "{").unwrap();

        assert_eq!(root.records.list().unwrap().len(), 1);
        assert_eq!(root.create(&key), Ok(()));
    }
}

mod index {
    use super::*;

    #[test]
    fn belongs_to_one_sync_only() {
        let (root, first) = (Root::new(), key("my-project"));
        root.create(&first).unwrap();

        let other = root.records.open_sync(&key("my-project"));
        // The other sync has not lost an index, because it does not exist.
        assert!(matches!(other, Err(IndexError::Io(_))));
    }
}

mod delete {
    use super::*;

    #[test]
    fn removes_the_directory_with_its_record() {
        let (root, key) = (Root::new(), key("my-project"));
        root.create(&key).unwrap();
        fs::write(root.path("my-project/file"), "").unwrap();

        root.records.delete(&key).unwrap();
        assert!(!root.path("my-project").exists());
        assert_eq!(root.state(&key), None);
    }

    #[test]
    fn leaves_a_sync_with_the_same_name_and_another_id() {
        let (root, other) = (Root::new(), key("my-project"));
        root.create(&other).unwrap();

        root.records.delete(&key("my-project")).unwrap();
        assert!(root.path("my-project").is_dir());
        assert_eq!(root.state(&other), Some(RecordState::Created));
    }

    #[test]
    fn leaves_a_directory_that_yonder_did_not_create() {
        let root = Root::new();
        fs::create_dir(root.path("my-project")).unwrap();

        root.records.delete(&key("my-project")).unwrap();
        assert!(root.path("my-project").is_dir());
    }

    /// The record stays when the directory cannot be deleted, so that the deletion can be repeated.
    #[test]
    fn continues_after_an_interruption() {
        let (root, key) = (Root::new(), key("my-project"));
        root.create(&key).unwrap();
        root.interrupt(&key, RecordState::Deleting);

        assert_eq!(root.create(&key), Err(CreationRefusal::NameTaken));

        root.records.delete(&key).unwrap();
        assert!(!root.path("my-project").exists());
        assert_eq!(root.state(&key), None);
    }

    #[test]
    fn continues_after_the_directory_is_gone() {
        let (root, key) = (Root::new(), key("my-project"));
        root.interrupt(&key, RecordState::Deleting);

        root.records.delete(&key).unwrap();
        assert_eq!(root.state(&key), None);
    }
}

#[test]
fn says_which_damaged_file_to_delete() {
    let root = Root::new();
    fs::write(root.path(".yonder/syncs/my-project.json"), "{").unwrap();

    let error = root.records.list().unwrap_err().to_string();
    let file = "`.yonder/syncs/my-project.json`";
    assert!(error.contains(file), "{error}");
    assert!(error.contains("delete that file"), "{error}");
}

#[test]
fn does_not_list_a_sync_as_created_when_its_directory_is_gone() {
    let (root, key) = (Root::new(), key("my-project"));
    root.create(&key).unwrap();
    fs::remove_dir(root.path("my-project")).unwrap();

    assert_eq!(root.state(&key), Some(RecordState::Creating));
}

/// The daemon tests cover a data root that is replaced as a whole.
#[cfg(unix)]
mod place {
    use super::*;

    #[test]
    fn is_lost_when_yonders_own_directory_is_replaced() {
        let root = Root::new();
        assert!(root.records.is_in_place());

        fs::rename(root.path(".yonder"), root.path("moved")).unwrap();
        fs::create_dir(root.path(".yonder")).unwrap();
        fs::rename(root.path("moved/syncs"), root.path(".yonder/syncs")).unwrap();

        assert!(!root.records.is_in_place());
    }

    #[test]
    fn is_lost_when_the_content_moves_to_a_new_data_root() {
        let place = TestDirectory::new();
        let path = place.path().join("root");
        fs::create_dir_all(path.join(".yonder")).unwrap();
        let records = Records::open(&path).unwrap();

        let old = place.path().join("old");
        fs::rename(&path, &old).unwrap();
        fs::create_dir(&path).unwrap();
        fs::rename(old.join(".yonder"), path.join(".yonder")).unwrap();

        assert!(!records.is_in_place());
    }
}

/// Tests of recovery when a previous connection ended before two staged files were moved into place.
mod unplaced {
    use super::*;
    use crate::{
        server::index::{Record, Unplaced},
        sync::{
            index::{ContentId, Entry},
            path::WirePath,
        },
    };

    fn path(path: &str) -> WirePath {
        path.to_owned().try_into().unwrap()
    }

    fn record(content: &[u8]) -> Record {
        Record::unread(Entry::file(ContentId::of(content)))
    }

    /// Creates a sync with two staged files (`new` and `replaced`) recorded as unplaced in its index.
    fn interrupted() -> (Root, SyncKey) {
        let (root, key) = (Root::new(), key("my-project"));
        root.create(&key).unwrap();
        let mut sync = root.records.open_sync(&key).unwrap();

        let mut unplaced = Vec::new();
        for (name, previous) in [("new", None), ("replaced", Some(record(b"old")))] {
            let entry = record(b"new").entry;
            let staged = sync.staging.add(&entry, b"new").unwrap().name;
            let path = path(name);
            unplaced.push(Unplaced {
                staged,
                path,
                previous,
            });
        }

        let changed = sync.index.change(|entries| {
            for one in &unplaced {
                entries.set(&one.path, Some(&record(b"new")))?;
            }
            entries.set_unplaced(&unplaced)
        });
        changed.unwrap();

        (root, key)
    }

    #[track_caller]
    fn expect_taken_back(root: &Root, key: &SyncKey) {
        let index = root.records.open_sync(key).unwrap().index;
        assert_eq!(index.get(&path("new")).unwrap(), None);
        assert_eq!(index.get(&path("replaced")).unwrap(), Some(record(b"old")));
        assert_eq!(staged(root, key).len(), 0);
    }

    /// Returns the paths of the staged files.
    fn staged(root: &Root, key: &SyncKey) -> Vec<PathBuf> {
        let staging = root.path(".yonder/staging").join(key.id.as_str());
        fs::read_dir(staging)
            .into_iter()
            .flatten()
            .map(|file| file.unwrap().path())
            .collect()
    }

    #[test]
    fn are_taken_back_before_the_first_staged_file_is_deleted() {
        let (root, key) = interrupted();

        let place = Path::new(key.id.as_str());
        let end = |_| panic!("the server ends here on purpose");
        test_moments::set(place, Some(Arc::new(end)));

        let repair = AssertUnwindSafe(|| root.records.empty_staging(&key.id));
        assert!(catch_unwind(repair).is_err());
        test_moments::set(place, None);

        assert_eq!(staged(&root, &key).len(), 1);
        expect_taken_back(&root, &key);
    }

    /// Where the server places a file by linking it, an interruption can leave the file under its staged name
    /// as well. The next flush adopts the file at the path, because its content matches.
    #[cfg(has_server)]
    #[test]
    fn stay_in_their_place_without_a_record_when_they_have_it_already() {
        let (root, key) = interrupted();
        let placed = root.path("my-project/new");
        fs::hard_link(&staged(&root, &key)[0], &placed).unwrap();

        expect_taken_back(&root, &key);
        assert_eq!(fs::read(&placed).unwrap(), b"new");
    }

    /// A staged file left behind after a failed placement can stay on disk without reverting later index
    /// changes.
    #[test]
    fn stay_as_they_are_after_a_later_change() {
        let (root, key) = interrupted();

        let index = ServerIndex::open(&root.records.private, &key.id).unwrap();
        index.set_all(&[(path("replaced"), None)]).unwrap();
        drop(index);

        let index = root.records.open_sync(&key).unwrap().index;
        assert_eq!(index.get(&path("replaced")).unwrap(), None);
    }

    /// The disk can be full when a connection opens the data root, and the user has to be able to delete a sync.
    #[test]
    fn are_taken_back_before_the_sync_is_used_when_the_connection_could_not() {
        let (root, key) = interrupted();

        // Hold the index open so `empty_all_staging` cannot repair it yet.
        let index = ServerIndex::open(&root.records.private, &key.id).unwrap();
        root.records.empty_all_staging().unwrap();
        drop(index);

        expect_taken_back(&root, &key);
    }

    /// Windows refuses to delete a file held open without delete-sharing permission.
    #[cfg(windows)]
    #[test]
    fn keep_the_sync_from_being_used_until_nothing_is_staged() {
        use std::os::windows::fs::OpenOptionsExt;

        let (root, key) = interrupted();

        let mut options = fs::OpenOptions::new();
        let file = options
            .read(true)
            .share_mode(1)
            .open(&staged(&root, &key)[1]);

        root.records.empty_all_staging().unwrap();
        assert!(!root.has_index(&key));

        drop(file.unwrap());
        expect_taken_back(&root, &key);
    }

    /// The server can exit before creating the new sync's index or partway through copying files from the
    /// base.
    #[test]
    fn are_taken_back_beside_what_is_left_of_a_copy() {
        for has_index in [true, false] {
            let (root, key) = interrupted();

            let new = super::key("new");
            if has_index {
                root.create(&new).unwrap();
            }
            root.interrupt(&new, RecordState::Creating);

            let staging = root.path(".yonder/staging").join(new.id.as_str());
            fs::create_dir_all(staging.join("copy/unit")).unwrap();
            fs::write(staging.join("copy/unit/file"), "").unwrap();
            fs::write(staging.join("list"), "").unwrap();

            root.records.empty_all_staging().unwrap();
            assert_eq!(staged(&root, &new).len(), 0, "{has_index}");
            assert_eq!(staged(&root, &key).len(), 0, "{has_index}");
            expect_taken_back(&root, &key);
        }
    }

    #[test]
    fn are_deleted_when_the_index_is_lost() {
        let (root, key) = interrupted();
        fs::remove_file(
            root.path(".yonder/indexes")
                .join(format!("{}.redb", key.id.as_str())),
        )
        .unwrap();

        root.records.empty_all_staging().unwrap();
        assert_eq!(staged(&root, &key).len(), 0);
    }
}
