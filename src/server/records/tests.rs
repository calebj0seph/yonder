use std::fs;

use super::*;
use crate::test_directory::TestDirectory;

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
        self.records.create(&self.client, key).unwrap()
    }

    /// Leaves the record that an interruption leaves.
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

    /// Whether the sync has an index that can be used.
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

    /// Nobody would find out that the index was lost.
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
    }

    /// Without this, another client could take the data root and delete its syncs as orphans.
    #[test]
    fn restores_a_lost_client_file_for_a_sync_that_exists() {
        let (root, key) = (Root::new(), key("my-project"));
        root.create(&key).unwrap();
        fs::remove_file(root.path(".yonder/client")).unwrap();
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
        let content = fs::read_to_string(root.path("my-project"));
        assert_eq!(content.unwrap(), "content");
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
        assert_eq!(root.create(&key), Err(CreationRefusal::BeingDeleted));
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
