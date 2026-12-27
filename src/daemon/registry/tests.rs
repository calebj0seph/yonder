use super::*;
use crate::test_directory::TestDirectory;

fn registry() -> (TestDirectory, Registry) {
    let directory = TestDirectory::new();
    let registry = Registry::open(directory.path().join("syncs.json")).unwrap();
    (directory, registry)
}

fn add_sync(registry: &mut Registry) -> io::Result<()> {
    let sync = Sync {
        id: Id::random(),
        directory: LocalDirectory::find(&std::env::temp_dir()).unwrap(),
        servers: BTreeSet::from(["devbox".to_owned().try_into().unwrap()]),
        direction: Direction::ClientToServer,
        state: SyncState::Started,
    };
    registry.change(|syncs| {
        syncs.insert("my-project".to_owned().try_into().unwrap(), sync);
    })
}

#[test]
fn keeps_its_content_after_a_restart() {
    let (_directory, mut registry) = registry();
    add_sync(&mut registry).unwrap();
    let reopened = Registry::open(registry.path.clone()).unwrap();
    assert_eq!(reopened.syncs(), registry.syncs());
    assert_eq!(reopened.client(), registry.client());
}

#[test]
fn does_not_replace_a_damaged_file() {
    let (_directory, registry) = registry();
    fs::write(&registry.path, "{").unwrap();
    assert!(Registry::open(registry.path.clone()).is_err());
    assert_eq!(fs::read_to_string(&registry.path).unwrap(), "{");
}

#[test]
fn stays_the_same_when_the_disk_fails() {
    let (directory, mut registry) = registry();
    std::fs::remove_dir_all(directory.path()).unwrap();
    assert!(add_sync(&mut registry).is_err());
    assert!(registry.syncs().is_empty());
}
