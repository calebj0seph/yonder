use std::{
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use super::*;
use crate::test_directory::TestDirectory;

fn registry() -> (TestDirectory, Registry) {
    let directory = TestDirectory::new();
    let registry = Registry::open(directory.path().join("syncs.json")).unwrap();
    (directory, registry)
}

fn add_sync(registry: &mut Registry) -> io::Result<()> {
    add_sync_called(registry, "my-project").map(drop)
}

fn add_sync_called(registry: &mut Registry, name: &str) -> io::Result<LocalKey> {
    let key = LocalKey {
        name: name.to_owned().try_into().unwrap(),
        id: Id::random(),
    };
    let sync = Sync {
        id: key.id.clone(),
        directory: LocalDirectory::find(&std::env::temp_dir()).unwrap(),
        servers: BTreeMap::from([("devbox".to_owned().try_into().unwrap(), Id::random())]),
        direction: Direction::ClientToServer,
        state: SyncState::Started,
        keeps_remote: false,
        has_seen_ignore_file: false,
        base: BTreeMap::new(),
        unseen: BTreeMap::new(),
    };

    registry.change(|content| drop(content.syncs.insert(key.name.clone(), sync)))?;
    Ok(key)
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
fn starts_with_its_format() {
    let (_directory, mut registry) = registry();
    add_sync(&mut registry).unwrap();
    let content = fs::read_to_string(&registry.path).unwrap();
    assert!(content.starts_with("{\n  \"format\": 1,"), "{content}");
}

/// A newer version can have changed everything apart from the number.
#[test]
fn does_not_replace_a_file_of_a_newer_version() {
    let (_directory, registry) = registry();
    let newer = r#"{"format": 2, "syncs": []}"#;
    fs::write(&registry.path, newer).unwrap();

    let opened = Registry::open(registry.path.clone());
    assert!(matches!(opened, Err(OpenError::TooNew(2))));
    assert_eq!(fs::read_to_string(&registry.path).unwrap(), newer);
}

#[test]
fn stays_the_same_when_the_disk_fails() {
    let (directory, mut registry) = registry();
    std::fs::remove_dir_all(directory.path()).unwrap();

    assert!(add_sync(&mut registry).is_err());
    assert!(registry.syncs().is_empty());
}

/// Without recording that the sync had a `.yonderignore`, the next daemon would copy previously ignored files
/// if the file went missing.
#[test]
fn stores_with_a_deletion_that_another_sync_has_an_ignore_file() {
    let (_directory, mut registry) = registry();
    let [kept, deleted] =
        ["kept", "deleted"].map(|name| add_sync_called(&mut registry, name).unwrap());

    let away = registry.path.with_extension("away");
    fs::rename(&registry.path, &away).unwrap();
    fs::create_dir_all(registry.path.join("in the way")).unwrap();
    registry.note_ignore_file(&kept).unwrap_err();

    fs::remove_dir_all(&registry.path).unwrap();
    fs::rename(&away, &registry.path).unwrap();

    registry
        .change(|content| drop(content.syncs.remove(&deleted.name)))
        .unwrap();

    let reopened = Registry::open(registry.path.clone()).unwrap();
    assert!(reopened.has_seen_ignore_file(&kept));
    assert_eq!(reopened.syncs().len(), 1);
}

/// If the registry file were lost during a write, the next daemon would generate a new client ID.
#[test]
fn stays_in_its_place_when_the_daemon_dies_during_a_change() {
    const PATH: &str = "YONDER_TEST_REGISTRY";

    if let Some(path) = std::env::var_os(PATH) {
        // Child process acting as the daemon, exiting on its own if the parent test stops.
        let mut registry = Registry::open(path.into()).unwrap();
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(20) {
            add_sync(&mut registry).unwrap();
        }
        return;
    }

    let (_directory, mut registry) = registry();
    add_sync(&mut registry).unwrap();

    let test = "daemon::registry::tests::stays_in_its_place_when_the_daemon_dies_during_a_change";
    for number in 0..30 {
        let before = fs::read(&registry.path).unwrap();
        let mut daemon = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test])
            .env(PATH, &registry.path)
            .stdout(Stdio::null())
            .spawn()
            .unwrap();

        while fs::read(&registry.path).is_ok_and(|now| now == before) {
            assert_eq!(daemon.try_wait().unwrap(), None, "it changed nothing");
            thread::sleep(Duration::from_millis(1));
        }

        thread::sleep(Duration::from_micros(200 * number));
        daemon.kill().unwrap();
        daemon.wait().unwrap();

        let reopened = Registry::open(registry.path.clone()).unwrap();
        assert_eq!(reopened.client(), registry.client());
    }
}

/// Bounds the list in case no command ever inspects the flush results.
#[test]
fn unseen_paths_have_a_limit() {
    let paths = |range: std::ops::Range<usize>| range.map(|number| format!("{number:06}"));

    let mut unseen = Unseen::default();
    unseen.add(paths(0..MAX_UNSEEN + 5));
    unseen.add(paths(0..1));

    let list = unseen.list();
    assert_eq!((list.paths.len(), list.count), (MAX_UNSEEN, MAX_UNSEEN + 5));

    // Simulate another flush recording a restored path after the command already fetched the list.
    unseen.add(paths(MAX_UNSEEN + 5..MAX_UNSEEN + 6));
    unseen.remove(&list);
    assert_eq!(unseen.list().count, 1);
}
