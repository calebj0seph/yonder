use std::os::unix::fs::{PermissionsExt, symlink};

use super::*;
use crate::test_directory::TestDirectory;

/// Returns a directory that holds the home directory `user/home`.
fn directory_with_home() -> (TestDirectory, PathBuf) {
    let directory = TestDirectory::new();
    let home = directory.path().join("user/home");
    fs::create_dir_all(&home).unwrap();
    (directory, home)
}

fn set_mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

#[test]
fn creates_a_missing_root_for_its_user_only() {
    let (_directory, home) = directory_with_home();
    let root = home.join("syncs/yonder");
    prepare(&root, Some(&home)).unwrap();
    assert_eq!(fs::metadata(&root).unwrap().mode() & 0o7777, 0o700);
}

#[test]
fn follows_a_symlink_of_its_own_user() {
    let (_directory, home) = directory_with_home();
    let root = prepare(&home.join("yonder"), Some(&home)).unwrap();
    symlink("../home/yonder", home.join("link")).unwrap();

    let through_link = prepare(&home.join("link"), Some(&home)).unwrap();
    let inode = |directory: File| directory.metadata().unwrap().ino();
    assert_eq!(inode(through_link), inode(root));
}

#[test]
fn refuses_a_symlink_that_leads_to_itself() {
    let (_directory, home) = directory_with_home();
    symlink("link", home.join("link")).unwrap();

    let error = prepare(&home.join("link"), Some(&home)).unwrap_err();
    assert!(matches!(error, RootError::Io { .. }), "{error}");
}

#[test]
fn refuses_a_root_that_contains_the_home_directory() {
    let (directory, home) = directory_with_home();
    let link = directory.path().join("link");
    symlink(&home, &link).unwrap();
    let detour = home.join("yonder/..");

    for root in [home.as_path(), home.parent().unwrap(), &link, &detour] {
        let error = prepare(root, Some(&home)).unwrap_err();
        assert!(matches!(error, RootError::ContainsHome(_)), "{error}");
    }
}

#[test]
fn refuses_a_home_directory_that_cannot_be_resolved() {
    let (directory, home) = directory_with_home();
    let link = directory.path().join("link");
    symlink("link", &link).unwrap();

    let error = prepare(&home.join("yonder"), Some(&link)).unwrap_err();
    assert!(matches!(error, RootError::Home { .. }), "{error}");
}

#[test]
fn ignores_a_home_directory_that_does_not_exist() {
    let (directory, home) = directory_with_home();
    prepare(&home.join("yonder"), Some(&directory.path().join("absent"))).unwrap();
}

#[test]
fn refuses_a_root_that_its_owner_cannot_use() {
    let (_directory, home) = directory_with_home();
    let root = home.join("yonder");
    prepare(&root, Some(&home)).unwrap();

    // macOS cannot open an unreadable directory to inspect its mode.
    let unreadable = cfg!(target_os = "linux").then_some(0o300);
    for mode in unreadable.into_iter().chain([0o500, 0o600]) {
        set_mode(&root, mode);
        let message = prepare(&root, Some(&home)).unwrap_err().to_string();
        assert!(message.contains(&format!("mode {mode:04o}")), "{message}");
        assert!(message.contains("chmod 700"), "{message}");
    }
}

#[test]
fn refuses_a_root_that_other_users_can_access() {
    let (_directory, home) = directory_with_home();
    let root = home.join("yonder");
    prepare(&root, Some(&home)).unwrap();

    for mode in [0o750, 0o701] {
        set_mode(&root, mode);
        let error = prepare(&root, Some(&home)).unwrap_err();
        assert!(
            matches!(error, RootError::OpenToOthers { mode: found, .. } if found == mode),
            "{error}"
        );
    }
}

#[test]
fn refuses_a_link_in_a_directory_that_other_users_can_change() {
    let (directory, home) = directory_with_home();
    let private = home.join("private");
    prepare(&private, Some(&home)).unwrap();

    let shared = directory.path().join("shared");
    fs::create_dir(&shared).unwrap();
    set_mode(&shared, 0o777);
    symlink(&private, shared.join("yonder")).unwrap();

    // This symlink traverses `shared`, which appears in neither the input path nor the resolved target.
    symlink(shared.join("yonder"), home.join("link")).unwrap();

    for root in [shared.join("yonder"), home.join("link")] {
        let message = prepare(&root, Some(&home)).unwrap_err().to_string();
        assert!(message.contains("/shared`"), "{message}");
        assert!(message.contains("chmod go-w"), "{message}");
    }
}

// macOS sandboxing applies process-wide and would confine the other tests too.
#[cfg(target_os = "linux")]
#[test]
fn stays_with_the_checked_directory_when_another_takes_its_place() {
    let (_directory, home) = directory_with_home();
    let private = home.join("private");
    prepare(&private, Some(&home)).unwrap();
    fs::write(private.join("key"), "secret").unwrap();

    let path = home.join("yonder");
    let root = prepare(&path, Some(&home)).unwrap();

    let moved = home.join("moved");
    fs::rename(&path, &moved).unwrap();
    symlink(&private, &path).unwrap();

    // On Linux, the sandbox confines only the calling thread.
    std::thread::spawn(move || {
        crate::sandbox::confine(&root).unwrap();
        fs::write(moved.join("file"), "content").unwrap();
        let error = fs::read(private.join("key")).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    })
    .join()
    .unwrap();
}
