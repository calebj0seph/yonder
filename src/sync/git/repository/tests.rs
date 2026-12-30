use std::fs;

use super::*;
use crate::test_directory::{TestDirectory, link_directory};

#[test]
fn a_share_is_known_in_every_form() {
    let on_share = [
        r"\\server\share\repository",
        "//server/share/repository",
        r"/\server/share",
        r"\\\Server\Share\a",
        r"\\?\UNC\server\share\a",
        "//?/unc/server/share",
        r"\??\UNC\server\share",
    ];
    for path in on_share {
        assert_eq!(
            share(path.as_ref()).as_deref(),
            Some(r"server\share"),
            "{path}"
        );
    }

    for path in [r"\\?\GLOBALROOT\Device\Mup\server\share", r"\\.\pipe\name"] {
        assert!(share(path.as_ref()).is_some(), "{path}");
    }

    let local = [
        r"C:\repository",
        "C:/repository",
        r"\\?\C:\repository",
        r"\\?\Volume{0-1}\repository",
        r"..\repository",
        r"\repository",
        "",
    ];
    for path in local {
        assert_eq!(share(path.as_ref()), None, "{path}");
    }
}

#[cfg(windows)]
#[test]
fn a_share_is_opened_only_for_a_directory_on_it() {
    let refused = |path: &str, root: &str| leaves_machine(path.as_ref(), root.as_ref());
    let root = r"\\server\share\my-project";

    assert!(!refused(r"\\server\share\my-project", root));
    assert!(refused(r"\\server\other\repository", root));
    assert!(refused(r"\\other\share\repository", root));
    assert!(refused(r"\\server\share\repository", r"C:\my-project"));
}

#[cfg(windows)]
#[test]
fn a_link_to_another_volume_is_absolute() {
    for (target, expected) in [
        (r"UNC\server\share\a", r"\\?\UNC\server\share\a"),
        (r"Volume{0-1}\a", r"\\?\Volume{0-1}\a"),
        (r"C:\a", r"C:\a"),
        (r"..\volume\a", r"..\volume\a"),
        (r"volume\a", r"volume\a"),
        ("unc", "unc"),
    ] {
        assert_eq!(with_prefix(target.into()), Path::new(expected));
    }
}

#[test]
fn links_are_followed_by_ourselves() {
    let place = TestDirectory::new();
    let root = fs::canonicalize(place.path()).unwrap();
    fs::create_dir_all(root.join("one/two")).unwrap();
    link_directory(&root.join("one"), &root.join("link"));
    link_directory(&root.join("link"), &root.join("second"));

    let path = root.join("second/two/../two");
    let (resolved, _) = open(&path, Path::new("elsewhere")).unwrap();

    assert_eq!(fs::canonicalize(&resolved).unwrap(), root.join("one/two"));
    assert!(resolved.ends_with("one/two"), "{resolved:?}");
}

/// The synced directory can be deep in the working tree.
#[test]
fn a_way_up_through_many_directories_is_no_circle() {
    let place = TestDirectory::new();
    let top = fs::canonicalize(place.path()).unwrap();
    fs::write(top.join("file"), "").unwrap();

    let count = MAX_LINKS + 5;
    let root = top.join("d/".repeat(count));
    fs::create_dir_all(&root).unwrap();

    let (found, _) = open(&root.join("../".repeat(count)).join("file"), &root).unwrap();
    assert_eq!(found, top.join("file"));
}

#[test]
fn links_that_lead_in_a_circle_come_to_an_end() {
    let place = TestDirectory::new();
    let link = place.path().join("link");
    link_directory(&link, &link);

    assert!(open(&link, Path::new("elsewhere")).is_err());
}

/// Another user with write access to the directory could swap `.git` for a symlink to a network share
/// while we inspect it.
#[cfg(windows)]
#[test]
fn a_link_to_a_share_that_appears_at_any_moment_is_not_opened() {
    use std::{os::windows::fs::symlink_file, sync::atomic::AtomicBool, sync::atomic::Ordering};

    use winsafe::co::ERROR;

    let place = TestDirectory::new();
    let root = fs::canonicalize(place.path()).unwrap();
    let [current, new] = [".git", "new"].map(|name| root.join(name));
    let target = r"\\no-such-server.invalid\share\repository";
    if symlink_file(target, &new).is_err() {
        // Without Windows developer mode, only an administrator can create file symlinks.
        return;
    }

    fs::write(&current, "gitdir: repository").unwrap();

    let has_ended = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            // Both can fail while the other thread has the file open.
            while !has_ended.load(Ordering::Relaxed) {
                let _ = fs::rename(&new, &current);
                let _ = fs::write(&new, "gitdir: repository");
                let _ = fs::rename(&new, &current);
                let _ = symlink_file(target, &new);
            }
        });

        let mut counts = [0; 2];
        let started = std::time::Instant::now();
        let mut unexpected = None;
        while unexpected.is_none() && started.elapsed().as_secs() < 3 {
            match open(&current, &root) {
                Ok(_) => counts[0] += 1,
                Err(Refused::Share(_)) => counts[1] += 1,
                Err(Refused::Io(error)) => match error.raw_os_error().map(|code| code as u32) {
                    // Between renames, `.git` can briefly be absent.
                    Some(code) if code == ERROR::FILE_NOT_FOUND.raw() => {}
                    // The regular file replaced the symlink before we could read its target.
                    Some(code) if code == ERROR::NOT_A_REPARSE_POINT.raw() => {}
                    // Windows also returns `ACCESS_DENIED` for a deleted file that another handle still
                    // holds open.
                    Some(code) if code == ERROR::ACCESS_DENIED.raw() => {}
                    // Following the symlink would return `BAD_NETPATH`, because the server does not exist.
                    _ => unexpected = Some(error),
                },
            }
        }

        has_ended.store(true, Ordering::Relaxed);
        assert!(unexpected.is_none(), "{unexpected:?} after {counts:?}");
        assert!(counts.iter().all(|count| *count > 0), "{counts:?}");
    });
}
