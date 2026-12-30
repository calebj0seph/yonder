//! Integration tests of the directory watcher against real directories. Most checks write a sentinel file
//! and wait for its event instead of sleeping for a fixed time, though on macOS earlier events can still
//! arrive afterwards.

use std::{
    cell::Cell,
    fs,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use tokio_util::sync::CancellationToken;

use super::*;
use crate::sync::scan::tests::scan_directory;
use crate::{
    sync::scan::{Reads, Threads},
    test_directory::{TestDirectory, link_directory},
};

/// Upper bound so a missing watch event fails the test.
const LIMIT: Duration = Duration::from_secs(20);

/// Watched directory containing `file`, `directory/file` and a link to an outside directory.
struct Place {
    directory: TestDirectory,
    notices: mpsc::Receiver<Notice>,
    _watcher: Watcher,
    last_count: Cell<usize>,
}

impl Place {
    fn new() -> Self {
        let directory = TestDirectory::new();
        let root = directory.path().join("my-project");
        fs::create_dir_all(root.join("directory")).unwrap();
        fs::write(root.join("file"), "old").unwrap();
        fs::write(root.join("directory/file"), "old").unwrap();

        let outside = directory.path().join("outside");
        fs::create_dir(&outside).unwrap();
        link_directory(&outside, &root.join("link"));

        let (report, notices) = mpsc::channel();
        let on_notice = Box::new(move |notice| {
            let _ = report.send(notice);
        });
        let watcher = watch_with_notify()(&root, on_notice).unwrap();

        let place = Self {
            directory,
            notices,
            _watcher: watcher,
            last_count: Cell::default(),
        };

        if cfg!(target_os = "macos") {
            // macOS can still deliver events from creating the test directory.
            thread::sleep(Duration::from_secs(2));
            place.changes();
        }

        place
    }

    fn root(&self) -> PathBuf {
        self.directory.path().join("my-project")
    }

    /// Returns paths reported so far, ignoring directory modification events that Windows emits when a
    /// directory is inspected.
    #[track_caller]
    fn changes(&self) -> Vec<String> {
        // Use a fresh filename each time because rewriting an identical file might not trigger an event.
        let count = self.last_count.get();
        self.last_count.set(count + 1);
        let last = format!("last-{count}");
        fs::write(self.root().join(&last), "").unwrap();

        let mut changes = Vec::new();
        loop {
            let notice = self.notices.recv_timeout(LIMIT).unwrap();
            let Notice::Change(Change { path, kind }) = notice else {
                panic!("{notice:?}");
            };

            let is_directory = self.root().join(&path).is_dir();
            let path = path.to_str().unwrap().replace('\\', "/");
            if path == last {
                return changes;
            }

            // Ignore sentinel files from earlier calls whose events arrive late.
            if !path.starts_with("last-") && !(is_directory && kind == ChangeKind::Modified) {
                changes.push(path);
            }
        }
    }

    /// Asserts that at least one change event was reported for each path in `paths`.
    #[track_caller]
    fn expect_changes(&self, paths: &[&str]) {
        let started = Instant::now();
        let mut changes = self.changes();
        let has = |changes: &[String], path: &str| changes.iter().any(|one| one == path);

        // macOS events are not strictly ordered, so seeing the sentinel file does not mean earlier events
        // have arrived.
        while cfg!(target_os = "macos")
            && !paths.iter().all(|path| has(&changes, path))
            && started.elapsed() < LIMIT
        {
            changes.extend(self.changes());
        }

        for path in paths {
            assert!(has(&changes, path), "{path}: {changes:?}");
        }
    }

    /// Asserts that no change events were reported.
    #[track_caller]
    fn expect_no_changes(&self) {
        let mut changes = self.changes();
        if cfg!(target_os = "macos") {
            // On macOS, an event can still arrive after the sentinel file's event.
            thread::sleep(Duration::from_secs(2));
            changes.extend(self.changes());
        }

        assert_eq!(changes, [""; 0]);
    }

    /// Asserts that a newly created or moved directory is watched. Linux adds the watch asynchronously, so
    /// the first few writes can be missed.
    #[track_caller]
    fn expect_watched(&self, directory: &str) {
        let prefix = format!("{directory}/later-");
        let is_reported = (0..1000).any(|number| {
            fs::write(self.root().join(format!("{prefix}{number}")), "new").unwrap();
            // On macOS, an event for an earlier write may only arrive on a later iteration.
            self.changes().iter().any(|path| path.starts_with(&prefix))
        });
        assert!(is_reported, "{directory} is not watched");
    }

    /// Asserts that the watcher reports `Notice::Ended` after the root disappears.
    #[track_caller]
    fn expect_end(&self) {
        loop {
            match self.notices.recv_timeout(LIMIT).unwrap() {
                Notice::Ended(_) => break,
                Notice::Change(_) => {}
                notice => panic!("{notice:?}"),
            }
        }
    }
}

mod reports {
    use super::*;

    #[test]
    fn an_edit() {
        let place = Place::new();
        fs::write(place.root().join("directory/file"), "new").unwrap();
        place.expect_changes(&["directory/file"]);
    }

    #[test]
    fn a_new_directory_with_files_in_it() {
        let place = Place::new();
        fs::create_dir_all(place.root().join("new/deep")).unwrap();
        fs::write(place.root().join("new/deep/file"), "new").unwrap();

        // Files created immediately can precede Linux's new watch, and the next scan will pick them up.
        place.expect_changes(&["new"]);
        place.expect_watched("new/deep");
    }

    #[test]
    fn a_rename() {
        let place = Place::new();
        fs::rename(place.root().join("directory"), place.root().join("new")).unwrap();
        place.expect_changes(&["directory", "new"]);
        place.expect_watched("new");
    }

    #[test]
    fn a_deletion() {
        let place = Place::new();
        fs::remove_file(place.root().join("directory/file")).unwrap();
        place.expect_changes(&["directory/file"]);
    }

    /// Most editors save files this way, by renaming a new file over the existing one.
    #[test]
    fn a_file_that_replaces_another() {
        let place = Place::new();
        let new = place.directory.path().join("new");
        fs::write(&new, "new").unwrap();
        fs::rename(new, place.root().join("file")).unwrap();
        place.expect_changes(&["file"]);
    }

    /// A program can write to a file through a memory mapping, in which case only closing the file is
    /// reported.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_file_that_was_open_for_writing() {
        let place = Place::new();
        let mut options = fs::File::options();
        drop(options.write(true).open(place.root().join("file")).unwrap());
        place.expect_changes(&["file"]);
    }

    /// Looking at the directory now on disk cannot show whether the replaced file mattered, so the removal
    /// must be reported.
    #[test]
    fn a_file_that_a_directory_replaces_at_once() {
        let place = Place::new();
        fs::remove_file(place.root().join("file")).unwrap();
        fs::create_dir(place.root().join("file")).unwrap();

        let first = loop {
            match place.notices.recv_timeout(LIMIT).unwrap() {
                Notice::Change(change) if change.path.as_os_str() == "file" => {
                    // macOS combines both changes, and `notify` puts the removal last.
                    if change.kind == ChangeKind::Removed || !cfg!(target_os = "macos") {
                        break change.kind;
                    }
                }
                _ => {}
            }
        };

        assert_eq!(first, ChangeKind::Removed);
    }

    #[cfg(unix)]
    #[test]
    fn a_file_that_can_be_read_again() {
        use std::os::unix::fs::PermissionsExt;

        let place = Place::new();
        let readable = fs::Permissions::from_mode(0o600);
        fs::set_permissions(place.root().join("file"), readable).unwrap();
        place.expect_changes(&["file"]);
    }

    #[test]
    fn nothing_behind_a_link() {
        let place = Place::new();
        fs::write(place.directory.path().join("outside/file"), "new").unwrap();
        place.expect_no_changes();
    }

    /// Otherwise scanning for a flush would trigger another automatic flush.
    #[test]
    fn nothing_about_a_scan() {
        let place = Place::new();
        let cache = place.directory.path().join("cache");
        for threads in [Threads::One, Threads::Many] {
            let stop = CancellationToken::new();
            scan_directory(&place.root(), &cache, Reads::All, threads, &stop).unwrap();
        }

        place.expect_no_changes();
    }

    #[test]
    fn the_end_when_the_root_is_deleted() {
        let place = Place::new();
        fs::remove_dir_all(place.root()).unwrap();
        place.expect_end();
    }

    /// Windows does not report renaming the watched root, so the next flush detects it there.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_end_when_the_root_is_renamed() {
        let place = Place::new();
        fs::rename(place.root(), place.directory.path().join("renamed")).unwrap();
        place.expect_end();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_directory_that_it_cannot_watch() {
        use std::os::unix::fs::PermissionsExt;

        // `root` can read everything.
        if rustix::process::geteuid().is_root() {
            return;
        }

        let place = Place::new();
        let secret = place.directory.path().join("secret");
        fs::create_dir(&secret).unwrap();
        fs::set_permissions(&secret, fs::Permissions::from_mode(0o300)).unwrap();

        let moved = place.root().join("secret");
        fs::rename(&secret, &moved).unwrap();

        let mut notices = place.notices.iter();
        assert!(notices.any(|notice| matches!(notice, Notice::Incomplete)));

        fs::set_permissions(&moved, fs::Permissions::from_mode(0o700)).unwrap();
    }
}

/// Otherwise `yonder sync stop` would keep holding the directory open.
#[test]
fn the_directory_above_can_be_renamed_after_the_end() {
    let directory = TestDirectory::new();
    let above = directory.path().join("above");
    let root = above.join("my-project");
    fs::create_dir_all(&root).unwrap();

    // Repeat because a single pass could succeed by timing luck.
    for _ in 0..20 {
        let watcher = watch_with_notify()(&root, Box::new(|_| {})).unwrap();
        let renamed = directory.path().join("renamed");

        if cfg!(windows) {
            fs::rename(&above, &renamed).unwrap_err();
        }

        drop(watcher);
        fs::rename(&above, &renamed).unwrap();
        fs::rename(&renamed, &above).unwrap();
    }
}

#[test]
fn a_directory_that_does_not_exist_cannot_be_watched() {
    let directory = TestDirectory::new();
    let missing = directory.path().join("missing");
    let error = watch_with_notify()(&missing, Box::new(|_| {})).err();
    assert_eq!(error, Some(WatchError::RootGone));
}

#[cfg(windows)]
#[test]
fn a_network_drive_is_not_watched() {
    for (root, is_on_network) in [
        (r"\\?\UNC\files\share\my-project", true),
        (r"\\wsl$\Ubuntu\home\my-project", true),
        (r"\\?\C:\my-project", false),
    ] {
        assert_eq!(
            notify::is_on_network(root.as_ref()),
            is_on_network,
            "{root}"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_local_directory_is_watched() {
    assert!(!notify::is_on_network(&std::env::temp_dir()));
}
