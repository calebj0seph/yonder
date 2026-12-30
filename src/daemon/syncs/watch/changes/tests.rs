use std::fs;

use tokio_util::sync::CancellationToken;

use super::*;
use crate::sync::scan::tests::scan_directory;
use crate::{
    sync::scan::{Reads, Threads},
    test_directory::TestDirectory,
};

/// A watched directory with a `.yonderignore`, and with `source/file` and `target/file`.
struct Place {
    directory: TestDirectory,
    changes: Changes,
    needed: mpsc::UnboundedReceiver<Need>,
}

impl Place {
    fn new(patterns: &str) -> Self {
        let (needs, needed) = mpsc::unbounded_channel();
        let place = Self {
            needed,
            directory: TestDirectory::new(),
            changes: Changes::default(),
        };

        for directory in ["source", "target"] {
            fs::create_dir_all(place.root().join(directory)).unwrap();
            fs::write(place.root().join(directory).join("file"), "content").unwrap();
        }

        fs::write(place.root().join(IGNORE_FILE), patterns).unwrap();
        place.changes.start(&place.root(), needs, Box::new(|| {}));
        place
    }

    /// Like [`new`](Self::new), with an initial scan completed.
    fn scanned(patterns: &str) -> Self {
        let place = Self::new(patterns);
        let start = place.changes.start_scan();
        place.changes.finish_scan(&start, &place.scan());
        place
    }

    fn root(&self) -> PathBuf {
        self.directory.path().join("my-project")
    }

    fn scan(&self) -> Scan {
        let cache = self.directory.path().join("cache");
        let stop = CancellationToken::new();
        let scan = scan_directory(&self.root(), &cache, Reads::Changed, Threads::One, &stop);
        scan.unwrap()
    }

    /// Reports a change, and returns whether it counts.
    fn counts(&self, path: &str, kind: ChangeKind) -> bool {
        let before = *self.changes.subscribe().borrow();
        let path = path.into();
        self.changes.report(Notice::Change(Change { path, kind }));
        *self.changes.subscribe().borrow() > before
    }
}

mod patterns {
    use super::*;

    #[test]
    fn hide_what_they_leave_out() {
        let place = Place::scanned("target/\n*.log\n");
        for path in ["target/file", "target/new/file", "source/a.log"] {
            for kind in [
                ChangeKind::Modified,
                ChangeKind::Appeared,
                ChangeKind::Removed,
            ] {
                assert!(!place.counts(path, kind), "{path} {kind:?}");
            }
        }

        for path in ["source/file", "source/new", "new/target-file"] {
            assert!(place.counts(path, ChangeKind::Modified), "{path}");
        }
    }

    #[test]
    fn hide_the_removal_of_a_name_with_another_form_of_an_accent() {
        let place = Place::scanned("caf\u{e9}\n");
        assert!(!place.counts("cafe\u{301}", ChangeKind::Removed));
        assert!(place.counts("cafe", ChangeKind::Removed));
    }

    /// Windows also reports the directory itself whenever anything inside it changes.
    #[test]
    fn hide_a_directory_only_while_it_is_one() {
        let place = Place::scanned("target/\n");
        assert!(!place.counts("target", ChangeKind::Modified));
        assert!(!place.counts("target", ChangeKind::Appeared));
        // Could have been either a tracked file or an ignored directory.
        assert!(place.counts("target", ChangeKind::Removed));

        fs::remove_dir_all(place.root().join("target")).unwrap();
        // Cannot tell on disk whether the path was a file or an ignored directory.
        assert!(place.counts("target", ChangeKind::Appeared));
        assert!(!place.counts("target", ChangeKind::NewDirectory));

        fs::write(place.root().join("target"), "a file").unwrap();
        assert!(place.counts("target", ChangeKind::Modified));
    }

    #[test]
    fn hide_no_directory_whose_content_they_allow() {
        let place = Place::scanned("*\n!*/\n!*.rs\n");
        assert!(place.counts("new", ChangeKind::NewDirectory));
        assert!(place.counts("source/main.rs", ChangeKind::Appeared));
        assert!(!place.counts("source/file", ChangeKind::Modified));
    }

    #[test]
    fn are_not_used_before_the_first_scan() {
        let place = Place::new("target/\n");
        assert!(place.counts("target/file", ChangeKind::Modified));
    }

    /// The next change can be at a path that only the old patterns leave out.
    #[test]
    fn are_not_used_after_they_changed() {
        let spellings: &[&str] = if cfg!(windows) {
            &[".yonderignore", ".YonderIgnore", "YONDER~1"]
        } else {
            &[".yonderignore"]
        };

        for spelling in spellings {
            let place = Place::scanned("target/\n");
            assert!(place.counts(spelling, ChangeKind::Modified), "{spelling}");
            assert!(place.counts("target/file", ChangeKind::Modified));
        }
    }

    #[test]
    fn of_a_scan_are_not_used_when_they_changed_meanwhile() {
        let place = Place::new("target/\n");
        let start = place.changes.start_scan();
        let scanned = place.scan();

        place.counts(IGNORE_FILE, ChangeKind::Modified);
        place.changes.finish_scan(&start, &scanned);
        assert!(place.counts("target/file", ChangeKind::Modified));
    }

    #[test]
    fn are_not_used_after_lost_reports() {
        let place = Place::scanned("target/\n");
        place.changes.report(Notice::Lost);
        assert!(place.counts("target/file", ChangeKind::Modified));
    }

    #[test]
    fn of_another_directory_further_down_do_not_count() {
        let place = Place::scanned("target/\n");
        assert!(place.counts("source/.yonderignore", ChangeKind::Modified));
        assert!(!place.counts("target/file", ChangeKind::Modified));
    }

    #[cfg(windows)]
    #[test]
    fn do_not_hide_a_path_with_a_short_name() {
        let place = Place::scanned("*~1\ntarget/\n");
        assert!(place.counts("SOURCE~1/file", ChangeKind::Modified));
        assert!(!place.counts("target/FILE~1", ChangeKind::Modified));
    }
}

/// Every write on Windows also reports the directory itself, even before the first scan.
#[test]
fn a_change_of_a_directory_itself_does_not_count() {
    for place in [Place::new(""), Place::scanned("")] {
        assert!(!place.counts("source", ChangeKind::Modified));
        assert!(place.counts("source", ChangeKind::Appeared));

        fs::remove_dir_all(place.root().join("source")).unwrap();
        fs::write(place.root().join("source"), "a file").unwrap();
        assert!(place.counts("source", ChangeKind::Modified));
    }
}

/// A program can create thousands of directories at once, and one watcher barrier covers them all.
#[test]
fn new_directories_need_the_watcher_once_until_it_deals_with_them() {
    let mut place = Place::scanned("target/\n");
    let mut needed = |paths: &[&str]| {
        for path in paths {
            place.counts(path, ChangeKind::NewDirectory);
        }

        let mut count = 0;
        while let Ok(Need::Watches) = place.needed.try_recv() {
            count += 1;
        }

        place.changes.take_new_watches();
        count
    };

    assert_eq!(needed(&["a", "b"]), 1);
    assert_eq!(needed(&["c"]), 1);
    assert_eq!(needed(&["target/ignored"]), 0);
}
