use std::path::PathBuf;

use super::*;
use crate::{
    sync::source::tests::plain_file,
    test_directory::{TestDirectory, link_directory, open},
    test_symlink::symlink,
};

/// Scans a directory by its path.
pub fn scan_directory(
    path: &Path,
    cache: &Path,
    reads: Reads,
    threads: Threads,
    stop: &CancellationToken,
) -> Result<Scan, ScanError> {
    let handle = open(path);
    let root = Root {
        handle: &handle,
        path,
    };
    Scan::run(
        root,
        cache,
        reads,
        threads,
        stop,
        &Openers::default(),
        || read_ignore_file(&handle),
    )
}

fn read_ignore_file(root: &Arc<Dir>) -> Result<Option<IgnoreFile>, ScanError> {
    crate::sync::ignore::read(root, || Ok(()))
}

/// Returns the entry for `path` in the listing of its directory.
fn listed(path: &Path) -> ListedEntry {
    let mut entries = fs::read_dir(path.parent().unwrap()).unwrap();
    let entry = entries.find(|entry| entry.as_ref().unwrap().path() == path);
    ListedEntry::new(&entry.unwrap().unwrap()).unwrap()
}

/// A synced directory with a cache next to it.
struct Place(TestDirectory);

impl Place {
    /// Creates the synced directory with `files`, each containing its own relative path.
    fn new(files: &[&str]) -> Self {
        let place = Self(TestDirectory::new());
        fs::create_dir(place.root()).unwrap();
        for file in files {
            place.write(file, file);
        }
        place
    }

    fn root(&self) -> PathBuf {
        self.0.path().join("my-project")
    }

    fn write(&self, file: &str, content: &str) {
        let path = self.root().join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }

    fn try_scan(&self) -> Result<Scan, ScanError> {
        self.scan_with(Reads::Changed, &CancellationToken::new())
    }

    fn scan_with(&self, reads: Reads, stop: &CancellationToken) -> Result<Scan, ScanError> {
        scan_directory(&self.root(), &self.cache(), reads, Threads::Many, stop)
    }

    fn cache(&self) -> PathBuf {
        self.0.path().join("scan-cache/cache")
    }

    fn scan(&self) -> Scan {
        self.try_scan().unwrap()
    }
}

/// Returns the paths in the index, except those of directories.
fn files(scan: &Scan) -> Vec<&str> {
    scan.index
        .iter()
        .filter(|(_, entry)| **entry != Entry::Directory)
        .map(|(path, _)| path.as_str())
        .collect()
}

/// Returns the paths of the directories in the index.
fn directories(scan: &Scan) -> Vec<&str> {
    scan.index
        .iter()
        .filter(|(_, entry)| **entry == Entry::Directory)
        .map(|(path, _)| path.as_str())
        .collect()
}

/// Returns the reason that a file is not in the index.
fn absence(scan: &Scan, file: &str) -> Absence {
    scan.absence(&path(file), &Entry::file(ContentId([0; 32])))
}

/// Returns each path that the scan left out, with the reason.
fn left_out(scan: &Scan) -> Vec<(&str, Reason)> {
    scan.left_out
        .iter()
        .map(|one| (one.path.as_str(), one.reason))
        .collect()
}

fn path(path: &str) -> WirePath {
    path.to_owned().try_into().unwrap()
}

mod index {
    use super::*;

    #[test]
    fn has_every_file_and_directory() {
        let place = Place::new(&["file", "nested/directory/file"]);
        let file = |file: &str| (path(file), plain_file(file.as_bytes()));
        let expected = Index::from([
            file("file"),
            (path("nested"), Entry::Directory),
            (path("nested/directory"), Entry::Directory),
            file("nested/directory/file"),
        ]);

        for threads in [Threads::One, Threads::Many] {
            let stop = CancellationToken::new();
            let scan =
                scan_directory(&place.root(), &place.cache(), Reads::All, threads, &stop).unwrap();

            assert_eq!(*scan.index, expected);
            assert_eq!(scan.size, 25);
            assert_eq!(scan.left_out, []);
        }
    }

    #[test]
    fn has_only_what_the_patterns_leave() {
        let place = Place::new(&[".git/config", "main.rs", "target/debug/program"]);
        place.write(".yonderignore", ".git\ntarget/\n");

        let scan = place.scan();
        assert_eq!(files(&scan), [".yonderignore", "main.rs"]);
        assert_eq!(scan.left_out, []);
    }

    #[test]
    fn has_a_directory_unless_a_pattern_names_it() {
        let place = Place::new(&["cache/ignored", "target/ignored"]);
        place.write(".yonderignore", "ignored\ntarget/\n");
        fs::create_dir(place.root().join("empty")).unwrap();

        let scan = place.scan();
        assert_eq!(directories(&scan), ["cache", "empty"]);
        assert_eq!(scan.left_out, []);
    }

    /// Only `.yonderignore` at the root counts.
    #[test]
    fn has_files_that_other_tools_would_leave_out() {
        let files = [".hidden", "ignored", "nested/ignored"];
        let place = Place::new(&files);
        for file in [
            ".git/config",
            ".gitignore",
            ".ignore",
            "nested/.yonderignore",
        ] {
            place.write(file, "ignored\n");
        }

        let scan = place.scan();
        for file in files {
            assert!(scan.index.contains_key(&path(file)), "{file}");
        }
    }

    #[test]
    fn has_a_symlink_as_a_symlink() {
        let place = Place::new(&["directory/file", "../outside/file"]);
        let links = [
            ("to-directory", "directory"),
            ("to-file", "directory/file"),
            ("to-nothing", "missing"),
            ("to-outside", "../outside"),
            // On Windows, `winx` returns the absolute target `\\server\share` as `UNC\server\share`.
            ("to-unc", "UNC/server/share"),
        ];
        for (link, target) in links {
            if !symlink(target, &place.root().join(link)) {
                return;
            }
        }

        let scan = place.scan();
        assert_eq!(
            files(&scan),
            [
                "directory/file",
                "to-directory",
                "to-file",
                "to-nothing",
                "to-outside",
                "to-unc"
            ]
        );
        for (link, target) in links {
            let expected = Entry::Symlink(ContentId::of(target.as_bytes()));
            assert_eq!(scan.index[&path(link)], expected, "{link}");
        }
    }
}

mod repeated {
    use super::*;

    /// Writes a file that was last modified long ago.
    fn write_old(place: &Place, content: &str) {
        place.write("file", content);
        let file = fs::OpenOptions::new()
            .write(true)
            .open(place.root().join("file"))
            .unwrap();
        let long_ago = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
        file.set_modified(long_ago).unwrap();
    }

    /// Up to 4,095 bytes, the content can be a symlink's target, so the scan also keeps it in memory.
    #[test]
    fn hashes_exactly_the_requested_bytes_of_a_file() {
        let place = Place::new(&[]);
        let stop = CancellationToken::new();
        for length in [0, 1, 4094, 4095, 4096, 4097] {
            let content = vec![b'x'; length];
            fs::write(place.root().join("file"), &content).unwrap();
            let hash = |size: usize| {
                let file = File::open(place.root().join("file")).unwrap();
                let mut file = Stoppable { file, stop: &stop };
                let found = file.hash_start(size as u64).unwrap();
                found.map(|(content, _)| content)
            };

            assert_eq!(hash(length), Some(ContentId::of(&content)), "{length}");
            // The file is shorter than when the scan listed it.
            assert_eq!(hash(length + 1), None, "{length}");
            if let Some(start) = content.get(1..) {
                assert_eq!(hash(length - 1), Some(ContentId::of(start)), "{length}");
            }
        }
    }

    #[cfg(windows)]
    #[test]
    fn remembers_which_files_have_the_target_of_a_symlink() {
        let place = Place::new(&[]);
        let longest = "x".repeat(4095);
        write_old(&place, &longest);
        place.write("too-long", &"x".repeat(4096));
        place.write("text", "content\n");

        for _ in 0..2 {
            let expected = HashSet::from([ContentId::of(longest.as_bytes())]);
            assert_eq!(place.scan().link_targets, expected);
        }
    }

    /// Keeping the same size and modification time tests whether the scan re-reads the file.
    #[test]
    fn does_not_read_a_file_that_looks_the_same() {
        let place = Place::new(&[]);
        write_old(&place, "old");
        let first = place.scan();

        write_old(&place, "new");
        assert_eq!(place.scan().index, first.index);
    }

    #[test]
    fn reads_a_file_with_another_size() {
        let place = Place::new(&[]);
        write_old(&place, "old");
        let first = place.scan();

        write_old(&place, "newer");
        assert_ne!(place.scan().index, first.index);
    }

    /// A quick second write can keep the same modification time, so recently modified files are re-read.
    #[test]
    fn reads_a_file_again_that_was_new() {
        let place = Place::new(&["file"]);
        let file = place.root().join("file");
        let modified = fs::metadata(&file).unwrap().modified().unwrap();
        let first = place.scan();

        place.write("file", "elif");
        let file = fs::OpenOptions::new().write(true).open(file).unwrap();
        file.set_modified(modified).unwrap();
        assert_ne!(place.scan().index, first.index);
    }

    /// Changing permissions leaves size and modification time unchanged.
    #[cfg(unix)]
    #[test]
    fn has_a_new_executable_bit_of_a_file_that_it_does_not_read_again() {
        use std::os::unix::fs::PermissionsExt;

        use crate::sync::index::Executable;

        let place = Place::new(&[]);
        write_old(&place, "old");

        for (mode, expected) in [(0o644, Executable::No), (0o755, Executable::Yes)] {
            // Include a non-readable mode (`mode & 0o311`) so the scan cannot re-read the file to get its
            // bit.
            for mode in [mode, mode & 0o311] {
                let permissions = fs::Permissions::from_mode(mode);
                fs::set_permissions(place.root().join("file"), permissions).unwrap();

                let scan = place.scan();
                assert_eq!(scan.left_out, []);
                assert_eq!(scan.index[&path("file")].executable(), expected);
            }
        }
    }

    #[test]
    fn forgets_a_file_that_is_gone() {
        let place = Place::new(&["kept"]);
        write_old(&place, "old");
        let first = place.scan();

        fs::remove_file(place.root().join("file")).unwrap();
        assert_eq!(files(&place.scan()), ["kept"]);

        write_old(&place, "new");
        assert_ne!(place.scan().index, first.index);
    }

    /// On Windows, directory listing metadata can describe an older file than the one the scan opens.
    #[test]
    fn reads_a_file_that_came_back_after_another_was_read_in_its_place() {
        let place = Place::new(&[]);
        write_old(&place, "old");

        let listed = listed(&place.root().join("file"));

        place.write("file", "other");
        let time = SystemTime::UNIX_EPOCH + Duration::from_secs(1_100_000_000);
        fs::OpenOptions::new()
            .write(true)
            .open(place.root().join("file"))
            .unwrap()
            .set_modified(time)
            .unwrap();

        let cache = Cache::open(&place.cache());
        let scan = Walk {
            threads: Threads::Many,
            directory: Root {
                handle: &open(&place.root()),
                path: &place.root(),
            },
            root: &place.root(),
            patterns: None,
            reads: Reads::Changed,
            stop: &CancellationToken::new(),
            openers: &Openers::default(),
        };

        let Some(Found::File { path, known }) =
            scan.visit(&listed, &cache, &mut Opener::new(&open(&place.root())))
        else {
            panic!("the file was not found");
        };

        cache.save([(path, known)].iter());

        write_old(&place, "old");
        let index = place.scan().index;
        assert_eq!(index[&super::path("file")], plain_file(b"old"));
    }
}

mod a_file_that_changes_while_it_is_read {
    use super::*;
    use std::io::Write;

    /// Scans `log` (initially `"old"`), calling `change` with its path each time the scan finishes reading
    /// it.
    fn scan_while_changing(
        change: impl Fn(&Path) + Send + std::marker::Sync + 'static,
    ) -> (Place, Scan) {
        let place = Place::new(&[]);
        place.write("log", "old");
        let log = place.root().join("log");

        let change = move |moment| {
            if moment == Moment::FileRead {
                change(&log);
            }
        };

        test_moments::set(&place.root(), Some(Arc::new(change)));
        let scan = place.scan();
        test_moments::set(&place.root(), None);

        (place, scan)
    }

    fn append(file: &Path) {
        let mut file = File::options().append(true).open(file).unwrap();
        file.write_all(b" new").unwrap();
    }

    /// Another program may append to a log file continuously.
    #[test]
    fn counts_as_it_was_at_the_start_when_it_only_grows() {
        let (place, scan) = scan_while_changing(append);
        let content = |scan: &Scan| scan.index[&path("log")];
        assert!(content(&scan).has_content_of(&Entry::file(ContentId::of(b"old"))));
        assert_eq!(left_out(&scan), []);

        // The next scan does not mistake it for the same file.
        let now = fs::read(place.root().join("log")).unwrap();
        assert!(content(&place.scan()).has_content_of(&Entry::file(ContentId::of(&now))));
    }

    #[test]
    fn is_left_out_when_its_start_changes() {
        let rewrite = |content: &'static str| move |file: &Path| fs::write(file, content).unwrap();

        let count = std::sync::atomic::AtomicU8::new(0);
        let rewrite_and_grow = move |file: &Path| {
            let number = count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            fs::write(file, format!("{number}ld and more")).unwrap();
        };

        for (_, scan) in [
            scan_while_changing(rewrite("ol")),
            scan_while_changing(rewrite("other")),
            scan_while_changing(rewrite_and_grow),
        ] {
            assert_eq!(left_out(&scan), [("log", Reason::Changing)]);
        }
    }
}

mod left_out {
    use super::*;

    #[test]
    fn covers_what_the_patterns_leave_out() {
        let place = Place::new(&["file"]);
        place.write(".yonderignore", "target/\n");

        let scan = place.scan();
        assert_eq!(absence(&scan, "target/file"), Absence::LeftOut);
        assert_eq!(absence(&scan, "gone"), Absence::Gone);

        // The pattern is about directories only.
        let directory = scan.absence(&path("target"), &Entry::Directory);
        assert_eq!(directory, Absence::LeftOut);
        assert_eq!(absence(&scan, "target"), Absence::Gone);
    }

    #[cfg(windows)]
    #[test]
    fn has_a_junction() {
        let place = Place::new(&["directory/file"]);

        let output = std::process::Command::new("cmd")
            .args(["/c", "mklink", "/J", "link", "directory"])
            .current_dir(place.root())
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");

        let scan = place.scan();
        assert_eq!(files(&scan), ["directory/file"]);
        assert_eq!(left_out(&scan), [("link", Reason::Symlink)]);
        assert_eq!(absence(&scan, "link/file"), Absence::Gone);
    }

    #[cfg(windows)]
    #[test]
    fn has_a_symlink_whose_target_means_nothing_on_a_server() {
        use std::{ffi::OsString, os::windows::ffi::OsStringExt};

        let not_unicode = OsString::from_wide(&[0xd800]);
        for target in [
            r"C:\Windows".into(),
            r"\Windows".into(),
            r"\\server\share".into(),
            r"\\?\GLOBALROOT\Device".into(),
            not_unicode,
        ] {
            let place = Place::new(&[]);
            if !symlink(&target, &place.root().join("link")) {
                return;
            }

            let scan = place.scan();
            assert!(files(&scan).is_empty(), "{target:?}");
            assert_eq!(left_out(&scan), [("link", Reason::Symlink)], "{target:?}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn has_a_file_that_a_program_keeps_for_itself() {
        use std::os::windows::fs::OpenOptionsExt;

        let place = Place::new(&["file", "locked"]);
        let mut options = fs::OpenOptions::new();
        options.read(true).share_mode(0);
        let locked = options.open(place.root().join("locked")).unwrap();
        let scan = place.scan();
        drop(locked);

        assert_eq!(files(&scan), ["file"]);
        assert_eq!(left_out(&scan), [("locked", Reason::Unreadable)]);
        assert_eq!(absence(&scan, "locked"), Absence::Unread);

        // The directory-only pattern matches the server's directory, not the unreadable local file.
        place.write(".yonderignore", "locked/\n");
        let locked = options.open(place.root().join("locked")).unwrap();
        let scan = place.scan();
        drop(locked);

        let directory = scan.absence(&path("locked"), &Entry::Directory);
        assert_eq!(directory, Absence::Unread);
        assert_eq!(absence(&scan, "locked/file"), Absence::Unread);
    }

    /// macOS rejects non-UTF-8 file names, so this test runs only on Linux.
    #[cfg(target_os = "linux")]
    #[test]
    fn has_names_that_cannot_be_synced() {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

        let place = Place::new(&["file"]);
        fs::create_dir(place.root().join(OsStr::from_bytes(b"\xff"))).unwrap();

        let scan = place.scan();
        assert_eq!(files(&scan), ["file"]);
        let expected = [("\u{fffd}", Reason::UnsupportedName)];
        assert_eq!(left_out(&scan), expected);
    }

    #[cfg(unix)]
    #[test]
    fn has_files_that_cannot_be_synced() {
        let place = Place::new(&["file"]);
        let _socket = std::os::unix::net::UnixListener::bind(place.root().join("socket")).unwrap();

        let scan = place.scan();
        assert_eq!(files(&scan), ["file"]);
        assert_eq!(left_out(&scan), [("socket", Reason::SpecialFile)]);
        assert_eq!(absence(&scan, "socket"), Absence::Gone);
    }

    #[test]
    fn reports_no_directory_that_disappears_before_it_is_listed() {
        let place = Place::new(&["gone/file"]);
        let gone = place.root().join("gone");
        let remove = move |_| {
            let _ = fs::remove_dir_all(&gone);
        };

        test_moments::set(&place.root(), Some(Arc::new(remove)));
        let scan = place.scan();
        test_moments::set(&place.root(), None);

        assert_eq!(files(&scan), [""; 0]);
        assert_eq!(left_out(&scan), []);
    }

    /// `root` bypasses permission checks, so skip this test when running as root.
    #[cfg(unix)]
    #[test]
    fn has_a_directory_that_cannot_be_read() {
        use std::os::unix::fs::PermissionsExt;

        if rustix::process::geteuid().is_root() {
            return;
        }

        let place = Place::new(&["file", "closed/file"]);
        let closed = place.root().join("closed");
        let set_mode = |mode| fs::set_permissions(&closed, fs::Permissions::from_mode(mode));

        set_mode(0).unwrap();
        let scan = place.scan();
        set_mode(0o700).unwrap();

        assert_eq!(files(&scan), ["file"]);
        assert_eq!(directories(&scan), ["closed"]);
        assert_eq!(left_out(&scan), [("closed", Reason::Unreadable)]);
        assert_eq!(absence(&scan, "closed/file"), Absence::Unread);
    }
}

mod a_directory_that_a_link_replaces {
    use super::*;

    /// Lists `directory/a`, replaces `directory` with a link to `target`, and visits the previously listed
    /// entry, checking that the scan refuses to follow the link.
    fn expect_changing(place: &Place, target: &Path) {
        let root = place.root();
        let directory = root.join("directory");

        let listed = listed(&directory.join("a"));
        fs::rename(&directory, root.join("old")).unwrap();
        link_directory(target, &directory);

        let walk = Walk {
            directory: Root {
                handle: &open(&root),
                path: &root,
            },
            root: &root,
            patterns: None,
            reads: Reads::Changed,
            threads: Threads::One,
            stop: &CancellationToken::new(),
            openers: &Openers::default(),
        };

        let found = walk.visit(
            &listed,
            &Cache::open(&place.cache()),
            &mut Opener::new(&open(&root)),
        );
        let Some(Found::LeftOut(left_out)) = found else {
            panic!("the scan read `directory/a` through the link");
        };

        assert_eq!(left_out.path, "directory/a");
        assert_eq!(left_out.reason, Reason::Changing);
    }

    #[test]
    fn gives_away_no_file_outside() {
        let place = Place::new(&["directory/a", "../secret/a"]);
        expect_changing(&place, &place.0.path().join("secret"));
    }

    /// `.yonderignore` may exclude the directory the link points to.
    #[test]
    fn gives_away_no_file_inside() {
        let place = Place::new(&["directory/a", "secret/a"]);
        expect_changing(&place, &place.root().join("secret"));
    }

    #[test]
    fn gives_away_no_target_of_a_symlink() {
        let place = Place::new(&["directory/b", "../secret/b"]);
        for directory in ["directory", "../secret"] {
            let link = place.root().join(directory).join("a");
            if !symlink("b", &link) {
                return;
            }
        }

        expect_changing(&place, &place.0.path().join("secret"));
    }
}

mod changing_patterns {
    use super::*;

    /// Scans `place`, writing the next entry in `contents` to `.yonderignore` after each walk.
    fn scan_while_changing(place: &Place, contents: &[&str]) -> Result<Scan, ScanError> {
        let mut contents = contents.iter();
        let path = place.root();
        let handle = open(&path);
        let root = Root {
            handle: &handle,
            path: &path,
        };

        Scan::with_stable_patterns(
            || read_ignore_file(&handle),
            |ignore_file| {
                let stop = CancellationToken::new();
                let scan = Scan::with_patterns(
                    root,
                    &place.cache(),
                    ignore_file,
                    Reads::Changed,
                    Threads::Many,
                    &stop,
                    &Openers::default(),
                );

                if let Some(content) = contents.next() {
                    place.write(".yonderignore", content);
                }

                scan
            },
        )
    }

    #[test]
    fn apply_to_the_whole_scan() {
        let place = Place::new(&["file", "secret"]);
        let scan = scan_while_changing(&place, &["secret\n"]).unwrap();
        assert_eq!(files(&scan), [".yonderignore", "file"]);
    }

    #[test]
    fn end_the_scan_when_they_never_stay_the_same() {
        let place = Place::new(&["file"]);
        let scan = scan_while_changing(&place, &["a", "b", "c", "d"]);
        let error = scan.err().unwrap();
        let expected = ScanError::IgnoreFile(IgnoreFileError::Changing);
        assert_eq!(error.to_string(), expected.to_string());
    }
}

mod failure {
    use super::*;

    /// Without failing on an invalid pattern, Yonder would copy files `.yonderignore` was meant to
    /// exclude.
    #[test]
    fn comes_from_a_wrong_pattern() {
        let place = Place::new(&["file"]);
        place.write(".yonderignore", "[b-a]\n");

        let error = place.try_scan().err().unwrap();
        assert!(matches!(error, ScanError::IgnoreFile(_)));
    }

    /// Otherwise, every file would look deleted. `root` bypasses permission checks, so skip this test when
    /// running as root.
    #[cfg(unix)]
    #[test]
    fn comes_from_a_root_that_can_no_longer_be_listed() {
        use std::os::unix::fs::PermissionsExt;

        if rustix::process::geteuid().is_root() {
            return;
        }

        let place = Place::new(&["file"]);
        let path = place.root();
        let set_mode = |mode| fs::set_permissions(&path, fs::Permissions::from_mode(mode));
        let root = Root {
            handle: &open(&path),
            path: &path,
        };

        let scan = Scan::run(
            root,
            &place.cache(),
            Reads::Changed,
            Threads::Many,
            &CancellationToken::new(),
            &Openers::default(),
            || {
                set_mode(0o300).unwrap();
                Ok(None)
            },
        );
        set_mode(0o700).unwrap();

        assert!(matches!(scan, Err(ScanError::Root(_))));
    }
}

/// Some file systems omit a file from a directory listing while another replaces it. Tests cannot choose
/// the file system, so they check how the scan handles a file that appears after the listing.
#[cfg(unix)]
mod incomplete_listing {
    use super::*;

    /// Returns whether the scan treats `directory` as complete when `file` appears after the listing. The
    /// first sleep precedes the scan and the second precedes the check.
    fn is_complete(directory: &str, patterns: Option<&Patterns>) -> bool {
        let place = Place::new(&["nested/other"]);
        std::thread::sleep(Duration::from_millis(30));

        let walk = Walk {
            threads: Threads::Many,
            directory: Root {
                handle: &open(&place.root()),
                path: &place.root(),
            },
            root: &place.root(),
            patterns,
            reads: Reads::Changed,
            stop: &CancellationToken::new(),
            openers: &Openers::default(),
        };

        let started = SystemTime::now();
        let files = walk.find_all(&place.cache()).unwrap();
        place.write(&format!("{directory}file"), "");
        std::thread::sleep(Duration::from_millis(30));

        let directories = vec![directory.to_owned()];
        walk.find_incomplete(directories, started, &files)
            .is_empty()
    }

    #[test]
    fn is_noticed() {
        assert!(!is_complete("", None));
        assert!(!is_complete("nested/", None));
    }

    #[test]
    fn may_lack_what_a_pattern_leaves_out() {
        let patterns = Patterns::parse(b"file\n").unwrap();
        assert!(is_complete("", Some(&patterns)));
    }

    /// Runs `check` while a background thread continuously creates and deletes files named by `names`.
    fn while_changing(names: fn(usize) -> String, check: impl FnOnce(&Place)) {
        let place = Place::new(&["file", "nested/file"]);
        place.write(".yonderignore", "*.tmp\n");

        let stop = CancellationToken::new();
        std::thread::scope(|scope| {
            let _stops = stop.clone().drop_guard();
            let (root, stop) = (place.root(), stop.clone());
            scope.spawn(move || {
                for number in 0.. {
                    if stop.is_cancelled() {
                        return;
                    }

                    for directory in [&root, &root.join("nested")] {
                        fs::write(directory.join(names(number)), "").unwrap();
                        if let Some(old) = number.checked_sub(3) {
                            fs::remove_file(directory.join(names(old))).unwrap();
                        }
                    }
                }
            });

            check(&place);
        });
    }

    /// A build would otherwise make every flush fail.
    #[test]
    fn is_not_a_directory_in_which_only_ignored_files_come_and_go() {
        while_changing(
            |number| format!("{number}.tmp"),
            |place| {
                for _ in 0..5 {
                    assert_eq!(left_out(&place.scan()), []);
                }
            },
        );
    }

    /// On a busy machine the writer thread pauses occasionally, allowing a single scan to see a steady
    /// directory, so retry up to 500 scans.
    #[test]
    fn names_a_directory_that_never_settles() {
        while_changing(
            |number| number.to_string(),
            |place| {
                let mut scans = (0..500).map(|_| place.scan());
                let named = scans.any(|scan| {
                    let left_out = left_out(&scan);
                    left_out.iter().any(|(path, reason)| {
                        [".", "nested"].contains(path) && *reason == Reason::Changing
                    })
                });
                assert!(named);
            },
        );
    }
}

#[test]
fn reads_a_file_that_shows_no_change_only_when_it_reads_all() {
    let place = Place::new(&[]);
    let write = |content| {
        place.write("file", content);
        let file = File::options()
            .write(true)
            .open(place.root().join("file"))
            .unwrap();
        file.set_modified(SystemTime::UNIX_EPOCH).unwrap();
    };

    write("old");
    let old = place.scan();

    write("new");
    assert_eq!(place.scan().index, old.index);

    let stop = CancellationToken::new();
    let all = place.scan_with(Reads::All, &stop).unwrap();
    assert_ne!(all.index, old.index);

    // The `Reads::All` scan updates the cache so later scans see the new content.
    assert_eq!(place.scan().index, all.index);
}

#[test]
fn ends_when_nobody_waits_for_it() {
    let place = Place::new(&["file"]);
    let stop = CancellationToken::new();
    stop.cancel();

    let fail = |_| panic!("the scan visited a file");
    test_moments::set(&place.root(), Some(Arc::new(fail)));
    let scan = place.scan_with(Reads::Changed, &stop);
    test_moments::set(&place.root(), None);

    assert!(matches!(scan, Err(ScanError::Stopped)));
}

/// Windows refuses to rename a directory while any subdirectory inside it is open.
#[cfg(windows)]
#[test]
fn closes_only_the_directories_of_idle_threads() {
    let place = Place::new(&["busy/directory/file", "idle/directory/file"]);
    let openers = ["busy/directory/file", "idle/directory/file"].map(|file| {
        let mut opener = Opener::new(&open(&place.root()));
        opener.open(&path(file)).unwrap();
        Arc::new(Mutex::new(opener))
    });

    let rename = |name: &str| fs::rename(place.root().join(name), place.root().join("renamed"));
    rename("idle").unwrap_err();

    let _busy = openers[0].lock().unwrap();
    Openers(Mutex::new(openers.to_vec())).close_idle();

    rename("idle").unwrap();
    fs::rename(place.root().join("renamed"), place.root().join("idle")).unwrap();
    rename("busy").unwrap_err();
}
