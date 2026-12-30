//! Tests of copying untracked server-side files from a base sync into a new sync.

use std::{fs, path::PathBuf, thread::sleep, time::SystemTime};

use super::*;
use crate::{
    protocol::{
        change::{ContentSource, Put, Removal},
        message::{RecordState, ServerSync},
    },
    server::staging::ROOM,
    sync::{index::Executable, scan::LeftOut},
    test_moments,
};

/// The sync `base`, and the ID of the sync `new`, which does not exist yet.
struct Place {
    base: SyncKey,
    new: SyncKey,
    base_worker: Worker,
    worker: Worker,
    directory: TestDirectory,
}

impl Place {
    async fn new() -> Self {
        let (root, directory) = root().await;
        let (base, new) = (named("base"), named("new"));
        root.records
            .create(&root.client, &base, None)
            .unwrap()
            .unwrap();

        Self {
            base,
            new,
            base_worker: Worker::new(Arc::clone(&root)),
            worker: Worker::new(root),
            directory,
        }
    }

    fn path(&self, path: &str) -> PathBuf {
        self.directory.path().join(path)
    }

    /// Writes an untracked file at `path`, using its filename as its content.
    fn write(&self, path: &str) {
        let path = self.path(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, path.file_name().unwrap().to_str().unwrap()).unwrap();
    }

    fn list(&mut self) {
        // Wait briefly so the listing timestamp does not share a filesystem tick with earlier writes.
        sleep(Duration::from_millis(20));

        let list = Request::ListPaths {
            key: self.base.clone(),
            new: self.new.id.clone(),
        };
        let answer = self.base_worker.answer(list, &|_| true);
        assert_eq!(answer, Reply::PathsListed);
    }

    fn create(&mut self, skipped: &[&str]) -> Reply {
        let skipped = skipped.iter().map(|path| wire_path(path)).collect();
        let create = Request::CreateWithCopy {
            key: self.new.clone(),
            base: self.base.clone(),
            skipped,
        };
        self.worker.answer(create, &|_| true)
    }

    /// Lists `base`, creates `new` by copying it, and returns `(path, reason)` for every left-out unit.
    fn copy(&mut self, skipped: &[&str]) -> Vec<(String, String)> {
        self.list();
        left_out(self.create(skipped))
    }

    /// Runs `action` after each unit is copied and before the server checks whether that unit changed.
    fn after_each_unit(&self, action: impl Fn() + Send + Sync + 'static) {
        let id = self.new.id.as_str().as_ref();
        test_moments::set(id, Some(Arc::new(move |_| action())));
    }

    /// Applies `files` to `key` via `Request::Apply`, treating `"directory"` as a directory entry.
    fn put(worker: &mut Worker, key: &SyncKey, files: &[(&str, &str)]) -> Reply {
        let puts: Vec<_> = files
            .iter()
            .map(|(path, content)| {
                let (entry, length) = match *content {
                    "directory" => (Entry::Directory, 0),
                    content => {
                        let entry = Entry::File {
                            content: ContentId::of(content.as_bytes()),
                            executable: Executable::No,
                        };
                        (entry, content.len() as u32)
                    }
                };
                Put {
                    path: wire_path(path),
                    entry,
                    source: ContentSource::Sent(length),
                }
            })
            .collect();

        let contents: String = files
            .iter()
            .filter(|(_, content)| *content != "directory")
            .map(|(_, content)| *content)
            .collect();

        let apply = Request::Apply {
            key: key.clone(),
            base: None,
            changes: Changes {
                removals: Vec::new(),
                puts,
                contents: Compressed::new(contents.as_bytes()),
            },
        };

        worker.answer(apply, &|_| true)
    }

    fn put_into_base(&mut self, files: &[(&str, &str)]) {
        let answer = Self::put(&mut self.base_worker, &self.base, files);
        assert_eq!(answer, nothing_failed());
    }

    fn remove_from_base(&mut self, removals: Vec<Removal>) {
        let apply = Request::Apply {
            key: self.base.clone(),
            base: None,
            changes: Changes {
                removals,
                puts: Vec::new(),
                contents: Compressed::new(b""),
            },
        };

        let answer = self.base_worker.answer(apply, &|_| true);
        assert_eq!(answer, nothing_failed());
    }

    fn read(&self, path: &str) -> Option<String> {
        fs::read_to_string(self.path(path)).ok()
    }

    /// Asserts that `new` is left empty, its staging copy is gone, and its record stays `Creating`.
    #[track_caller]
    fn expect_empty(&self) {
        assert_eq!(fs::read_dir(self.path("new")).unwrap().count(), 0);

        let staging = self.path(".yonder/staging").join(self.new.id.as_str());
        assert!(!staging.join("copy").exists());

        let state = self.worker.root.records.list().unwrap();
        assert!(state.contains(&ServerSync {
            key: self.new.clone(),
            state: RecordState::Creating,
        }));
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        test_moments::set(self.new.id.as_str().as_ref(), None);
    }
}

fn left_out(created: Reply) -> Vec<(String, String)> {
    let Reply::SyncCreated(left_out) = created else {
        panic!("{created:?}");
    };
    left_out
        .into_iter()
        .map(|LeftOut { path, message, .. }| (path, message))
        .collect()
}

fn changed(unit: &str, path: &str) -> (String, String) {
    (unit.to_owned(), format!("`{path}` changed during the copy"))
}

fn wire_path(path: &str) -> WirePath {
    path.to_owned().try_into().unwrap()
}

fn nothing_failed() -> Reply {
    Reply::Changed {
        failed: Vec::new(),
        overwritten: Vec::new(),
    }
}

/// Otherwise a build tool comparing mtimes would rebuild everything or mistake old outputs for new ones.
#[tokio::test]
async fn keeps_the_time_of_each_file() {
    let mut place = Place::new().await;
    place.write("base/build/deep/result");

    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1000);
    fs::File::options()
        .write(true)
        .open(place.path("base/build/deep/result"))
        .unwrap()
        .set_modified(old)
        .unwrap();

    assert_eq!(place.copy(&[]), []);
    for sync in ["base", "new"] {
        let path = format!("{sync}/build/deep/result");
        assert_eq!(place.read(&path).as_deref(), Some("result"));
        let found = fs::metadata(place.path(&path)).unwrap();
        assert_eq!(found.modified().unwrap(), old, "{sync}");
    }

    // Copied untracked files are absent from the index, so the first flush leaves them alone.
    let answer = place.worker.answer(compare(&place.new), &|_| true);
    assert_eq!(answer, Reply::IndexEqual);
}

#[tokio::test]
async fn leaves_the_files_of_yonder_to_the_first_flush() {
    let mut place = Place::new().await;
    place.put_into_base(&[
        ("empty", "directory"),
        ("secret", "secret"),
        ("src", "directory"),
        ("src/main", "main"),
    ]);
    place.remove_from_base(vec![Removal::Forget(wire_path("secret"))]);

    // `empty` has no tracked children, while `src` does.
    place.write("base/src/cache/main");
    place.write("base/empty/cache");

    assert_eq!(place.copy(&[]), []);
    assert_eq!(place.read("new/src/cache/main").as_deref(), Some("main"));
    assert_eq!(place.read("new/empty/cache").as_deref(), Some("cache"));
    for path in ["secret", "src/main"] {
        assert!(!place.path("new").join(path).exists(), "{path}");
    }
}

/// The base sync stays active during the copy, so a flush can write new files into it in the meantime.
#[tokio::test]
async fn leaves_out_what_yonder_puts_into_the_base_after_the_start() {
    let mut place = Place::new().await;
    place.write("base/cache");
    place.list();

    place.put_into_base(&[("late", "late")]);
    assert_eq!(left_out(place.create(&[])), [changed("late", "late")]);
    assert!(!place.path("new/late").exists());
    assert!(place.path("new/cache").exists());
}

/// A continuously written log file in a skipped path must not prevent the rest of the copy from succeeding.
#[tokio::test]
async fn passes_over_a_skipped_path_that_changes() {
    let mut place = Place::new().await;
    // A skipped directory can have files of Yonder too.
    place.put_into_base(&[("src", "directory"), ("src/main", "main")]);

    for path in [
        "build/logs/log",
        "build/result",
        "reports/report",
        "src/cache",
    ] {
        place.write(&format!("base/{path}"));
    }

    let log = place.path("base/build/logs/log");
    place.after_each_unit(move || fs::write(&log, "more").unwrap());

    assert_eq!(place.copy(&["build/logs", "reports", "src"]), []);
    assert_eq!(place.read("new/build/result").as_deref(), Some("result"));
    for path in ["build/logs", "reports", "src"] {
        assert!(!place.path("new").join(path).exists(), "{path}");
    }
}

/// Otherwise a tool comparing whole-second mtimes could treat a file from the first flush as no newer than
/// the copied build outputs.
#[tokio::test]
async fn ends_after_the_second_in_which_the_copy_started() {
    let mut place = Place::new().await;
    place.write("base/cache");
    place.list();

    let list = format!(".yonder/staging/{}/list", place.new.id.as_str());
    let started = fs::metadata(place.path(&list)).unwrap().modified().unwrap();

    assert_eq!(place.create(&[]), Reply::SyncCreated(Vec::new()));

    let seconds = |time: SystemTime| {
        time.duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs()
    };
    assert!(seconds(SystemTime::now()) > seconds(started));
}

mod failure {
    use super::*;

    #[tokio::test]
    async fn on_a_full_disk_leaves_an_empty_directory() {
        let mut place = Place::new().await;
        place.write("base/a");
        place.write("base/much-longer");
        place.list();

        fs::write(place.path(".yonder").join(ROOM), "3").unwrap();
        assert!(matches!(place.create(&[]), Reply::DiskFull(_)));
        place.expect_empty();

        fs::remove_file(place.path(".yonder").join(ROOM)).unwrap();
        assert_eq!(place.copy(&[]), []);
        assert_eq!(place.read("new/a").as_deref(), Some("a"));
    }

    /// Otherwise retrying `create` would see the sync as already created and skip the copy.
    #[tokio::test]
    async fn to_write_the_last_record_leaves_an_empty_directory() {
        let mut place = Place::new().await;
        place.write("base/cache");

        let in_the_way = place.path(".yonder/syncs/new.json.new");
        let made = in_the_way.clone();
        place.after_each_unit(move || fs::create_dir(&made).unwrap());

        place.list();
        assert!(matches!(place.create(&[]), Reply::Failed(_)));
        place.expect_empty();

        fs::remove_dir(in_the_way).unwrap();
        let answer = place
            .worker
            .answer(Request::CreateSync(place.new.clone()), &|_| true);
        assert_eq!(answer, Reply::SyncCreated(Vec::new()));
    }

    /// Another sync can have taken the base's name since `ListPaths` ran.
    #[tokio::test]
    async fn to_find_the_base_copies_nothing_from_another_sync() {
        let mut place = Place::new().await;
        place.write("base/cache");
        place.list();

        place.base.id = Id::random();
        assert!(matches!(place.create(&[]), Reply::Failed(_)));
        place.expect_empty();
    }

    /// The disk can be so full that no connection could delete what an interrupted copy left.
    #[tokio::test]
    async fn in_the_middle_does_not_disturb_the_next_copy() {
        let mut place = Place::new().await;
        place.write("base/cache");

        let staging = place.path(".yonder/staging").join(place.new.id.as_str());
        fs::create_dir_all(staging.join("copy/old")).unwrap();

        assert_eq!(place.copy(&[]), []);
        assert!(place.path("new/cache").exists());
        assert!(!place.path("new/old").exists());
    }

    /// Copying can take minutes while the empty `new` directory already exists, so someone can write to it
    /// meanwhile.
    #[tokio::test]
    async fn to_find_the_directory_empty_changes_nothing_there() {
        let mut place = Place::new().await;
        place.write("base/cache");

        let new = place.path("new");
        place.after_each_unit(move || {
            // Staged copy results stay hidden until the copy is complete.
            assert_eq!(fs::read_dir(&new).unwrap().count(), 0);
            fs::write(new.join("file"), "someone's").unwrap();
        });

        let left_out = place.copy(&[]);
        assert_eq!(left_out[0].0, ".");
        assert!(
            left_out[0].1.starts_with("nothing was copied"),
            "{left_out:?}"
        );

        assert_eq!(place.read("new/file").as_deref(), Some("someone's"));
        assert!(!place.path("new/cache").exists());
        let staging = place.path(".yonder/staging").join(place.new.id.as_str());
        assert_eq!(fs::read_dir(staging).unwrap().count(), 0);
    }

    /// Once `new` is created, the user may have worked in it, so a repeated `CreateWithCopy` must not
    /// overwrite it.
    #[tokio::test]
    async fn never_comes_from_a_directory_that_the_sync_has() {
        let mut place = Place::new().await;
        place.write("base/cache");
        assert_eq!(place.copy(&["cache"]), []);

        place.list();
        assert_eq!(place.create(&[]), Reply::SyncCreated(Vec::new()));
        assert!(!place.path("new/cache").exists());
    }
}

/// The new sync can receive files at paths already copied from the base, such as paths ignored in the base.
mod before_the_first_flush {
    use super::*;

    #[tokio::test]
    async fn gives_the_sync_what_is_the_same() {
        let mut place = Place::new().await;
        place.write("base/shared/file");
        place.copy(&[]);

        let time = |place: &Place| {
            fs::metadata(place.path("new/shared/file"))
                .unwrap()
                .modified()
                .unwrap()
        };
        let before = time(&place);

        let files = [("shared", "directory"), ("shared/file", "file")];
        let answer = Place::put(&mut place.worker, &place.new, &files);
        assert_eq!(answer, nothing_failed());
        assert_eq!(time(&place), before);
    }

    #[tokio::test]
    async fn blocks_a_file_with_other_content() {
        let mut place = Place::new().await;
        place.write("base/file");
        place.copy(&[]);

        let answer = Place::put(&mut place.worker, &place.new, &[("file", "other")]);
        let Reply::Changed { failed, .. } = answer else {
            panic!("{answer:?}");
        };

        assert!(matches!(failed[0].reason, FailureReason::Blocked(_)));
        assert_eq!(place.read("new/file").as_deref(), Some("file"));
    }
}

/// macOS normalises accents in filenames and treats case as insensitive on most volumes.
#[cfg(target_os = "macos")]
mod with_other_spellings {
    use super::*;

    const SPELLINGS: [[&str; 2]; 4] = [
        ["Src", "src"],
        ["Ma\u{df}e", "MASSE"],
        [
            "\u{39a}\u{3cc}\u{3c3}\u{3bc}\u{3bf}\u{3c2}",
            "\u{39a}\u{38c}\u{3a3}\u{39c}\u{39f}\u{3a3}",
        ],
        ["caf\u{e9}", "cafe\u{301}"],
    ];

    /// The directory keeps its old name while untracked files remain inside it. On a case-sensitive volume,
    /// that leaves two separate directories.
    #[tokio::test]
    async fn of_a_directory_leaves_the_files_of_yonder_and_skipped_paths() {
        for [old, new] in SPELLINGS {
            let mut place = Place::new().await;
            let [main, cache] = ["main", "cache"].map(|name| format!("{old}/{name}"));
            place.put_into_base(&[(old, "directory"), (&cache, "ignored"), (&main, "old")]);
            for name in ["log", "output"] {
                place.write(&format!("base/{old}/{name}"));
            }

            let is_one_directory = place.path("base").join(new).exists();

            let removals = vec![
                Removal::Remove(wire_path(&main)),
                Removal::Forget(wire_path(&cache)),
                Removal::Remove(wire_path(old)),
            ];
            place.remove_from_base(removals);
            place.put_into_base(&[(new, "directory"), (&format!("{new}/main"), "new")]);

            assert_eq!(place.copy(&[&format!("{new}/log")]), []);

            let mut names: Vec<_> = fs::read_dir(place.path("new").join(old))
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            names.sort();

            let expected: &[_] = match is_one_directory {
                true => &["output"],
                false => &["log", "output"],
            };
            assert_eq!(names, expected, "{old}");
        }
    }

    #[tokio::test]
    async fn of_a_skipped_path_leave_it_out() {
        for [on_disk, skipped] in SPELLINGS {
            let mut place = Place::new().await;
            for path in ["build/result", on_disk, &format!("build/{on_disk}/log")] {
                place.write(&format!("base/{path}"));
            }

            if !place.path("base").join(skipped).exists() {
                continue;
            }

            let log = place.path("base/build").join(on_disk).join("log");
            place.after_each_unit(move || fs::write(&log, "more").unwrap());

            assert_eq!(place.copy(&[skipped, &format!("build/{skipped}")]), []);
            assert_eq!(place.read("new/build/result").as_deref(), Some("result"));
            for path in [on_disk, &format!("build/{on_disk}")] {
                assert!(!place.path("new").join(path).exists(), "{path}");
            }
        }
    }

    /// On a case-insensitive volume, Yonder cannot tell which name belongs to the tracked file, so it leaves
    /// out both hard links.
    #[tokio::test]
    async fn of_a_file_with_two_names_leave_out_both() {
        let mut place = Place::new().await;
        place.put_into_base(&[("main", "main")]);
        fs::rename(place.path("base/main"), place.path("base/MAIN")).unwrap();
        fs::hard_link(place.path("base/MAIN"), place.path("base/link")).unwrap();
        let is_found = place.path("base/main").exists();

        assert_eq!(place.copy(&[]), []);
        for path in ["MAIN", "link"] {
            assert_eq!(place.path("new").join(path).exists(), !is_found, "{path}");
        }
    }
}

/// Tests relying on Unix permissions, status-change timestamps and server-only filesystem behaviour.
#[cfg(has_server)]
mod on_a_server {
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

    use rustix::fs::{CWD, FileType, Mode, mknodat};

    use super::*;
    use crate::server::system;

    #[tokio::test]
    async fn takes_a_directory_whose_name_differs_from_one_of_yonder_only_in_capitalisation() {
        let mut place = Place::new().await;
        place.put_into_base(&[("src", "directory"), ("src/main", "ours")]);

        if place.path("base/SRC").exists() {
            // Skip on case-insensitive volumes, where `src` and `SRC` are the same directory.
            return;
        }

        place.write("base/SRC/main");
        place.write("base/SRC/result");

        assert_eq!(place.copy(&[]), []);
        for name in ["main", "result"] {
            assert_eq!(
                place.read(&format!("new/SRC/{name}")).as_deref(),
                Some(name)
            );
        }
    }

    #[tokio::test]
    async fn keeps_permissions_links_and_the_times_of_directories() {
        let mut place = Place::new().await;
        place.write("base/unit/deep/program");
        symlink("deep/program", place.path("base/unit/link")).unwrap();

        let modes = [
            ("unit/deep/program", 0o4751, 0o751),
            ("unit/deep", 0o550, 0o750),
        ];
        for (path, mode, _) in modes {
            let permissions = fs::Permissions::from_mode(mode);
            fs::set_permissions(place.path("base").join(path), permissions).unwrap();
        }

        let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1000);
        for path in ["unit/deep", "unit"] {
            let directory = fs::File::open(place.path("base").join(path)).unwrap();
            directory.set_modified(old).unwrap();
        }

        assert_eq!(place.copy(&[]), []);
        for (path, _, mode) in modes {
            let found = fs::metadata(place.path("new").join(path)).unwrap();
            assert_eq!(found.mode() & 0o7777, mode, "{path}");
        }

        for path in ["unit/deep", "unit"] {
            for sync in ["base", "new"] {
                let found = fs::metadata(place.path(sync).join(path)).unwrap();
                assert_eq!(found.modified().unwrap(), old, "{sync}/{path}");
            }
        }

        let link = fs::read_link(place.path("new/unit/link")).unwrap();
        assert_eq!(link.to_str(), Some("deep/program"));

        // Restore write permission so `TestDirectory` can delete the directory on drop.
        let writable = fs::Permissions::from_mode(0o700);
        fs::set_permissions(place.path("base/unit/deep"), writable).unwrap();
    }

    /// A file timestamped in the future would look newer than every file written by the first flush.
    #[tokio::test]
    async fn leaves_out_a_file_with_a_time_in_the_future() {
        let mut place = Place::new().await;
        place.write("base/late");

        let tomorrow = SystemTime::now() + Duration::from_hours(24);
        fs::File::options()
            .write(true)
            .open(place.path("base/late"))
            .unwrap()
            .set_modified(tomorrow)
            .unwrap();

        let message = "`late` has a modification time in the future";
        assert_eq!(place.copy(&[]), [("late".to_owned(), message.to_owned())]);
    }

    /// Another program can strip directory permissions during the copy, which would leave an undeletable
    /// directory unless the user's read, write and execute bits are preserved.
    #[test]
    fn keeps_the_access_of_the_user_to_a_directory() {
        let directory = TestDirectory::new();
        let paths = ["from", "to"].map(|name| directory.path().join(name));
        let [from, to] = paths.map(|path| {
            fs::create_dir(&path).unwrap();
            fs::File::open(path).unwrap()
        });

        from.set_permissions(fs::Permissions::from_mode(0o111))
            .unwrap();
        system::copy_attributes(&from, &to, true).unwrap();
        assert_eq!(to.metadata().unwrap().mode() & 0o777, 0o711);

        // Restore permissions so `TestDirectory` can delete the directory on drop.
        let access = fs::Permissions::from_mode(0o700);
        from.set_permissions(access).unwrap();
    }

    /// Otherwise a tool caching directory listings by mtime would think the skipped subdirectory is still
    /// there.
    #[tokio::test]
    async fn gives_a_directory_without_a_skipped_path_a_new_time() {
        let mut place = Place::new().await;
        place.write("base/unit/data/kept");
        place.write("base/unit/data/logs/log");

        let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1000);
        for path in ["unit/data", "unit"] {
            let directory = fs::File::open(place.path("base").join(path)).unwrap();
            directory.set_modified(old).unwrap();
        }

        assert_eq!(place.copy(&["unit/data/logs"]), []);
        let time = |path: &str| fs::metadata(place.path(path)).unwrap().modified().unwrap();
        assert!(time("new/unit/data") > old);
        assert_eq!(time("new/unit"), old);
    }

    /// A copy mixing files from before and after a concurrent edit could be mistaken for a consistent build
    /// output.
    #[tokio::test]
    async fn leaves_out_a_whole_unit_in_which_something_changes() {
        type Change = fn(PathBuf);
        let changes: [(&str, &str, Change); 5] = [
            ("written", "deep/a", |unit| {
                fs::write(unit.join("deep/a"), "new").unwrap()
            }),
            ("replaced by an old file", "deep/a", |unit| {
                fs::write(unit.join("other"), "new").unwrap();
                let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1000);
                fs::File::options()
                    .write(true)
                    .open(unit.join("other"))
                    .unwrap()
                    .set_modified(old)
                    .unwrap();
                fs::rename(unit.join("other"), unit.join("deep/a")).unwrap();
            }),
            ("removed", "deep", |unit| {
                fs::remove_file(unit.join("deep/b")).unwrap()
            }),
            ("added", "deep/c", |unit| {
                fs::write(unit.join("deep/c"), "new").unwrap()
            }),
            ("mode", "deep/a", |unit| {
                let permissions = fs::Permissions::from_mode(0o600);
                fs::set_permissions(unit.join("deep/a"), permissions).unwrap();
            }),
        ];

        for (case, path, change) in changes {
            let mut place = Place::new().await;
            place.put_into_base(&[("src", "directory")]);
            for path in ["src/unit/deep/a", "src/unit/deep/b", "whole/file"] {
                place.write(&format!("base/{path}"));
            }

            let unit = place.path("base/src/unit");
            let is_done = AtomicUsize::new(0);
            place.after_each_unit(move || {
                if is_done.fetch_add(1, Ordering::Relaxed) == 0 {
                    change(unit.clone());
                }
            });

            let left_out = changed("src/unit", &format!("src/unit/{path}"));
            assert_eq!(place.copy(&[]), [left_out], "{case}");
            assert!(!place.path("new/src/unit").exists(), "{case}");
            assert!(place.path("new/whole/file").exists(), "{case}");
        }
    }

    /// Lossy UTF-8 conversion maps invalid byte sequences to `\u{fffd}`, colliding with real `\u{fffd}`
    /// names. macOS rejects non-UTF-8 names.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn leaves_out_names_that_are_not_valid_unicode() {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

        let mut place = Place::new().await;
        place.put_into_base(&[("src", "directory")]);

        let long_name = [0xff; 200];
        for unit in ["unit", "src"] {
            place.write(&format!("base/{unit}/\u{fffd}"));
            for name in [&b"\xff"[..], &long_name] {
                let path = place.path("base").join(unit).join(OsStr::from_bytes(name));
                fs::write(path, "").unwrap();
            }
        }

        let long = "\u{fffd}".repeat(200);
        let invalid = |unit: &str, path: &str| {
            let cause = format!("`{path}` is not valid Unicode");
            (unit.to_owned(), cause)
        };

        let [first, second] =
            ["src/\u{fffd}", &format!("src/{long}")].map(|path| invalid(path, path));
        let in_unit = invalid("unit", "unit/\u{fffd}");

        assert_eq!(place.copy(&[]), [first, second, in_unit]);
        assert!(place.path("new/src/\u{fffd}").exists());
        assert!(!place.path("new/unit").exists());
    }

    /// Paths here reach 3,500 bytes, which exceeds macOS's 1,024-byte `PATH_MAX`.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn says_that_the_list_is_cut() {
        let names = vec!["x".repeat(250); 14];

        // First case exceeds the entry-count limit, and the second exceeds the total path-length limit.
        for (count, depth) in [(101, 0), (100, 14)] {
            let mut place = Place::new().await;

            let paths: Vec<_> = (1..=depth).map(|depth| names[..depth].join("/")).collect();
            let directories: Vec<_> = paths.iter().map(|path| (&**path, "directory")).collect();
            place.put_into_base(&directories);
            place.list();

            let directory = place.path("base").join(names[..depth].join("/"));
            for number in 100..100 + count {
                fs::write(directory.join(number.to_string()), "").unwrap();
            }

            let left_out = left_out(place.create(&[]));
            let message = "more paths were left out than this list can hold";
            assert_eq!(left_out[0], (".".to_owned(), message.to_owned()));
            assert!(left_out[1].0.ends_with("100"), "{left_out:?}");

            let length: usize = left_out
                .iter()
                .map(|(path, message)| path.len() + message.len())
                .sum();
            assert!(left_out.len() <= 1 + 100 && length < 300 * 1024);
        }
    }

    /// Each directory level uses stack space, so unbounded recursion would overflow the stack and crash the
    /// server.
    #[tokio::test]
    async fn leaves_out_what_is_too_deep() {
        let mut place = Place::new().await;
        let path = |name: &str, depth: usize| vec![name; depth].join("/");

        let ours: Vec<_> = (1..=150).map(|depth| path("a", depth)).collect();
        let directories: Vec<_> = ours.iter().map(|path| (&**path, "directory")).collect();
        place.put_into_base(&directories);
        fs::create_dir_all(place.path("base").join(path("b", 150))).unwrap();

        let too_deep = |unit: String, name| {
            let cause = format!("`{}` is nested too deeply", path(name, 101));
            (unit, cause)
        };
        let expected = [too_deep(path("a", 101), "a"), too_deep("b".to_owned(), "b")];
        assert_eq!(place.copy(&[]), expected);
    }

    #[tokio::test]
    async fn leaves_out_a_whole_unit_that_cannot_be_copied() {
        let mut place = Place::new().await;
        for unit in ["closed", "pipe", "whole"] {
            place.write(&format!("base/{unit}/deep/file"));
        }

        let pipe = place.path("base/pipe/deep/pipe");
        mknodat(CWD, &pipe, FileType::Fifo, Mode::RWXU, 0).unwrap();

        let closed = fs::Permissions::from_mode(0o0);
        fs::set_permissions(place.path("base/closed/deep/file"), closed).unwrap();

        // `root` can read everything.
        let is_root = rustix::process::geteuid().is_root();

        let left_out = place.copy(&[]);
        let units: Vec<_> = left_out.iter().map(|(unit, _)| unit.as_str()).collect();
        let expected = ["closed", "pipe"];
        assert_eq!(units, expected[usize::from(is_root)..]);

        let causes: Vec<_> = left_out.iter().map(|(_, cause)| cause.as_str()).collect();
        let pipe_cause = "`pipe/deep/pipe` is a socket, a named pipe or a device";
        assert!(causes.ends_with(&[pipe_cause]), "{causes:?}");

        assert!(place.path("new/whole/deep/file").exists());
        assert!(!place.path("new/pipe").exists());
        assert_eq!(place.path("new/closed").exists(), is_root);
    }
}
