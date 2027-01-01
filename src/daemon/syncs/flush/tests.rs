use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    pin::pin,
    sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

use tokio::time::{advance, timeout};

use super::{
    failure::MAX_FAILED,
    outgoing::Step,
    rounds::{Answers, Next, next},
    unfinished::Unfinished,
    *,
};
use crate::{
    daemon::{
        fake::{Condition, Network},
        local::LocalDirectory,
        primary::Primary,
        syncs::tests::{create, expect_error, key, name, network, replace_directory, states},
    },
    ipc::{flush::PathList, sync::State},
    protocol::{
        change::{self, FailureReason},
        message::{Failure, FileCheck, MAX_OPEN_SYNCS, MAX_UNANSWERED, Reply, Request, SyncKey},
    },
    sync::source::tests::plain_file,
    sync::{
        id::Id,
        index::{ContentId, Digest},
        path::WirePath,
    },
    test_directory::link_directory,
    test_moments::{self, Moment},
};

mod base;
mod changes_meanwhile;
mod convergence;
mod convergence_with_changes_meanwhile;
mod copies;
mod interrupted_server;
pub use convergence::Locked;

/// Both the user and the daemon can start the flush.
const CALLERS: [Caller; 2] = [Caller::Command, Caller::Watcher];

/// Timeout for tests waiting on an operation that might hang. A busy disk can make a flush take many seconds.
pub const TIME_LIMIT: Duration = Duration::from_secs(60);

fn server(name: &str) -> ServerName {
    name.to_owned().try_into().unwrap()
}

fn named(names: &[&str]) -> FlushedSyncs {
    FlushedSyncs::Named(names.iter().map(|one| name(one)).collect())
}

/// Creates a network with the sync `my-project` on `servers`, containing a single `file`.
async fn with_sync(servers: &[&str]) -> (Network, Arc<Syncs>) {
    let network = network(servers);
    fs::write(network.path("my-project/file"), "content").unwrap();

    let syncs = network.syncs();
    create(&network, &syncs, "my-project", servers)
        .await
        .unwrap();

    (network, syncs)
}

/// Flushes `my-project`, and returns the result for each server.
async fn flush_all(syncs: &Arc<Syncs>) -> Vec<FlushedCopy> {
    let mut flushed = syncs
        .flush(named(&["my-project"]), BTreeSet::new(), None)
        .await
        .unwrap();
    flushed.syncs.remove(0).servers
}

/// Connects as a command does.
async fn command_connection(syncs: &Syncs) -> Arc<Primary> {
    let server = server("devbox");
    syncs.primary(&server, Caller::Command).await.unwrap()
}

/// Creates a sync, and returns the connection to its server.
async fn connect() -> (Network, Arc<Primary>) {
    let (network, syncs) = with_sync(&["devbox"]).await;
    let primary = command_connection(&syncs).await;
    (network, primary)
}

/// Flushes a sync that is on one server.
async fn flush_named(syncs: &Arc<Syncs>, name: &str) -> FlushedCopy {
    let mut flushed = syncs
        .flush(named(&[name]), BTreeSet::new(), None)
        .await
        .unwrap();
    flushed.syncs.remove(0).servers.remove(0)
}

/// Flushes `my-project`, which is on one server.
async fn flush(syncs: &Arc<Syncs>) -> FlushedCopy {
    flush_all(syncs).await.remove(0)
}

/// Flushes `my-project` to a server that replies with `first` to the initial index comparison and accepts
/// everything afterwards. The initial comparison runs between scanning and sending.
async fn flush_after(
    network: &Network,
    first: impl FnOnce() -> Vec<Reply> + 'static,
) -> FlushedCopy {
    type First = Box<dyn FnOnce() -> Vec<Reply>>;

    thread_local! {
        static FIRST: RefCell<Option<First>> = const { RefCell::new(None) };
    }

    FIRST.set(Some(Box::new(first)));

    let answer = |request: &Request| match request {
        Request::CompareIndex { .. } => match FIRST.take() {
            Some(first) => first(),
            None => vec![Reply::IndexEqual],
        },
        _ => vec![Reply::Changed {
            failed: Vec::new(),
            overwritten: Vec::new(),
        }],
    };

    network.set("devbox", Condition::Answers(answer));
    flush(&network.syncs()).await
}

#[track_caller]
fn expect_success(copy: &FlushedCopy) -> &CopyChanges {
    assert!(copy.up_to_date, "{copy:?}");
    assert!(copy.error.is_none() && copy.failed.is_empty(), "{copy:?}");
    copy.changes.as_ref().unwrap()
}

/// Checks that a flush failed with `code` and `exit_code`, and that its hint contains `hint`. An empty
/// `hint` also allows an error without one.
#[track_caller]
fn expect_failure(copy: &FlushedCopy, code: &str, exit_code: u8, hint: &str) -> CliError {
    assert!(!copy.up_to_date, "{copy:?}");
    let error = copy.error.clone().expect("the flush failed");
    assert_eq!(
        (&*error.code, error.exit_code),
        (code, exit_code),
        "{error:?}"
    );

    let actual = error.hint.as_deref().unwrap_or_default();
    assert!(actual.contains(hint), "{error:?}");
    assert!(!actual.contains("--yes"), "{error:?}");

    error
}

async fn flush_as(syncs: &Arc<Syncs>, caller: Caller) -> FlushedCopy {
    let key = key(syncs, "my-project").await.unwrap();
    let server = server("devbox");
    syncs
        .flush_copy(&key, &server, caller, &CancellationToken::new())
        .await
        .0
}

mod changes {
    use super::*;

    #[tokio::test]
    async fn are_counted_and_named() {
        let (network, syncs) = with_sync(&["devbox"]).await;

        let write = |path: &str, content: &str| {
            let path = network.path("my-project").join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, content).unwrap();
        };

        write("directory/old", "old");
        write("ignored", "old");
        write("lost", "old");
        expect_success(&flush(&syncs).await);

        write("file", "new");
        write("new/file", "new");
        write(".yonderignore", "ignored\n");
        fs::remove_dir_all(network.path("my-project/directory")).unwrap();
        fs::remove_file(network.path("devbox/my-project/lost")).unwrap();

        let copy = flush(&syncs).await;

        let list = |paths: &[&str]| -> PathList {
            let paths: Vec<_> = paths.iter().map(|path| (*path).to_owned()).collect();
            paths.into()
        };
        let expected = CopyChanges {
            copied: list(&[".yonderignore", "new/", "new/file"]),
            changed: list(&["file"]),
            removed: list(&["directory/", "directory/old"]),
            restored: list(&["lost"]),
            kept: list(&["ignored"]),
        };

        assert_eq!(expect_success(&copy), &expected);
        assert!(network.path("devbox/my-project/ignored").exists());

        let again = flush(&syncs).await;
        assert_eq!(expect_success(&again), &CopyChanges::default());
    }

    /// A program on the server can put the content back after the server has compared its files.
    #[tokio::test]
    async fn do_not_name_a_file_that_the_server_did_not_have_to_overwrite() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        drop(syncs);

        let copy = flush_after(&network, || {
            let file = "file".to_owned().try_into().unwrap();
            vec![Reply::Drifted(vec![file]), Reply::IndexEqual]
        });
        assert_eq!(expect_success(&copy.await).restored.paths, [""; 0]);
    }

    /// Because the daemon already knows the server's index, it sends changes before the server inspects its
    /// own files.
    #[tokio::test]
    async fn name_what_they_overwrite_on_the_server() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        for file in ["edited", "gone-here", "gone-there", "large", "untouched"] {
            fs::write(network.path("my-project").join(file), "old").unwrap();
        }
        fs::create_dir(network.path("my-project/directory")).unwrap();
        expect_success(&flush(&syncs).await);

        let theirs = network.path("devbox/my-project");
        for file in ["edited", "gone-here", "large"] {
            fs::write(theirs.join(file), "theirs").unwrap();
        }
        fs::remove_file(theirs.join("gone-there")).unwrap();
        fs::remove_dir(theirs.join("directory")).unwrap();
        fs::write(theirs.join("directory"), "theirs").unwrap();

        for file in ["edited", "file", "gone-there", "untouched"] {
            fs::write(network.path("my-project").join(file), "new").unwrap();
        }
        fs::write(network.path("my-project/large"), vec![7; 100_000]).unwrap();
        fs::remove_file(network.path("my-project/gone-here")).unwrap();

        let copy = flush(&syncs).await;
        let overwritten = ["directory/", "edited", "gone-here", "gone-there", "large"];
        assert_eq!(expect_success(&copy).restored.paths, overwritten);
    }

    /// Windows matches a file under any capitalisation, whereas Linux distinguishes capitalisations.
    #[tokio::test]
    async fn can_be_only_in_the_capitalisation_of_a_name() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let ours = network.path("my-project");
        fs::create_dir(ours.join("docs")).unwrap();
        fs::write(ours.join("docs/page"), "old").unwrap();
        expect_success(&flush(&syncs).await);

        fs::rename(ours.join("docs"), ours.join("Docs")).unwrap();
        fs::write(ours.join("Docs/page"), "new").unwrap();
        fs::rename(ours.join("file"), ours.join("FILE")).unwrap();

        let copy = flush(&syncs).await;
        let changes = expect_success(&copy);
        assert_eq!(changes.copied.paths, ["Docs/", "Docs/page", "FILE"]);
        assert_eq!(changes.removed.paths, ["docs/", "docs/page", "file"]);
        assert_eq!(changes.restored.paths, [""; 0]);

        let mut names: Vec<_> = fs::read_dir(network.path("devbox/my-project"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        assert_eq!(names, ["Docs", "FILE"]);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn copy_a_locked_file_under_another_capitalisation_once_it_can_be_read() {
        use std::os::windows::fs::OpenOptionsExt;

        let (network, syncs) = with_sync(&["devbox"]).await;
        expect_success(&flush(&syncs).await);

        let ours = network.path("my-project");
        fs::create_dir(ours.join("docs")).unwrap();
        fs::write(ours.join("docs/page"), "content").unwrap();
        expect_success(&flush(&syncs).await);

        fs::rename(ours.join("file"), ours.join("FILE")).unwrap();
        fs::rename(ours.join("docs"), ours.join("Docs")).unwrap();

        let locked = ["FILE", "Docs/page"].map(|path| {
            fs::File::options()
                .read(true)
                .share_mode(0)
                .open(ours.join(path))
                .unwrap()
        });

        let copy = flush(&syncs).await;
        drop(locked);

        expect_failure(&copy, "file-unreadable", 6, "Close the program");
        let failed: BTreeSet<_> = copy.failed.iter().map(|one| &*one.path).collect();
        assert_eq!(failed, BTreeSet::from(["Docs/page", "FILE"]));

        expect_success(&flush(&syncs).await);
        for path in ["FILE", "Docs/page"] {
            let theirs = network.path("devbox/my-project").join(path);
            assert!(theirs.is_file(), "{path}");
        }
    }

    /// Only Linux can have both names in one directory by default.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn stop_before_they_send_two_names_that_the_server_cannot_tell_apart() {
        for caller in CALLERS {
            let (network, connected) = with_sync(&["devbox"]).await;
            expect_success(&flush(&connected).await);
            drop(connected);
            network.ignore_case("devbox");
            let syncs = network.syncs();
            command_connection(&syncs).await;

            let (ours, theirs) = (
                network.path("my-project"),
                network.path("devbox/my-project"),
            );
            fs::remove_file(ours.join("file")).unwrap();
            for directory in ["Src", "src"] {
                fs::create_dir(ours.join(directory)).unwrap();
                fs::write(ours.join(directory).join("x"), directory).unwrap();
            }

            let copy = flush_as(&syncs, caller).await;
            let error = expect_failure(&copy, "name-clash", 6, "rename one of the two");
            assert!(error.message.ends_with(": `Src` and `src`"), "{error:?}");
            assert!(theirs.join("file").exists());
            assert!(!theirs.join("Src").exists() && !theirs.join("src").exists());

            fs::remove_dir_all(ours.join("Src")).unwrap();
            expect_success(&flush_as(&syncs, caller).await);
            assert_eq!(fs::read_to_string(theirs.join("src/x")).unwrap(), "src");
            assert!(!theirs.join("file").exists());
        }
    }

    /// The file system of the test server tells the names apart, so `x` stands for the file that both share.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn keep_a_file_that_has_two_names_on_the_server_when_one_is_deleted() {
        let (network, connected) = with_sync(&["devbox"]).await;
        let (ours, theirs) = (
            network.path("my-project"),
            network.path("devbox/my-project"),
        );
        fs::write(ours.join("x"), "same").unwrap();
        expect_success(&flush(&connected).await);
        drop(connected);
        network.ignore_case("devbox");
        let syncs = network.syncs();
        command_connection(&syncs).await;

        // The scan misses `x`, so the flush sends `X`. The next scan finds both.
        fs::remove_file(ours.join("x")).unwrap();
        fs::write(ours.join("X"), "same").unwrap();
        let missed = ours.join("x");
        let is_compare = |request: &Request| matches!(request, Request::CompareIndex { .. });
        network.before("devbox", is_compare, move || {
            fs::write(missed, "same").unwrap();
        });
        let copy = flush_as(&syncs, Caller::Watcher).await;
        expect_failure(&copy, "name-clash", 6, "rename one of the two");
        assert_eq!(fs::read_to_string(theirs.join("X")).unwrap(), "same");

        fs::remove_file(ours.join("x")).unwrap();
        expect_success(&flush_as(&syncs, Caller::Watcher).await);
        for name in ["X", "x"] {
            assert_eq!(fs::read_to_string(theirs.join(name)).unwrap(), "same");
        }
    }

    /// The server-side edit is already gone, even when another path keeps the server from being up to date.
    #[tokio::test]
    async fn name_what_they_overwrite_before_they_fail() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let ours = network.path("my-project/src");
        fs::create_dir(&ours).unwrap();
        fs::write(ours.join("a"), "old").unwrap();
        expect_success(&flush(&syncs).await);

        let theirs = network.path("devbox/my-project/src");
        fs::write(theirs.join("a"), "theirs").unwrap();
        fs::write(theirs.join("other"), "theirs").unwrap();

        fs::remove_dir_all(&ours).unwrap();
        fs::write(&ours, "a file").unwrap();

        let copy = flush(&syncs).await;
        assert!(!theirs.join("a").exists());
        expect_failure(&copy, "path-blocked", 6, "yonder path");
        assert_eq!(copy.changes.unwrap().restored.paths, ["src/a"]);
    }

    /// The real test server cannot store device names on Windows, so a fake server stands in for it.
    #[cfg(windows)]
    #[tokio::test]
    async fn can_be_a_directory_whose_name_was_a_device_once() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        drop(syncs);

        let root = fs::canonicalize(network.path("my-project")).unwrap();
        let names = ["aux", "con", "nul.d"];
        for name in names {
            fs::create_dir(root.join(name)).unwrap();
        }

        let file = (
            "aux".to_owned().try_into().unwrap(),
            Entry::file(ContentId([0; 32])),
        );
        let flushing = flush_after(&network, || {
            vec![Reply::IndexPart(vec![file]), Reply::IndexEnd]
        });
        let copy = flushing.await;

        for name in names {
            fs::remove_dir(root.join(name)).unwrap();
        }

        let changes = expect_success(&copy);
        assert_eq!(changes.copied.paths, ["con/", "file", "nul.d/"]);
        assert_eq!(changes.changed.paths, ["aux/"]);
    }

    /// Yonder cannot sync a socket, so one must not make every flush fail.
    #[cfg(unix)]
    #[tokio::test]
    async fn leave_out_what_cannot_be_synced() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let socket = network.path("my-project/socket");
        let _socket = std::os::unix::net::UnixListener::bind(socket).unwrap();

        let copy = flush(&syncs).await;
        expect_success(&copy);
        assert_eq!(copy.left_out[0].path, "socket");
    }

    /// Without comparing against the server's index, deleted files would stay on the server forever.
    #[tokio::test]
    async fn reach_a_server_whose_index_the_daemon_does_not_know() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        expect_success(&flush(&syncs).await);

        drop(syncs);
        fs::remove_file(network.path("my-project/file")).unwrap();

        let copy = flush(&network.syncs()).await;
        assert_eq!(expect_success(&copy).removed.paths, ["file"]);
        assert!(!network.path("devbox/my-project/file").exists());
    }

    /// Both the large file and the 1500 long-named files span many messages, and only a bounded number can be
    /// in flight without a reply.
    #[tokio::test]
    async fn can_be_larger_than_every_limit() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let mut noise = vec![0; MAX_UNANSWERED + 1024 * 1024];
        getrandom::fill(&mut noise).unwrap();
        fs::write(network.path("my-project/large"), &noise).unwrap();

        let long = "name".repeat(50);
        for number in 0..1500 {
            let path = network.path(&format!("my-project/{number}-{long}"));
            fs::write(path, []).unwrap();
        }

        assert_eq!(expect_success(&flush(&syncs).await).copied.count, 1502);
        let copied = fs::read(network.path("devbox/my-project/large")).unwrap();
        assert!(copied == noise);
    }
}

#[cfg(any(windows, has_server))]
mod executable_bits {
    use super::*;

    #[track_caller]
    fn expect_changed(copy: &FlushedCopy, changed: &[&str], restored: &[&str]) {
        let changes = expect_success(copy);
        assert_eq!(changes.changed.paths, changed);
        assert_eq!(changes.restored.paths, restored);
    }

    /// Flushes as the watcher and then as a command after someone edited `a` and `b` on the server, while
    /// locally only `a`'s executable metadata and `c`'s content changed.
    async fn expect_edits_until_a_command(network: &Network, syncs: &Arc<Syncs>, new: &str) {
        let theirs = |path: &str| network.path("devbox/my-project").join(path);
        for path in ["a", "b"] {
            fs::write(theirs(path), "edited").unwrap();
        }
        fs::write(network.path("my-project/c"), new).unwrap();

        let key = key(syncs, "my-project").await.unwrap();
        let server = server("devbox");
        let (copy, ..) = syncs
            .flush_copy(&key, &server, Caller::Watcher, &CancellationToken::new())
            .await;

        // On Windows, it does not count as a change of `a` that git tracks the file or stops tracking it.
        let changed = if cfg!(windows) {
            &["c"][..]
        } else {
            &["a", "c"]
        };
        expect_changed(&copy, changed, &[]);

        let read = |path: &str| fs::read_to_string(theirs(path)).unwrap();
        assert_eq!(["a", "b", "c"].map(read), ["edited", "edited", new]);

        expect_changed(&flush(syncs).await, &[], &["a", "b"]);
        assert_eq!(["a", "b"].map(read), ["old"; 2]);
    }

    #[cfg(has_server)]
    mod of_a_file_system {
        use std::{
            os::unix::fs::{MetadataExt, PermissionsExt},
            path::Path,
        };

        use super::*;
        use crate::ipc::flush::VerificationResult;

        fn mode(path: &Path) -> u32 {
            fs::metadata(path).unwrap().mode() & 0o777
        }

        fn set_mode(path: &Path, mode: u32) {
            fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
        }

        #[tokio::test]
        async fn follow_a_change_of_only_the_bit() {
            let (network, syncs) = with_sync(&["devbox"]).await;
            let ours = network.path("my-project/file");
            let theirs = network.path("devbox/my-project/file");
            expect_success(&flush(&syncs).await);

            let inode_before = fs::metadata(&theirs).unwrap().ino();
            for (new_mode, expected_bit) in [(0o755, 0o100), (0o644, 0)] {
                set_mode(&ours, new_mode);
                expect_changed(&flush(&syncs).await, &["file"], &[]);
                assert_eq!(mode(&theirs) & 0o100, expected_bit);
            }

            assert_eq!(fs::metadata(&theirs).unwrap().ino(), inode_before);
        }

        #[tokio::test]
        async fn do_not_undo_an_edit_on_the_server() {
            let (network, syncs) = with_sync(&["devbox"]).await;
            for path in ["a", "b", "c"] {
                fs::write(network.path("my-project").join(path), "old").unwrap();
            }
            expect_success(&flush(&syncs).await);

            for (new_mode, new_content) in [(0o755, "one"), (0o644, "two")] {
                set_mode(&network.path("my-project/a"), new_mode);
                expect_edits_until_a_command(&network, &syncs, new_content).await;
            }
        }

        /// The server cannot update the executable bit of these files in place, so the client has to send
        /// them.
        #[tokio::test]
        async fn follow_a_change_when_the_server_needs_a_new_file() {
            type Change = fn(&Path, &Path);
            let changes: [Change; 2] = [
                |theirs, outside| fs::hard_link(theirs, outside).unwrap(),
                |theirs, outside| {
                    fs::copy(theirs, outside).unwrap();
                    set_mode(theirs, 0o000);
                },
            ];

            for change in changes {
                let (network, syncs) = with_sync(&["devbox"]).await;
                let theirs = network.path("devbox/my-project/file");
                let outside = network.path("outside");
                expect_success(&flush(&syncs).await);

                change(&theirs, &outside);
                set_mode(&network.path("my-project/file"), 0o755);
                expect_success(&flush(&syncs).await);
                assert_eq!(mode(&theirs) & 0o100, 0o100);
                assert_eq!(mode(&outside), 0o644);
            }
        }

        /// The server names only the first thousand paths that failed.
        #[tokio::test]
        async fn follow_a_change_when_the_server_needs_many_new_files() {
            const COUNT: usize = 2 * MAX_FAILED + 100;

            let (network, syncs) = with_sync(&["devbox"]).await;
            let ours = |number: usize| network.path(&format!("my-project/{number}"));
            for number in 0..COUNT {
                fs::write(ours(number), "").unwrap();
            }
            expect_success(&flush(&syncs).await);

            fs::create_dir(network.path("outside")).unwrap();
            for number in 0..COUNT {
                let theirs = network.path(&format!("devbox/my-project/{number}"));
                fs::hard_link(theirs, network.path(&format!("outside/{number}"))).unwrap();
                set_mode(&ours(number), 0o755);
            }

            expect_success(&flush(&syncs).await);
        }

        /// Advising the user to run `yonder flush` again would not help when the directory is not writable.
        #[tokio::test]
        async fn that_need_a_new_file_fail_with_the_reason_that_there_can_be_none() {
            if rustix::process::geteuid().is_root() {
                // `root` can write everywhere.
                return;
            }

            let (network, syncs) = with_sync(&["devbox"]).await;
            expect_success(&flush(&syncs).await);

            let directory = network.path("devbox/my-project");
            fs::hard_link(directory.join("file"), network.path("elsewhere")).unwrap();
            set_mode(&network.path("my-project/file"), 0o755);
            set_mode(&directory, 0o555);

            let copy = flush(&syncs).await;
            set_mode(&directory, 0o755);
            expect_failure(&copy, "path-failed", 6, "who can write to that path");

            expect_success(&flush(&syncs).await);
        }

        #[tokio::test]
        async fn are_restored_after_someone_changed_them_on_the_server() {
            let (network, syncs) = with_sync(&["devbox"]).await;
            let sync = name("my-project");
            let theirs = network.path("devbox/my-project/file");
            expect_success(&flush(&syncs).await);

            set_mode(&theirs, 0o755);
            let verified = syncs.verify(&sync, BTreeSet::new()).await.unwrap();
            let copy = &verified.servers[0];
            assert_eq!(copy.result, VerificationResult::Different);
            assert_eq!(copy.changed_on_server, ["file"]);

            expect_changed(&flush(&syncs).await, &[], &["file"]);
            assert_eq!(mode(&theirs), 0o644);
            expect_changed(&flush(&syncs).await, &[], &[]);
        }

        #[tokio::test]
        async fn that_someone_changed_while_a_pattern_left_out_the_file_are_named() {
            let (network, syncs) = with_sync(&["devbox"]).await;
            let ignore_file = network.path("my-project/.yonderignore");
            fs::write(&ignore_file, "").unwrap();
            expect_success(&flush(&syncs).await);

            fs::write(&ignore_file, "file\n").unwrap();
            expect_success(&flush(&syncs).await);

            let theirs = network.path("devbox/my-project/file");
            set_mode(&theirs, 0o755);
            fs::write(&ignore_file, "").unwrap();

            let copy = flush(&syncs).await;
            assert_eq!(expect_success(&copy).restored.paths, ["file"]);
            assert_eq!(mode(&theirs), 0o644);
        }
    }

    #[cfg(windows)]
    mod of_git {
        use super::*;
        use crate::{
            ipc::{flush::VerificationResult, sync::DifferentPaths},
            sync::{index::Executable, scan::Reads},
            test_git,
        };

        fn git(network: &Network, arguments: &[&str]) {
            test_git::run(&network.path("my-project"), arguments);
        }

        /// Creates a sync in a git working tree tracking `files`. Paths ending in `script` are marked
        /// executable.
        async fn with_repository(files: &[&str]) -> (Network, Arc<Syncs>) {
            let (network, syncs) = with_sync(&["devbox"]).await;
            fs::write(network.path("my-project/.yonderignore"), ".git\n").unwrap();
            git(&network, &["init", "--quiet"]);
            add(&network, "", files);
            (network, syncs)
        }

        fn add(network: &Network, repository: &str, files: &[&str]) {
            let root = network.path("my-project").join(repository);
            for file in files {
                let path = root.join(file);
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::write(path, *file).unwrap();

                let bit = if file.ends_with("script") { "+x" } else { "-x" };
                test_git::run(&root, &["add", &format!("--chmod={bit}"), file]);
            }
        }

        /// Adds submodules without their files.
        fn add_submodules(network: &Network, paths: &[&str]) {
            for path in paths {
                let entry = format!("160000,{},{path}", "1".repeat(40));
                git(network, &["update-index", "--add", "--cacheinfo", &entry]);
                fs::create_dir(network.path("my-project").join(path)).unwrap();
            }
        }

        /// Returns the executable bit that a scan finds for `path`.
        async fn bit(syncs: &Syncs, path: &str) -> Executable {
            let key = key(syncs, "my-project").await.unwrap();
            let sync = syncs.sync(&key).await.unwrap();
            let scanned = syncs
                .scan(&key.name, &sync, Reads::Changed)
                .await
                .unwrap()
                .unwrap();

            let path = WirePath::try_from(path.to_owned()).unwrap();
            scanned.scan.index[&path].executable()
        }

        #[tokio::test]
        async fn follow_a_change_of_only_the_index() {
            let (network, syncs) = with_sync(&["devbox"]).await;
            fs::write(network.path("my-project/.yonderignore"), ".git\n").unwrap();
            git(&network, &["init", "--quiet"]);
            git(&network, &["add", "file"]);
            expect_success(&flush(&syncs).await);

            git(&network, &["update-index", "--chmod=+x", "file"]);
            let report = syncs.status(name("my-project")).await.unwrap();
            let differences = report.syncs[0].servers[0].differences.as_ref().unwrap();
            assert_eq!(differences.change, ["file"]);

            expect_changed(&flush(&syncs).await, &["file"], &[]);
            expect_changed(&flush(&syncs).await, &[], &[]);
        }

        /// The text is the path of the file with the patterns. As a pattern, it would let the files through that
        /// those patterns exclude.
        #[tokio::test]
        async fn refuse_an_ignore_file_that_git_has_as_a_symlink() {
            let (network, syncs) = with_repository(&["secret"]).await;
            fs::write(network.path("my-project/.yonderignore"), "config/ignore").unwrap();
            let entry = format!("120000,{},.yonderignore", "1".repeat(40));
            git(&network, &["update-index", "--add", "--cacheinfo", &entry]);

            let copy = flush(&syncs).await;
            let error = expect_failure(&copy, "ignore-file-unusable", 6, "");
            // On Windows, the file does not look like a symlink.
            let reason = "git tracks it as a symlink";
            assert!(error.message.contains(reason), "{error:?}");
            assert!(!network.path("devbox/my-project/secret").exists());
        }

        /// The scan knows the content without opening the file.
        #[tokio::test]
        async fn fail_for_a_new_symlink_whose_text_file_cannot_be_read() {
            use std::os::windows::fs::OpenOptionsExt;

            let (network, syncs) = with_repository(&["link"]).await;
            let link = network.path("my-project/link");
            let long_ago = std::time::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
            let file = fs::File::options().write(true).open(&link).unwrap();
            file.set_modified(long_ago).unwrap();
            drop(file);
            expect_success(&flush(&syncs).await);

            let entry = format!("120000,{},link", "1".repeat(40));
            git(&network, &["update-index", "--cacheinfo", &entry]);
            let mut options = fs::File::options();
            let _locked = options.read(true).share_mode(0).open(&link).unwrap();

            let copy = flush(&syncs).await;
            expect_failure(&copy, "file-unreadable", 6, "Close the program");
            assert_eq!(copy.failed[0].path, "link");
            assert!(network.path("devbox/my-project/link").exists());
        }

        #[tokio::test]
        async fn do_not_undo_an_edit_on_the_server_when_git_starts_or_stops_tracking_the_file() {
            let (network, syncs) = with_repository(&[]).await;
            for path in ["a", "b", "c"] {
                fs::write(network.path("my-project").join(path), "old").unwrap();
            }
            expect_success(&flush(&syncs).await);

            let remove = ["rm", "--quiet", "--cached", "a"];
            for (change, new) in [(&["add", "a"][..], "one"), (&remove, "two")] {
                git(&network, change);
                expect_edits_until_a_command(&network, &syncs, new).await;
            }
        }

        /// Neither a byte nor a mode changes on the server.
        #[tokio::test]
        async fn are_no_difference_when_git_starts_or_stops_tracking_a_file() {
            let (network, syncs) = with_repository(&[]).await;
            let sync = name("my-project");
            expect_success(&flush(&syncs).await);

            for (change, expected) in [
                (&["add", "file"][..], Executable::No),
                (
                    &["rm", "--quiet", "--cached", "file"],
                    Executable::NotSpecified,
                ),
            ] {
                git(&network, change);
                let status = syncs.status(sync.clone()).await.unwrap();
                let differences = status.syncs[0].servers[0].differences.as_ref().unwrap();
                assert_eq!(*differences, DifferentPaths::default());

                let verified = syncs.verify(&sync, BTreeSet::new()).await.unwrap();
                assert_eq!(verified.servers[0].result, VerificationResult::Equal);

                // The server still updates its index with the new executable state.
                let change_count = network.change_count("devbox");
                expect_changed(&flush(&syncs).await, &[], &[]);
                assert_eq!(network.change_count("devbox"), change_count + 1);
                assert_eq!(bit(&syncs, "file").await, expected);
            }
        }

        #[tokio::test]
        async fn that_cannot_be_read_do_not_hold_up_the_files() {
            let (network, syncs) = with_sync(&["devbox"]).await;
            let sync = name("my-project");
            fs::write(network.path("my-project/.yonderignore"), ".git\n").unwrap();
            git(&network, &["init", "--quiet"]);
            git(&network, &["add", "file"]);
            expect_success(&flush(&syncs).await);

            git(&network, &["update-index", "--split-index"]);
            fs::write(network.path("my-project/file"), "new").unwrap();

            let copy = flush(&syncs).await;
            let hint = "git update-index --no-split-index";
            expect_failure(&copy, "executable-bits-unclear", 6, hint);
            assert_eq!(copy.changes.unwrap().changed.paths, ["file"]);
            let theirs = network.path("devbox/my-project/file");
            assert_eq!(fs::read_to_string(theirs).unwrap(), "new");

            let report = syncs.status(sync.clone()).await.unwrap();
            let files = report.syncs[0].local_files.as_ref().unwrap();
            assert!(files.executable_problem.is_some());
            let verified = syncs.verify(&sync, BTreeSet::new()).await.unwrap();
            assert!(verified.local_files.executable_problem.is_some());
            assert_eq!(verified.servers[0].result, VerificationResult::Unclear);

            git(&network, &["update-index", "--no-split-index"]);
            expect_success(&flush(&syncs).await);
        }

        /// This daemon instance has never been able to read the executable bits, while the server's index
        /// still has them.
        #[tokio::test]
        async fn that_cannot_be_read_stay_as_the_server_has_them() {
            let (network, syncs) = with_repository(&["script", "edited"]).await;
            let sync = name("my-project");
            expect_success(&flush(&syncs).await);
            drop(syncs);
            git(&network, &["update-index", "--split-index"]);

            let syncs = network.syncs();
            let differences = async || {
                let mut report = syncs.status(sync.clone()).await.unwrap().syncs.remove(0);
                report.servers.remove(0).differences.unwrap()
            };
            assert_eq!(differences().await, DifferentPaths::default());

            let verified = syncs.verify(&sync, BTreeSet::new()).await.unwrap();
            assert_eq!(verified.servers[0].result, VerificationResult::Unclear);

            let change_count = network.change_count("devbox");
            let copy = flush(&syncs).await;
            expect_failure(&copy, "executable-bits-unclear", 6, "--no-split-index");
            assert_eq!(copy.changes, Some(CopyChanges::default()));
            assert_eq!(network.change_count("devbox"), change_count);

            fs::write(network.path("my-project/edited"), "new").unwrap();
            assert_eq!(differences().await.change, ["edited"]);
            let copy = flush(&syncs).await;
            assert_eq!(copy.changes.unwrap().changed.paths, ["edited"]);

            git(&network, &["update-index", "--no-split-index"]);
            expect_changed(&flush(&syncs).await, &[], &[]);
        }

        #[tokio::test]
        async fn of_a_submodule_that_a_pattern_leaves_out_do_not_matter() {
            let (network, syncs) = with_repository(&["script"]).await;
            add_submodules(&network, &["library"]);
            test_git::run(&network.path("my-project/library"), &["init", "--quiet"]);
            add(&network, "library", &["file"]);
            fs::write(network.path("my-project/library/.git/index"), "damaged").unwrap();

            // With the second pattern, the directory itself stays.
            for pattern in ["library", "library/*"] {
                let patterns = format!(".git\n{pattern}\n");
                fs::write(network.path("my-project/.yonderignore"), patterns).unwrap();
                expect_success(&flush(&syncs).await);
            }
        }

        #[tokio::test]
        async fn are_found_behind_many_submodules_without_files() {
            let (network, syncs) = with_repository(&[]).await;
            let empty: Vec<_> = (0..20).map(|number| format!("library-{number}")).collect();
            let submodules: Vec<_> = empty.iter().map(String::as_str).chain(["used"]).collect();
            add_submodules(&network, &submodules);

            test_git::run(&network.path("my-project/used"), &["init", "--quiet"]);
            add(&network, "used", &["script"]);

            assert_eq!(bit(&syncs, "used/script").await, Executable::Yes);
        }

        /// A sparse git index records only the directory, not the files git tracks inside it.
        #[tokio::test]
        async fn that_a_sparse_index_does_not_have_are_a_problem() {
            let (network, syncs) = with_repository(&["kept/file", "left/script"]).await;
            git(&network, &["commit", "--quiet", "--message=first"]);
            let sparse = ["sparse-checkout", "set", "--sparse-index", "kept"];
            git(&network, &sparse);
            expect_success(&flush(&syncs).await);

            fs::create_dir(network.path("my-project/left")).unwrap();
            fs::write(network.path("my-project/left/script"), "left/script").unwrap();

            let copy = flush(&syncs).await;
            let hint = "Add `left` to the sparse checkout";
            expect_failure(&copy, "executable-bits-unclear", 6, hint);

            git(&network, &["sparse-checkout", "add", "left"]);
            expect_success(&flush(&syncs).await);
            assert_eq!(bit(&syncs, "left/script").await, Executable::Yes);
        }

        /// Git cannot use this repository either, so there is nothing the user can do about it.
        #[tokio::test]
        async fn that_git_does_not_have_are_no_failure() {
            let (network, syncs) = with_sync(&["devbox"]).await;
            fs::write(network.path("my-project/.git"), "gitdir: C:/no/such\n").unwrap();
            expect_success(&flush(&syncs).await);
        }
    }
}

/// Checks how many bytes are transferred for an updated 4 MiB incompressible file, whose blocks have 8 KiB.
mod changed_large_file {
    use super::*;
    use crate::sync::blocks::tests::{list_of, noise};

    /// More than the messages of a flush need without any content.
    const OVERHEAD: usize = 5000;

    const LENGTH: usize = 8192;

    const SIZE: usize = 4 * 1024 * 1024;

    /// Returns the number of bytes in both directions for a flush of this change.
    async fn count_bytes(change: impl FnOnce(&mut Vec<u8>)) -> usize {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let mut content = noise(1, SIZE);
        fs::write(network.path("my-project/file"), &content).unwrap();
        expect_success(&flush(&syncs).await);

        change(&mut content);
        fs::write(network.path("my-project/file"), &content).unwrap();

        let transferred_before = network.transferred("devbox");
        expect_success(&flush(&syncs).await);

        let copied = fs::read(network.path("devbox/my-project/file")).unwrap();
        assert!(copied == content);

        (network.transferred("devbox") - transferred_before) as usize
    }

    #[tokio::test]
    async fn with_one_changed_byte_takes_a_block() {
        let count = count_bytes(|content| content[SIZE / 2] ^= 1).await;
        assert!(count < LENGTH + OVERHEAD, "{count}");
    }

    #[tokio::test]
    async fn with_an_insertion_at_the_start_takes_the_insertion() {
        let insertion = noise(2, 100_000);
        let count = count_bytes(|content| drop(content.splice(0..0, insertion))).await;
        assert!(count < 100_000 + 3 * LENGTH + OVERHEAD, "{count}");
    }

    #[tokio::test]
    async fn with_several_insertions_takes_the_insertions() {
        let insert = |content: &mut Vec<u8>| {
            for start in [SIZE / 2, SIZE / 3, 10] {
                content.splice(start..start, *b"insertion");
            }
        };
        let count = count_bytes(insert).await;
        assert!(count < 7 * LENGTH + OVERHEAD, "{count}");
    }

    #[tokio::test]
    async fn with_something_at_the_end_takes_the_addition() {
        let count = count_bytes(|content| content.extend(noise(2, 100_000))).await;
        assert!(count < 100_000 + 2 * LENGTH + OVERHEAD, "{count}");
    }

    /// The first client has not read the server's version, and the second one has.
    #[tokio::test]
    async fn takes_the_same_after_a_restart() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let ours = network.path("my-project/file");
        let mut content = noise(1, SIZE);
        fs::write(&ours, &content).unwrap();
        expect_success(&flush(&syncs).await);
        drop(syncs);

        let syncs = network.syncs();
        for (start, answer_length) in [(SIZE / 2, 20 * SIZE / LENGTH), (SIZE / 3, 0)] {
            content[start] ^= 1;
            fs::write(&ours, &content).unwrap();

            let transferred_before = network.transferred("devbox");
            expect_success(&flush(&syncs).await);
            let count = (network.transferred("devbox") - transferred_before) as usize;
            let expected = LENGTH + answer_length;
            assert!((expected..expected + OVERHEAD).contains(&count), "{count}");
            let copied = fs::read(network.path("devbox/my-project/file")).unwrap();
            assert!(copied == content);
        }
    }

    /// The server refuses the file because a regular file replaced its parent directory, and the next round
    /// recreates the directory.
    #[tokio::test]
    async fn arrives_after_it_was_given_up() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let ours = network.path("my-project/directory");
        fs::create_dir(&ours).unwrap();
        fs::write(ours.join("file"), noise(1, 1_000_000)).unwrap();
        expect_success(&flush(&syncs).await);

        let theirs = network.path("devbox/my-project/directory");
        fs::remove_dir_all(&theirs).unwrap();
        fs::write(&theirs, "theirs").unwrap();

        let content = noise(2, 1_000_000);
        fs::write(ours.join("file"), &content).unwrap();
        expect_success(&flush(&syncs).await);
        assert!(fs::read(theirs.join("file")).unwrap() == content);
    }

    /// Neither the client nor the server can see the edit before they compare the hash of the whole file. The
    /// client knows the blocks of the version that it sent, so it also has to notice that they are gone.
    #[tokio::test]
    async fn arrives_after_an_edit_on_the_server_that_keeps_the_size_and_time() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let ours = network.path("my-project/file");
        let theirs = network.path("devbox/my-project/file");
        let mut content = noise(1, 1_000_000);
        fs::write(&ours, &content).unwrap();
        expect_success(&flush(&syncs).await);

        // The server reads the file once more, and trusts its metadata from then on.
        let set_time = || {
            let time = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
            let file = fs::File::options().write(true).open(&theirs).unwrap();
            file.set_modified(time).unwrap();
        };
        set_time();
        expect_success(&flush(&syncs).await);

        let mut edited = content.clone();
        edited[200_000] ^= 1;
        fs::write(&theirs, edited).unwrap();
        set_time();
        let unseen = flush(&syncs).await;
        assert!(expect_success(&unseen).restored.paths.is_empty());

        content[800_000] ^= 1;
        fs::write(&ours, &content).unwrap();
        expect_success(&flush(&syncs).await);
        assert!(fs::read(&theirs).unwrap() == content);
    }

    /// Whenever the client has just found out which blocks the server can copy, a program on the server writes
    /// `content` there with another block changed.
    fn rewrite_before_each_copy(network: Arc<Network>, content: Vec<u8>, block: usize) {
        let is_copy = |request: &Request| matches!(request, Request::StartFile { copies, .. } if !copies.is_empty());
        let next = Arc::clone(&network);
        network.before("devbox", is_copy, move || {
            let mut changed = content.clone();
            changed[block * LENGTH] ^= 1;
            fs::write(next.path("devbox/my-project/file"), changed).unwrap();
            rewrite_before_each_copy(next, content, block + 1);
        });
    }

    #[tokio::test]
    async fn arrives_although_a_program_on_the_server_rewrites_the_file_all_the_time() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let ours = network.path("my-project/file");
        let mut content = noise(1, 300_000);
        fs::write(&ours, &content).unwrap();
        expect_success(&flush(&syncs).await);

        content[0] ^= 1;
        fs::write(&ours, &content).unwrap();
        let network = Arc::new(network);
        rewrite_before_each_copy(Arc::clone(&network), content.clone(), 1);
        expect_success(&flush(&syncs).await);
        network.cancel_before("devbox");

        let theirs = network.path("devbox/my-project/file");
        assert!(fs::read(theirs).unwrap() == content);
    }

    /// Otherwise, a server could claim to have some content, and learn from the missing question that the user
    /// has it in another sync.
    #[tokio::test]
    async fn is_asked_for_although_another_sync_has_the_same_content() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let ours = network.path("my-project/file");
        let content = noise(1, 300_000);
        fs::write(&ours, &content).unwrap();
        expect_success(&flush(&syncs).await);

        syncs.recent_lists.clear();
        let other = syncs.recent_lists.of(&Id::random());
        other.add(ContentId::of(&content), list_of(&content, 8192));

        let is_asked = Arc::new(AtomicBool::new(false));
        let asked = Arc::clone(&is_asked);
        let is_question = |request: &Request| matches!(request, Request::ListBlocks { .. });
        network.before("devbox", is_question, move || {
            asked.store(true, Ordering::Relaxed);
        });
        fs::write(&ours, noise(2, 300_000)).unwrap();
        expect_success(&flush(&syncs).await);
        assert!(is_asked.load(Ordering::Relaxed));
    }

    /// Something else can have modified, deleted or replaced the server's file since the last flush.
    #[tokio::test]
    async fn arrives_whatever_the_server_has_now() {
        let changes: [fn(&Path); 3] = [
            |file| fs::write(file, noise(3, 200_000)).unwrap(),
            |file| fs::remove_file(file).unwrap(),
            |file| {
                fs::remove_file(file).unwrap();
                fs::create_dir(file).unwrap();
            },
        ];

        let (network, syncs) = with_sync(&["devbox"]).await;
        let ours = network.path("my-project/file");
        let theirs = network.path("devbox/my-project/file");

        for (number, change) in changes.iter().enumerate() {
            fs::write(&ours, noise(number as u64, 300_000)).unwrap();
            expect_success(&flush(&syncs).await);

            change(&theirs);
            let content = noise(number as u64 + 1, 300_000);
            fs::write(&ours, &content).unwrap();

            let copy = flush(&syncs).await;
            assert_eq!(expect_success(&copy).restored.paths, ["file"]);
            assert!(fs::read(&theirs).unwrap() == content);
        }
    }
}

/// Ways a flush can end in the middle of a large file while the connection stays open.
mod unfinished_file {
    use super::*;
    use crate::sync::blocks::tests::noise;

    /// Large enough that the client waits for answers before it has sent the whole file.
    const SIZE: usize = MAX_UNANSWERED + 1_000_000;

    type OnStart = Box<dyn Fn() -> Vec<Reply>>;

    thread_local! {
        /// File numbers that the server has started (`[0]`) and given up (`[1]`).
        static FILES: RefCell<[Vec<u64>; 2]> = RefCell::default();
        /// What the server replies to the start and each part of the file.
        static ON_START: RefCell<Option<OnStart>> = RefCell::default();
        /// Whether the client has asked about the file, and has not read it again since then.
        static IS_ASKED: Arc<AtomicBool> = Arc::default();
    }

    struct Started {
        /// The synced directory.
        root: PathBuf,
        syncs: Arc<Syncs>,
        flush: tokio::task::JoinHandle<FlushedCopy>,
    }

    /// Starts flushing a new version of `file` to a server that runs `on_start` for the start and each part.
    async fn start_flush(on_start: impl Fn() -> Vec<Reply> + 'static) -> Started {
        start_flush_for(Caller::Command, on_start, |_| {}).await
    }

    /// Like [`start_flush`], but calls `prepare` with the synced directory before the flush.
    async fn start_flush_for(
        caller: Caller,
        on_start: impl Fn() -> Vec<Reply> + 'static,
        prepare: impl FnOnce(&Path),
    ) -> Started {
        let (network, syncs) = with_sync(&["devbox"]).await;
        drop(syncs);

        let known = LocalDirectory::find(&network.path("my-project")).unwrap();
        let root = known.path().to_owned();
        fs::write(root.join("file"), noise(1, SIZE)).unwrap();
        FILES.take();
        ON_START.set(Some(Box::new(on_start)));

        network.set(
            "devbox",
            Condition::Answers(|request| match request {
                Request::CompareIndex { .. } => {
                    let old = Entry::file(ContentId::of(b"old"));
                    let path = "file".to_owned().try_into().unwrap();
                    vec![Reply::IndexPart(vec![(path, old)]), Reply::IndexEnd]
                }
                Request::ListSyncs => vec![Reply::Syncs(Vec::new())],
                Request::ListBlocks { .. } => {
                    IS_ASKED.with(|is_asked| is_asked.store(true, Ordering::Relaxed));
                    vec![Reply::Blocks(None)]
                }
                Request::StartFile { number, .. } => {
                    FILES.with_borrow_mut(|files| files[0].push(*number));
                    ON_START.with_borrow(|on_start| on_start.as_ref().unwrap()())
                }
                Request::FileData { .. } => {
                    ON_START.with_borrow(|on_start| on_start.as_ref().unwrap()())
                }
                Request::GiveUpFiles { number, .. } => {
                    FILES.with_borrow_mut(|files| files[1].push(*number));
                    vec![Reply::FilesGivenUp]
                }
                _ => vec![changed()],
            }),
        );

        let syncs = network.syncs();
        // An automatic flush connects only after a command.
        command_connection(&syncs).await;
        prepare(&root);

        let flush = tokio::spawn({
            let syncs = Arc::clone(&syncs);
            async move {
                let key = key(&syncs, "my-project").await.unwrap();
                let server = server("devbox");
                syncs
                    .flush_copy(&key, &server, caller, &CancellationToken::new())
                    .await
                    .0
            }
        });

        Started { root, syncs, flush }
    }

    /// Calls `change` with the synced directory each time the client has read the first part of the file to
    /// send it.
    fn change_while_sending(
        root: &Path,
        change: impl Fn(&Path) + Send + std::marker::Sync + 'static,
    ) {
        let is_asked = IS_ASKED.with(Arc::clone);
        let directory = root.to_owned();
        let change = move |moment| {
            // A scan also reaches this moment, but always before the client asks.
            if moment == Moment::FileRead && is_asked.swap(false, Ordering::Relaxed) {
                change(&directory);
            }
        };
        test_moments::set(root, Some(Arc::new(change)));
    }

    fn changed() -> Reply {
        Reply::Changed {
            failed: Vec::new(),
            overwritten: Vec::new(),
        }
    }

    /// Waits until `FILES` satisfies `has_arrived`.
    async fn wait_until(has_arrived: impl Fn(&[Vec<u64>; 2]) -> bool) {
        let started = std::time::Instant::now();
        while !FILES.with_borrow(&has_arrived) {
            assert!(started.elapsed() < Duration::from_secs(20));
            tokio::task::yield_now().await;
        }
    }

    /// Checks that the server receives `GiveUpFiles` for the last started file.
    async fn expect_given_up() {
        wait_until(|[_, given_up]| !given_up.is_empty()).await;
        FILES.with_borrow(|[started, given_up]| {
            assert_eq!(given_up[..], started[started.len() - 1..])
        });
    }

    #[tokio::test]
    async fn is_given_up_after_an_error() {
        let started = start_flush(|| vec![Reply::Failed(Failure("no".to_owned()))]).await;
        let copy = started.flush.await.unwrap();
        assert!(copy.error.is_some());
        expect_given_up().await;
    }

    #[tokio::test]
    async fn is_given_up_when_the_answer_takes_too_long() {
        let flush = start_flush(Vec::new).await.flush;
        wait_until(|[started, _]| !started.is_empty()).await;

        // The clock stands still by itself while a thread waits for the answer.
        tokio::time::pause();
        while !flush.is_finished() {
            advance(Duration::from_millis(100)).await;
        }
        tokio::time::resume();

        let copy = flush.await.unwrap();
        expect_failure(&copy, "server-not-responding", 4, "");
        expect_given_up().await;
    }

    #[tokio::test]
    async fn is_given_up_after_a_cancellation() {
        let flush = start_flush(Vec::new).await.flush;
        wait_until(|[started, _]| !started.is_empty()).await;
        flush.abort();
        expect_given_up().await;
    }

    /// Unlike a command's index comparison, an automatic flush's comparison does not give up an unfinished
    /// file.
    #[tokio::test]
    async fn is_given_up_when_it_changes_during_every_attempt_of_an_automatic_flush() {
        let prepare = |root: &Path| {
            let seed = AtomicU64::new(2);
            change_while_sending(root, move |root| {
                let seed = seed.fetch_add(1, Ordering::Relaxed);
                fs::write(root.join("file"), noise(seed, SIZE)).unwrap();
            });
        };
        let started = start_flush_for(Caller::Watcher, || vec![changed()], prepare).await;

        let copy = started.flush.await.unwrap();
        test_moments::set(&started.root, None);
        assert!(copy.error.is_some());
        wait_until(|[started, given_up]| given_up.last() == started.last()).await;
    }

    /// The server can take minutes to copy blocks from its old file without changing any files in the
    /// meantime.
    #[tokio::test]
    async fn is_given_up_at_once_when_a_command_needs_the_sync() {
        let Started { syncs, flush, .. } = start_flush_for(Caller::Watcher, Vec::new, |_| {}).await;
        wait_until(|[started, _]| !started.is_empty()).await;

        let sync = key(&syncs, "my-project").await.unwrap();
        let turn = timeout(Duration::from_secs(10), syncs.turn(&sync.id)).await;
        turn.expect("the command waits for the server");

        let copy = flush.await.unwrap();
        assert_eq!(copy.error.unwrap().code, INTERRUPTED);
        expect_given_up().await;
    }

    /// The flush can end after the client has sent the whole file, and before the server moves the file.
    #[tokio::test]
    async fn is_given_up_until_it_is_in_its_place() {
        let Started { syncs, flush, .. } = start_flush(|| vec![changed()]).await;
        flush.abort();
        let primary = syncs.servers.current(&server("devbox")).unwrap();
        let sync = key(&syncs, "my-project").await.unwrap();
        let key = SyncKey {
            name: sync.name,
            id: sync.id,
        };

        let requests = [
            Request::StartFile {
                key: key.clone(),
                number: 1,
                path: "file".to_owned().try_into().unwrap(),
                size: 0,
                block_length: 8192,
                copies: Vec::new(),
            },
            Request::EndFile {
                key: key.clone(),
                entry: Entry::file(ContentId::of(b"")),
            },
            Request::PlaceFiles {
                key: key.clone(),
                first: 1,
            },
        ];
        for (count, given_up) in [(1, vec![1]), (2, vec![1]), (3, vec![])] {
            FILES.take();
            let mut unfinished = Unfinished::new(&primary, key.clone());
            for request in &requests[..count] {
                unfinished.send(request.clone()).await.unwrap();
            }
            drop(unfinished);

            // Another task gives up the files.
            tokio::task::yield_now().await;
            let mut last = primary.send(Request::ListSyncs).await.unwrap();
            last.answer().await.unwrap();
            assert_eq!(FILES.take()[1], given_up, "after {count} requests");
        }
    }

    /// Windows does not let anyone move the directory while the file is open.
    #[cfg(unix)]
    #[tokio::test]
    async fn is_given_up_when_the_local_directory_goes() {
        // The client sees the open file has changed, then finds the local directory is gone.
        let prepare = |root: &Path| {
            change_while_sending(root, |root| {
                fs::write(root.join("file"), noise(2, SIZE)).unwrap();
                fs::remove_file(root.join("file")).unwrap();
                fs::rename(root, root.with_file_name("moved")).unwrap();
            });
        };
        let started = start_flush_for(Caller::Command, || vec![changed()], prepare).await;

        let copy = started.flush.await.unwrap();
        test_moments::set(&started.root, None);
        expect_failure(&copy, "local-root-missing", 6, "");
        expect_given_up().await;
    }
}

/// The client still has files to read when a command needs the sync, and waits for the answer to the last
/// change.
#[tokio::test]
async fn an_interrupted_flush_ends_after_the_answers() {
    let (network, syncs) = with_sync(&["devbox"]).await;
    expect_success(&flush(&syncs).await);

    // More files than can be in flight without a reply at once.
    for number in 0..250 {
        let file = network.path(&format!("my-project/{number}"));
        let content = crate::sync::blocks::tests::noise(number, MAX_UNANSWERED / 200);
        fs::write(file, content).unwrap();
    }

    network.set_delay("devbox", Duration::from_secs(1));
    let interrupted = tokio::spawn({
        let syncs = Arc::clone(&syncs);
        async move {
            let key = key(&syncs, "my-project").await.unwrap();
            let server = server("devbox");
            syncs
                .flush_copy(&key, &server, Caller::Watcher, &CancellationToken::new())
                .await
                .0
        }
    });

    let primary = syncs.servers.current(&server("devbox")).unwrap();
    while primary.requests.unfinished_changes().is_empty() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    let key = key(&syncs, "my-project").await.unwrap();
    let _turn = syncs.turn(&key.id).await;
    let copy = interrupted.await.expect("the flush panicked");
    assert_eq!(copy.error.unwrap().code, INTERRUPTED);
    assert_eq!(primary.requests.unfinished_changes(), BTreeSet::new());
}

/// A server can hang while working, or send `Reply::Working` indefinitely on purpose.
#[tokio::test(start_paused = true)]
async fn a_flush_whose_command_has_gone_gives_way_to_a_stop() {
    let (network, syncs) = with_sync(&["devbox"]).await;
    network.set(
        "devbox",
        Condition::Answers(|request| match request {
            Request::CompareIndex { .. } => vec![Reply::Working],
            _ => Vec::new(),
        }),
    );

    drop(syncs);
    let syncs = network.syncs();
    let flush = tokio::spawn({
        let syncs = Arc::clone(&syncs);
        async move { flush(&syncs).await }
    });

    tokio::time::sleep(Duration::from_secs(5)).await;
    let my_project = name("my-project");
    let mut stop = pin!(syncs.stop(&my_project));
    let while_the_command_waits = timeout(Duration::from_secs(600), &mut stop).await;
    assert!(while_the_command_waits.is_err());

    flush.abort();
    let after_that = timeout(2 * INTERRUPTION_LIMIT, stop).await;
    after_that.expect("the flush gave way").unwrap();
}

/// Two branches can have different patterns.
#[tokio::test]
async fn files_that_a_pattern_left_out_for_a_while_get_their_new_content() {
    let (network, syncs) = with_sync(&["devbox"]).await;

    // The sizes are on both sides of the limits above which Yonder sends a file in another way.
    let files = [("small", 10), ("large", 90_000), ("blocks", 200_000)];
    let write = |seed| {
        for (file, size) in files {
            let content = crate::sync::blocks::tests::noise(seed, size + seed as usize);
            fs::write(network.path("my-project").join(file), content).unwrap();
        }
    };

    let ignore_file = network.path("my-project/.yonderignore");
    write(1);
    fs::write(&ignore_file, "# none\n").unwrap();
    expect_success(&flush(&syncs).await);

    fs::write(&ignore_file, "small\nlarge\nblocks\n").unwrap();
    let copy = flush(&syncs).await;
    assert_eq!(expect_success(&copy).kept.count, 3);

    write(2);
    fs::write(&ignore_file, "# none\n").unwrap();
    expect_success(&flush(&syncs).await);

    for (file, _) in files {
        let [ours, theirs] = ["my-project", "devbox/my-project"]
            .map(|root| fs::read(network.path(root).join(file)).unwrap());
        assert!(ours == theirs, "{file}");
    }
}

/// Unpacking an archive or running a build can replace a file with the same size and modification time,
/// causing a scan to mistake it for the old version.
#[tokio::test]
async fn files_that_another_one_with_the_same_size_and_time_replaced_arrive_once() {
    use std::time::SystemTime;

    // Only changed blocks of the last one are sent when the server has an older version.
    for (size, is_known) in [
        (100, false),
        (100, true),
        (90_000, false),
        (200_000, false),
        (200_000, true),
    ] {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let path = network.path("my-project/file");
        let write = |seed| {
            fs::write(&path, crate::sync::blocks::tests::noise(seed, size)).unwrap();
            let file = fs::File::options().write(true).open(&path).unwrap();
            file.set_modified(SystemTime::UNIX_EPOCH).unwrap();
        };

        if is_known {
            fs::write(&path, crate::sync::blocks::tests::noise(1, size)).unwrap();
            expect_success(&flush(&syncs).await);
        }

        write(2);
        syncs.status(name("my-project")).await.unwrap();
        write(3);

        expect_success(&flush(&syncs).await);
        let theirs = fs::read(network.path("devbox/my-project/file")).unwrap();
        assert!(theirs == fs::read(&path).unwrap(), "{size}");

        let sent_before = network.change_count("devbox");
        let again = flush(&syncs).await;
        assert_eq!(expect_success(&again), &CopyChanges::default());
        assert_eq!(
            network.change_count("devbox"),
            sent_before,
            "{size} was sent again"
        );
    }
}

/// For example, all files from an archive can have the same time.
#[tokio::test]
async fn a_copied_file_arrives_that_has_the_size_and_time_of_an_earlier_version() {
    let (network, syncs) = with_sync(&["devbox"]).await;
    let directory = network.path("my-project");
    let copy_with_time = |name: &str, content: &str| {
        fs::write(directory.join(name), content).unwrap();
        let file = fs::File::options().write(true).open(directory.join(name));
        let time = std::time::SystemTime::UNIX_EPOCH;
        file.unwrap().set_modified(time).unwrap();
    };
    let arrived = || fs::read_to_string(network.path("devbox/my-project/config.json")).unwrap();

    copy_with_time("config.json", "prod");
    expect_success(&flush(&syncs).await);
    fs::write(directory.join("config.json"), "edited").unwrap();
    expect_success(&flush(&syncs).await);
    assert_eq!(arrived(), "edited");

    copy_with_time("config.json", "test");
    expect_success(&flush(&syncs).await);
    assert_eq!(arrived(), "test");
}

mod selection {
    use super::*;

    async fn flushed_names(syncs: &Arc<Syncs>, selected: FlushedSyncs) -> Vec<String> {
        let report = syncs.flush(selected, BTreeSet::new(), None).await.unwrap();
        report
            .syncs
            .iter()
            .map(|sync| sync.name.to_string())
            .collect()
    }

    #[tokio::test]
    async fn finds_the_sync_around_a_directory() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        fs::create_dir_all(network.path("my-project/a/b")).unwrap();
        for directory in ["my-project", "my-project/a/b"] {
            let around = FlushedSyncs::Around(network.path(directory));
            assert_eq!(flushed_names(&syncs, around).await, ["my-project"]);
        }

        let around = FlushedSyncs::Around(network.path("devbox"));
        let result = syncs.flush(around, BTreeSet::new(), None).await;
        assert_eq!(expect_error(result, "sync-not-found").exit_code, 3);
    }

    #[tokio::test]
    async fn of_all_leaves_out_what_is_stopped() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        fs::create_dir(network.path("other")).unwrap();
        create(&network, &syncs, "other", &["devbox"])
            .await
            .unwrap();
        syncs.stop(&name("my-project")).await.unwrap();

        let report = syncs
            .flush(FlushedSyncs::All, BTreeSet::new(), None)
            .await
            .unwrap();
        assert_eq!(report.syncs.len(), 1);
        assert_eq!(report.syncs[0].name, name("other"));
        assert_eq!(report.skipped, [name("my-project")]);
    }

    #[tokio::test]
    async fn can_be_one_server() {
        let (network, syncs) = with_sync(&["buildbox", "devbox"]).await;

        let servers = BTreeSet::from([server("devbox")]);
        let report = syncs
            .flush(named(&["my-project"]), servers, None)
            .await
            .unwrap();
        assert_eq!(report.syncs[0].servers.len(), 1);
        assert!(network.path("devbox/my-project/file").exists());
        assert!(!network.path("buildbox/my-project/file").exists());
    }

    #[tokio::test]
    async fn refuses_an_unknown_name() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        network.configure(&["buildbox", "devbox"]);

        let flush = async |syncs: &Arc<Syncs>, sync: &str, on: &str| {
            let servers = BTreeSet::from([server(on)]);
            syncs.flush(named(&[sync]), servers, None).await
        };

        for (sync, on, code) in [
            ("other", "devbox", "sync-not-found"),
            ("my-project", "gone", "server-not-found"),
            ("my-project", "buildbox", "usage"),
        ] {
            expect_error(flush(&syncs, sync, on).await, code);
        }
    }
}

mod failure {
    use super::*;

    #[tokio::test]
    async fn counts_all_paths_and_names_some() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        network.set_room("devbox", Some(100));
        for number in 0..1200 {
            let file = network.path("my-project").join(number.to_string());
            fs::write(file, [0; 200]).unwrap();
        }

        let copy = flush(&syncs).await;
        expect_failure(&copy, "server-disk-full", 6, "Free some space");
        assert_eq!(copy.failed.len(), 1000);
        let message = copy.error.unwrap().message;
        assert!(message.ends_with("and 1199 more paths failed"), "{message}");
    }

    /// Each failure description takes more memory than its path alone, and only the first `MAX_FAILED`
    /// failures are shown.
    #[tokio::test]
    async fn describes_only_the_paths_that_it_names() {
        // Creating many files can take longer than the silence limit, so do it before there is a connection.
        let network = network(&["devbox"]);
        for number in 0..1200 {
            let file = network.path("my-project").join(number.to_string());
            fs::write(file, [0; 200]).unwrap();
        }

        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        network.set_room("devbox", Some(100));

        let key = key(&syncs, "my-project").await.unwrap();
        let sync = syncs.sync(&key).await.unwrap();
        let turns = syncs.turns.of(&key.id);
        let source = rounds::Source {
            syncs: &syncs,
            name: &key.name,
            server: &server("devbox"),
            sync: &sync,
            root: &Arc::new(sync.directory.open().unwrap().unwrap()),
            caller: Caller::Command,
            copy: &turns.copy(&server("devbox")),
            lone_commands: &turns.lone_commands,
            abandoned: &CancellationToken::new(),
        };

        let primary = command_connection(&syncs).await;
        let mut progress = rounds::Progress::default();
        rounds::run(&source, &primary, None, &mut progress)
            .await
            .unwrap();
        assert_eq!(progress.failed.len(), MAX_FAILED);
    }

    #[tokio::test]
    async fn names_a_path_that_is_blocked() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        fs::write(network.path("my-project/other"), "content").unwrap();
        let someones = network.path("devbox/my-project/file");
        fs::write(&someones, "someone's").unwrap();

        let copy = flush(&syncs).await;
        expect_failure(
            &copy,
            "path-blocked",
            6,
            "`yonder path my-project --server devbox`",
        );
        assert_eq!(copy.failed.len(), 1);
        assert_eq!(copy.failed[0].path, "file");
        assert_eq!(copy.changes.unwrap().copied.paths, ["other"]);
        assert_eq!(fs::read_to_string(&someones).unwrap(), "someone's");

        fs::remove_file(&someones).unwrap();
        expect_success(&flush(&syncs).await);
    }

    #[cfg(windows)]
    #[tokio::test(start_paused = true)]
    async fn names_a_file_that_a_program_locks() {
        use std::os::windows::fs::OpenOptionsExt;

        let (network, syncs) = with_sync(&["devbox"]).await;
        fs::write(network.path("my-project/other"), "content").unwrap();

        let locked = fs::File::options()
            .read(true)
            .share_mode(0)
            .open(network.path("my-project/file"))
            .unwrap();

        let copy = flush(&syncs).await;
        expect_failure(&copy, "file-unreadable", 6, "Close the program");
        assert_eq!(copy.failed[0].path, "file");
        // The unlocked file is still copied to the server.
        assert!(network.path("devbox/my-project/other").exists());

        drop(locked);
        expect_success(&flush(&syncs).await);
    }

    /// A scan after that would trust a cache that does not have the changes from this one.
    #[tokio::test(start_paused = true)]
    async fn names_a_scan_cache_that_can_be_neither_used_nor_deleted() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        expect_success(&flush(&syncs).await);
        let sync = syncs.registry.lock().await.syncs()[&name("my-project")].clone();
        let cache = syncs.cache(&sync);
        fs::remove_file(&cache).unwrap();
        // This fails like a file that a program on Windows does not share.
        fs::create_dir(&cache).unwrap();

        for caller in CALLERS {
            fs::write(network.path("my-project/file"), "edited").unwrap();
            let copy = flush_as(&syncs, caller).await;
            let error = expect_failure(&copy, "state-unavailable", 1, "Close the program");
            assert!(error.message.contains(&*cache.to_string_lossy()));
        }

        fs::remove_dir(&cache).unwrap();
        expect_success(&flush(&syncs).await);
    }

    /// An earlier scan already cached the file, so this scan reuses that entry.
    #[tokio::test(start_paused = true)]
    async fn names_a_file_in_the_place_of_a_directory_that_a_program_locks() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let place = network.path("my-project/a");
        fs::create_dir(&place).unwrap();
        fs::write(place.join("x"), "x").unwrap();
        expect_success(&flush(&syncs).await);

        fs::remove_dir_all(&place).unwrap();
        fs::write(&place, "a file").unwrap();
        let file = fs::File::options().write(true).open(&place).unwrap();
        file.set_modified(std::time::UNIX_EPOCH).unwrap();
        drop(file);
        syncs.status(name("my-project")).await.unwrap();

        let Some(locked) = Locked::new(&network.path("my-project"), "a".as_ref()) else {
            // `root` can read everything.
            return;
        };

        let copy = flush(&syncs).await;
        expect_failure(&copy, "file-unreadable", 6, "Close the program");
        assert_eq!(copy.failed.len(), 1);
        assert_eq!(copy.failed[0].path, "a");
        assert!(!network.path("devbox/my-project/a/x").exists());

        drop(locked);
        expect_success(&flush(&syncs).await);
        assert!(network.path("devbox/my-project/a").is_file());
    }

    #[tokio::test(start_paused = true)]
    async fn names_a_file_that_changes_all_the_time() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let path = network.path("my-project/database");
        fs::write(&path, "0").unwrap();

        let directory = LocalDirectory::find(&network.path("my-project")).unwrap();
        let count = AtomicU64::new(1);
        let rewrite = move |moment| {
            if moment == Moment::FileRead {
                let number = count.fetch_add(1, Ordering::Relaxed);
                fs::write(&path, format!("{number} and more")).unwrap();

                // Two writes can otherwise get the same modification time, because the system's clock for files
                // advances in steps of several milliseconds.
                let file = fs::File::options().write(true).open(&path).unwrap();
                let modified = std::time::UNIX_EPOCH + Duration::from_secs(number);
                file.set_modified(modified).unwrap();
            }
        };
        test_moments::set(directory.path(), Some(Arc::new(rewrite)));

        let copy = flush(&syncs).await;
        test_moments::set(directory.path(), None);
        expect_failure(&copy, "file-changing", 6, "`.yonderignore`");
        assert_eq!(copy.failed[0].path, "database");
        expect_success(&flush(&syncs).await);
    }

    #[tokio::test]
    async fn says_how_to_start_a_stopped_sync() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        syncs.stop(&name("my-project")).await.unwrap();

        let copy = flush(&syncs).await;
        expect_failure(&copy, "sync-stopped", 6, "`yonder sync start my-project`");
        expect_failure(&copy, "sync-stopped", 6, "add `--no-watch`");
        assert!(!network.path("devbox/my-project/file").exists());
    }

    /// Every file would otherwise look deleted.
    #[tokio::test]
    async fn deletes_nothing_when_the_local_directory_is_gone() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        expect_success(&flush(&syncs).await);

        replace_directory(&network);
        let copy = flush(&syncs).await;
        expect_failure(&copy, "local-root-missing", 6, "If you renamed it");
        assert!(network.path("devbox/my-project/file").exists());
    }

    /// Yonder's own directory holds the secret that commands use to authenticate with the daemon.
    #[tokio::test]
    async fn never_copies_the_files_of_yonder() {
        let (network, syncs) = with_sync(&["devbox"]).await;

        // Simulates moving Yonder's client directory into the synced directory with a symlink back.
        let moved = network.path("my-project/client");
        fs::rename(network.path("client"), &moved).unwrap();
        link_directory(&moved, &network.path("client"));

        let copy = flush(&syncs).await;
        expect_failure(
            &copy,
            "directory-reserved",
            2,
            "Choose a separate directory",
        );
        assert!(!network.path("devbox/my-project/client").exists());

        let result = create(&network, &syncs, "my-project", &["devbox"]).await;
        expect_error(result, "directory-reserved");
    }

    #[tokio::test]
    async fn copies_nothing_when_the_ignore_file_has_a_mistake() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        fs::write(network.path("my-project/.yonderignore"), "[b-a]\n").unwrap();
        let copy = flush(&syncs).await;
        expect_failure(&copy, "ignore-file-unusable", 6, "");
        assert!(!network.path("devbox/my-project/file").exists());
    }

    #[tokio::test]
    async fn says_what_to_do_about_a_lost_index() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        fs::remove_dir_all(network.path("devbox/.yonder/indexes")).unwrap();
        let copy = flush(&syncs).await;
        expect_failure(&copy, "index-lost", 6, "Save any files you need");
    }

    #[tokio::test]
    async fn says_how_to_create_the_directory_on_the_server_again() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let mut noise = vec![0; 300_000];
        getrandom::fill(&mut noise).unwrap();
        fs::create_dir_all(network.path("my-project/a/b")).unwrap();
        fs::write(network.path("my-project/a/b/large"), &noise).unwrap();
        expect_success(&flush(&syncs).await);

        fs::remove_dir_all(network.path("devbox/my-project")).unwrap();
        let copy = flush(&syncs).await;
        expect_failure(&copy, "sync-not-created", 6, "`yonder sync create \"");

        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        let copy = flush(&syncs).await;
        let copied = ["a/", "a/b/", "a/b/large", "file"];
        assert_eq!(expect_success(&copy).copied.paths, copied);
        let large = fs::read(network.path("devbox/my-project/a/b/large")).unwrap();
        assert!(large == noise);
    }

    /// Windows does not allow moving an open data root, and the server does not run on Windows anyway.
    #[cfg(unix)]
    #[tokio::test]
    async fn says_how_to_create_the_sync_in_a_new_data_root() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        expect_success(&flush(&syncs).await);

        fs::rename(network.path("devbox"), network.path("moved")).unwrap();
        fs::create_dir(network.path("devbox")).unwrap();
        let copy = flush(&syncs).await;
        expect_failure(&copy, "sync-not-created", 6, "`yonder sync create \"");
    }

    #[tokio::test]
    async fn on_one_server_does_not_stop_another() {
        let (network, syncs) = with_sync(&["buildbox", "devbox"]).await;
        drop(syncs);
        network.set("buildbox", Condition::Down);

        let copies = flush_all(&network.syncs()).await;
        expect_failure(&copies[0], "server-unreachable", 4, "server check buildbox");
        expect_success(&copies[1]);
    }
}

mod lost_connection {
    use super::*;

    /// Replaces `file` with 60,000 random bytes and cuts the next `count` connections after 2000 bytes each.
    async fn cut_connections(network: &Network, count: usize) {
        let mut noise = vec![0; 60_000];
        getrandom::fill(&mut noise).unwrap();
        fs::write(network.path("my-project/file"), noise).unwrap();

        network.cut("devbox").await;
        network.cut_after("devbox", &vec![2000; count]);
    }

    #[tokio::test]
    async fn does_not_end_the_flush() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        cut_connections(&network, 1).await;
        expect_success(&flush(&syncs).await);
        assert_eq!(network.login_count("devbox"), 3);
    }

    /// The files of a group get into their places together, so none of them would ever arrive in a group.
    #[tokio::test]
    async fn makes_large_files_get_into_place_one_by_one() {
        thread_local! {
            /// What the client sends in each round.
            static ROUNDS: RefCell<Vec<Vec<&'static str>>> = const { RefCell::new(Vec::new()) };
        }

        let (network, syncs) = with_sync(&["devbox"]).await;
        drop(syncs);
        for file in ["a", "b"] {
            fs::write(network.path("my-project").join(file), vec![7; 70_000]).unwrap();
        }

        let answer = |request: &Request| {
            let step = match request {
                Request::CompareIndex { .. } => {
                    let round_count = ROUNDS.with_borrow_mut(|rounds| {
                        rounds.push(Vec::new());
                        rounds.len()
                    });
                    return match round_count {
                        // Force a reconnect after the first round by reporting the root replaced.
                        2 => vec![Reply::RootReplaced],
                        4 => vec![Reply::Failed(Failure("enough".to_owned()))],
                        _ => vec![Reply::IndexEnd],
                    };
                }
                Request::StartFile { .. } => Some("start"),
                Request::PlaceFiles { .. } => Some("place"),
                _ => None,
            };
            ROUNDS.with_borrow_mut(|rounds| rounds.last_mut().unwrap().extend(step));
            vec![Reply::Changed {
                failed: Vec::new(),
                overwritten: Vec::new(),
            }]
        };

        network.set("devbox", Condition::Answers(answer));
        flush(&network.syncs()).await;
        let rounds = ROUNDS.take();
        assert_eq!(rounds[0], ["start", "start", "place"]);
        assert_eq!(rounds[2], ["start", "place", "start", "place"]);
    }

    /// An SSH server can block an address that makes many connections.
    #[tokio::test]
    async fn ends_the_flush_when_it_happens_again_and_again() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        cut_connections(&network, 10).await;
        let copy = flush(&syncs).await;
        expect_failure(&copy, "server-connection-lost", 4, "Run the command again");
        assert_eq!(network.login_count("devbox"), 2 + MAX_RECONNECTIONS);
    }

    #[tokio::test(start_paused = true)]
    async fn of_a_silent_server_ends_in_time() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        network.freeze("devbox");
        network.set("devbox", Condition::Down);

        let copy = timeout(Duration::from_secs(20), flush(&syncs))
            .await
            .unwrap();
        expect_failure(&copy, "server-unreachable", 4, "server check devbox");
    }

    #[tokio::test]
    async fn never_repeats_a_refused_login() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        network.cut("devbox").await;
        network.set("devbox", Condition::RefusesLogins);

        for _ in 0..3 {
            expect_failure(&flush(&syncs).await, "server-auth-failed", 4, "ssh devbox");
        }
        assert_eq!(network.login_count("devbox"), 2);
    }
}

/// The next request can take minutes because the sender thread may read a whole file first.
mod wait_for_the_next_request {
    use super::*;

    #[tokio::test]
    async fn ends_when_the_connection_is_lost() {
        let (network, primary) = connect().await;
        let (_queue, mut outgoing) = tokio::sync::mpsc::channel(1);
        network.cut("devbox").await;

        let mut answers = Answers::new();
        let waiting = next(&mut outgoing, &mut answers, &primary);
        let result = timeout(Duration::from_secs(5), waiting)
            .await
            .expect("the wait goes on");
        let error = expect_error(result, CONNECTION_LOST);
        assert_eq!(error.exit_code, 4);
    }

    /// A reply can report that the disk is full, so the client does not need to send the rest of the file.
    #[tokio::test]
    async fn ends_with_an_answer() {
        let (_network, primary) = connect().await;
        let (_queue, mut outgoing) = tokio::sync::mpsc::channel(1);
        let pending = primary.send(Request::ListSyncs).await.unwrap();
        let mut answers = Answers::from([(Step::FilePart, pending)]);

        let waiting = next(&mut outgoing, &mut answers, &primary);
        let result = timeout(Duration::from_secs(5), waiting)
            .await
            .expect("the wait goes on");
        let Next::Answer(step, reply, _) = result.unwrap() else {
            panic!("there is no request");
        };

        assert_eq!(step, Step::FilePart);
        assert!(matches!(reply, Reply::Syncs(_)));
        assert!(answers.is_empty());
    }
}

/// The flushes holding the available places can be in the middle of a long scan.
#[tokio::test]
async fn a_lost_connection_ends_the_wait_for_a_place() {
    let (network, primary) = connect().await;
    let mut places = Vec::new();
    for _ in 0..MAX_OPEN_SYNCS {
        places.push(primary.place_for_flush(false).await.unwrap());
    }

    network.cut("devbox").await;
    let place = timeout(Duration::from_secs(5), primary.place_for_flush(false)).await;
    expect_error(place.expect("the wait goes on"), CONNECTION_LOST);
}

/// Finishing a file that the server refused counts as no progress, so the flush stops reconnecting.
#[tokio::test]
async fn a_refused_file_does_not_count_as_a_change() {
    thread_local!(static HAS_STARTED: RefCell<bool> = const { RefCell::new(false) });

    let (network, syncs) = with_sync(&["devbox"]).await;
    drop(syncs);
    fs::write(network.path("my-project/file"), vec![7; 70_000]).unwrap();

    let answer = |request: &Request| {
        let mut failed = Vec::new();
        match request {
            // Force a reconnect after the refused file by reporting the root replaced.
            Request::CompareIndex { .. } if HAS_STARTED.take() => return vec![Reply::RootReplaced],
            Request::CompareIndex { .. } => return vec![Reply::IndexEnd],
            Request::StartFile { path, .. } => {
                HAS_STARTED.set(true);
                failed.push(change::FailedPath {
                    path: path.clone(),
                    reason: FailureReason::Blocked(Failure(String::new())),
                });
            }
            _ => {}
        }

        vec![Reply::Changed {
            failed,
            overwritten: Vec::new(),
        }]
    };

    network.set("devbox", Condition::Answers(answer));
    let syncs = network.syncs();
    let copy = timeout(TIME_LIMIT, flush(&syncs))
        .await
        .expect("the flush connects again for ever");
    assert_eq!(copy.error.unwrap().code, ROOT_REPLACED);
    assert_eq!(network.login_count("devbox"), 2 + MAX_RECONNECTIONS);
}

/// The server needs space for all files of a group at once, and a full disk can have enough for only one.
mod a_group_of_large_files_that_does_not_fit {
    use super::*;

    #[derive(Default)]
    struct Server {
        /// Whether the disk shows that it is full only when the server puts the files into place.
        is_full_late: bool,
        receiving: Option<WirePath>,
        finished: Vec<(WirePath, Entry)>,
        placed: Vec<(WirePath, Entry)>,
    }
    thread_local!(static SERVER: RefCell<Server> = RefCell::default());

    fn answer(server: &mut Server, request: &Request) -> Vec<Reply> {
        let mut failed = Vec::new();
        match request {
            Request::CompareIndex { .. } => {
                let index = Reply::IndexPart(server.placed.clone());
                let has_files = !server.placed.is_empty();
                let parts = has_files.then_some(index).into_iter();
                return parts.chain([Reply::IndexEnd]).collect();
            }
            Request::StartFile { path, .. }
                if server.finished.is_empty() || server.is_full_late =>
            {
                server.receiving = Some(path.clone());
            }
            Request::StartFile { path, .. } => failed.push(disk_full(path)),
            // The client can send the end of a refused file before it learns of the refusal.
            Request::EndFile { entry, .. } => {
                let path = server.receiving.take();
                server.finished.extend(path.map(|path| (path, *entry)));
            }
            Request::PlaceFiles { .. } => {
                let others = server.finished.split_off(1);
                failed.extend(others.iter().map(|(path, _)| disk_full(path)));
                server.placed.append(&mut server.finished);
            }
            _ => {}
        }
        vec![Reply::Changed {
            failed,
            overwritten: Vec::new(),
        }]
    }

    fn disk_full(path: &WirePath) -> change::FailedPath {
        change::FailedPath {
            path: path.clone(),
            reason: FailureReason::DiskFull(Failure(String::new())),
        }
    }

    /// Flushes five large files, and expects that all of them arrive.
    async fn expect_all() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        drop(syncs);
        fs::remove_file(network.path("my-project/file")).unwrap();
        for name in ["a", "b", "c", "d", "e"] {
            fs::write(network.path("my-project").join(name), vec![7; 70_000]).unwrap();
        }

        network.set(
            "devbox",
            Condition::Answers(|request| SERVER.with_borrow_mut(|server| answer(server, request))),
        );
        let syncs = network.syncs();
        expect_success(&flush(&syncs).await);
        assert_eq!(SERVER.with_borrow(|server| server.placed.len()), 5);
    }

    #[tokio::test]
    async fn arrives_one_by_one() {
        expect_all().await;
    }

    /// Some file systems look for space only when the server flushes the files.
    #[tokio::test]
    async fn arrives_one_by_one_when_the_server_notices_it_late() {
        SERVER.with_borrow_mut(|server| server.is_full_late = true);
        expect_all().await;
    }
}

/// Another round would only fill the connection, because no other file is about to free space.
#[tokio::test]
async fn a_large_file_without_room_is_sent_once_after_a_group_that_arrived() {
    thread_local!(static START_COUNT: Cell<usize> = const { Cell::new(0) });

    let (network, syncs) = with_sync(&["devbox"]).await;
    drop(syncs);
    // The first file fills a group.
    for (file, size) in [("a", 1_100_000), ("b", 70_000)] {
        fs::write(network.path("my-project").join(file), vec![7; size]).unwrap();
    }

    let answer = |request: &Request| {
        let mut failed = Vec::new();
        match request {
            Request::CompareIndex { .. } => return vec![Reply::IndexEnd],
            Request::StartFile { path, .. } if path.as_str() == "b" => {
                START_COUNT.set(START_COUNT.get() + 1);
                failed.push(change::FailedPath {
                    path: path.clone(),
                    reason: FailureReason::DiskFull(Failure(String::new())),
                });
            }
            _ => {}
        }
        vec![Reply::Changed {
            failed,
            overwritten: Vec::new(),
        }]
    };
    network.set("devbox", Condition::Answers(answer));
    flush(&network.syncs()).await;
    assert_eq!(START_COUNT.get(), 1);
}

/// A server can leave out a file without a failure, for example if it does not have the content to copy.
#[tokio::test]
async fn a_flush_ends_when_lost_connections_bring_nothing_to_the_server() {
    thread_local!(static IS_LOST: Cell<bool> = const { Cell::new(false) });

    let (network, syncs) = with_sync(&["devbox"]).await;
    drop(syncs);

    let answer = |request: &Request| match request {
        // Force a reconnect after each message by reporting the root replaced.
        Request::CompareIndex { .. } if IS_LOST.take() => vec![Reply::RootReplaced],
        Request::CompareIndex { .. } => vec![Reply::IndexEnd],
        _ => {
            IS_LOST.set(true);
            vec![Reply::Changed {
                failed: Vec::new(),
                overwritten: Vec::new(),
            }]
        }
    };

    network.set("devbox", Condition::Answers(answer));
    let syncs = network.syncs();
    let copy = timeout(TIME_LIMIT, flush(&syncs))
        .await
        .expect("the flush connects again for ever");
    assert_eq!(copy.error.unwrap().code, ROOT_REPLACED);
    assert_eq!(network.login_count("devbox"), 2 + MAX_RECONNECTIONS);
}

/// A flush reconnects as long as it makes progress.
#[tokio::test]
async fn a_large_file_in_its_place_counts_as_a_change() {
    const LOST_COUNT: usize = 2 * MAX_RECONNECTIONS;
    thread_local! {
        static PLACED_COUNT: Cell<usize> = const { Cell::new(0) };
        static IS_LOST: Cell<bool> = const { Cell::new(false) };
    }

    let (network, syncs) = with_sync(&["devbox"]).await;
    drop(syncs);
    fs::write(network.path("my-project/file"), vec![7; 70_000]).unwrap();

    let answer = |request: &Request| match request {
        Request::CompareIndex { .. } if PLACED_COUNT.get() > LOST_COUNT => {
            vec![Reply::Failed(Failure("enough".to_owned()))]
        }
        // Force a reconnect after each file by reporting the root replaced.
        Request::CompareIndex { .. } if IS_LOST.take() => vec![Reply::RootReplaced],
        // The client sends the file again each time, because the server lists only another one.
        Request::CompareIndex { .. } => {
            let placed = PLACED_COUNT.get().to_string().try_into().unwrap();
            let index = Reply::IndexPart(vec![(placed, Entry::file(ContentId::of(b"")))]);
            vec![index, Reply::IndexEnd]
        }
        request => {
            if let Request::PlaceFiles { .. } = request {
                PLACED_COUNT.set(PLACED_COUNT.get() + 1);
                IS_LOST.set(true);
            }
            vec![Reply::Changed {
                failed: Vec::new(),
                overwritten: Vec::new(),
            }]
        }
    };

    network.set("devbox", Condition::Answers(answer));
    let syncs = network.syncs();
    let copy = flush(&syncs).await;
    assert_ne!(copy.error.unwrap().code, ROOT_REPLACED);
    assert_eq!(PLACED_COUNT.get(), LOST_COUNT + 1);
}

/// The server's index stays the same when a flush undoes an edit there.
#[tokio::test]
async fn an_undone_edit_counts_as_a_change() {
    const LOST_COUNT: usize = 2 * MAX_RECONNECTIONS;
    thread_local! {
        static UNDONE_COUNT: Cell<usize> = const { Cell::new(0) };
        static IS_LOST: Cell<bool> = const { Cell::new(false) };
    }

    let (network, syncs) = with_sync(&["devbox"]).await;
    drop(syncs);
    for number in 0..LOST_COUNT {
        fs::write(network.path("my-project").join(number.to_string()), "").unwrap();
    }

    let answer = |request: &Request| match request {
        // Force a reconnect after each edit by reporting the root replaced.
        Request::CompareIndex { .. } if IS_LOST.take() => vec![Reply::RootReplaced],
        Request::CompareIndex { .. } => vec![Reply::IndexEnd],
        _ => {
            IS_LOST.set(true);
            let number = UNDONE_COUNT.replace(UNDONE_COUNT.get() + 1);
            vec![Reply::Changed {
                failed: Vec::new(),
                overwritten: vec![number.to_string().try_into().unwrap()],
            }]
        }
    };

    network.set("devbox", Condition::Answers(answer));
    let syncs = network.syncs();
    let copy = flush(&syncs).await;
    assert_eq!(copy.error.unwrap().code, ROOT_REPLACED);
    assert_eq!(UNDONE_COUNT.get(), LOST_COUNT + MAX_RECONNECTIONS);
}

mod places {
    use super::*;
    use crate::daemon::primary::MAX_AUTOMATIC_FLUSHES;

    thread_local! {
        /// The syncs that have started to send a large file.
        static STARTED: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    }

    async fn wait_for(count: usize) {
        let started = std::time::Instant::now();
        while STARTED.with_borrow(Vec::len) < count {
            assert!(started.elapsed() < Duration::from_secs(30));
            tokio::task::yield_now().await;
        }
    }

    /// Checks that at most `count` flushes hold a place at once.
    async fn expect_only(count: usize) {
        wait_for(count).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(STARTED.with_borrow(Vec::len), count);
    }

    /// Creates `count` syncs, each with a large file, against a server that never replies to `StartFile`.
    async fn with_stuck_server(count: usize) -> (Network, Arc<Syncs>, Vec<String>) {
        STARTED.take();
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        let names: Vec<_> = (0..count).map(|number| format!("sync-{number}")).collect();
        for name in &names {
            fs::create_dir(network.path(name)).unwrap();
            fs::write(network.path(name).join("file"), vec![7; 70_000]).unwrap();
            create(&network, &syncs, name, &["devbox"]).await.unwrap();
        }

        drop(syncs);
        network.set(
            "devbox",
            Condition::Answers(|request| {
                match request {
                    Request::CompareIndex { .. } => return vec![Reply::IndexEnd],
                    Request::StartFile { key, .. } => {
                        STARTED.with_borrow_mut(|started| started.push(key.name.to_string()));
                    }
                    _ => {}
                }

                Vec::new()
            }),
        );

        let syncs = network.syncs();
        // An automatic flush connects only after a command.
        command_connection(&syncs).await;

        (network, syncs, names)
    }

    fn start(
        syncs: &Arc<Syncs>,
        names: &[String],
        caller: Caller,
    ) -> BTreeMap<String, tokio::task::JoinHandle<FlushedCopy>> {
        let flushes = names.iter().map(|one| {
            let syncs = Arc::clone(syncs);
            let name = one.clone();
            let flush = async move {
                let sync = key(&syncs, &name).await.unwrap();
                syncs
                    .flush_copy(&sync, &server("devbox"), caller, &CancellationToken::new())
                    .await
                    .0
            };
            (one.clone(), tokio::spawn(flush))
        });

        flushes.collect()
    }

    /// The server reserves one place per sync with a large file in flight. Starting more flushes would only
    /// fill the limit for unanswered requests.
    #[tokio::test]
    async fn are_as_many_as_the_server_has() {
        let (network, syncs, names) = with_stuck_server(MAX_OPEN_SYNCS + 3).await;
        let mut flushes = start(&syncs, &names, Caller::Command);
        expect_only(MAX_OPEN_SYNCS).await;

        // Ending one flush frees a place for another, and closing the connection wakes the remaining waiters.
        let first = STARTED.with_borrow(|started| started[0].clone());
        flushes.remove(&first).unwrap().abort();
        wait_for(MAX_OPEN_SYNCS + 1).await;

        network.set("devbox", Condition::Down);
        network.cut("devbox").await;
        for flush in flushes.into_values() {
            let copy = timeout(Duration::from_secs(20), flush)
                .await
                .unwrap()
                .unwrap();
            assert!(copy.error.is_some());
        }
    }

    /// The first automatic flushes of many syncs can take hours.
    #[tokio::test]
    async fn are_there_for_a_command_while_40_watched_syncs_are_flushed() {
        let (_network, syncs, names) = with_stuck_server(40).await;
        let mut automatic = start(&syncs, &names, Caller::Watcher);
        expect_only(MAX_AUTOMATIC_FLUSHES).await;

        // The automatic flush of the same sync still waits for its place.
        let is_waiting = |name: &&String| STARTED.with_borrow(|started| !started.contains(*name));
        let waiting = names.iter().find(is_waiting).unwrap();
        let _command = start(&syncs, std::slice::from_ref(waiting), Caller::Command);
        wait_for(MAX_AUTOMATIC_FLUSHES + 1).await;
        let last_started = STARTED.with_borrow(|started| started.last().cloned());
        assert_eq!(last_started.as_ref(), Some(waiting));

        let copy = automatic.remove(waiting).unwrap().await.unwrap();
        assert_eq!(copy.error.unwrap().code, INTERRUPTED);
    }
}

mod time_limit {
    use super::*;

    /// The flush continues in the background after the command times out, and the next command waits for it.
    #[tokio::test]
    async fn ends_only_the_wait() {
        let (_network, syncs) = with_sync(&["devbox"]).await;

        // Hold the scan lock so the flush cannot finish before the time limit expires.
        let key = key(&syncs, "my-project").await.unwrap();
        let scan_lock = Arc::clone(&syncs.turns.of(&key.id).scan);
        let held_scan = scan_lock.lock_owned().await;

        let limit = Some(Duration::ZERO);
        let report = syncs
            .flush(named(&["my-project"]), BTreeSet::new(), limit)
            .await
            .unwrap();
        expect_failure(
            &report.syncs[0].servers[0],
            "flush-timed-out",
            5,
            "Run the command again to keep waiting",
        );

        let list = syncs.list().await.unwrap();
        assert_eq!(states(&list), [("my-project", "devbox", State::Flushing)]);

        drop(held_scan);
        expect_success(&flush(&syncs).await);
        let list = syncs.list().await.unwrap();
        assert_eq!(states(&list), [("my-project", "devbox", State::Connected)]);
    }
}

/// Otherwise the user would never learn that the server had different content.
#[tokio::test]
async fn what_a_flush_overwrote_is_shown_by_the_next_one_when_nobody_saw_it() {
    let (network, syncs) = with_sync(&["devbox"]).await;
    expect_success(&flush(&syncs).await);

    fs::write(network.path("devbox/my-project/file"), "theirs").unwrap();
    let limit = Some(Duration::ZERO);
    let unseen = syncs
        .flush(named(&["my-project"]), BTreeSet::new(), limit)
        .await
        .unwrap();
    assert!(!unseen.syncs[0].servers[0].up_to_date);

    let copy = flush(&syncs).await;
    assert_eq!(expect_success(&copy).restored.paths, ["file"]);

    let copy = flush(&syncs).await;
    assert_eq!(expect_success(&copy), &CopyChanges::default());
}

/// The scan found only directories below `directory`, so no file open reveals that it became a symlink.
#[tokio::test]
async fn a_directory_that_a_link_replaces_after_the_scan_is_not_copied() {
    let (network, syncs) = with_sync(&["devbox"]).await;
    drop(syncs);

    let directory = network.path("my-project").join("directory");
    let secret = network.path("secret");
    for parent in [&directory, &secret] {
        fs::create_dir_all(parent.join("name")).unwrap();
    }

    let old = network.path("my-project/old");
    let flushing = flush_after(&network, move || {
        fs::rename(&directory, old).unwrap();
        link_directory(&secret, &directory);
        vec![Reply::IndexEnd]
    });
    let copy = flushing.await;

    let copied = &expect_success(&copy).copied.paths;
    assert!(copied.iter().any(|path| path == "old/name/"), "{copied:?}");
    assert!(
        copied.iter().all(|path| path != "directory/name/"),
        "{copied:?}"
    );
}

/// Tests against servers that send unexpected or hostile replies.
mod strange_server {
    use super::*;

    /// Creates `my-project` on a normal server, then replaces the server with one using `answer` and flushes.
    async fn flush_to(answer: fn(&Request) -> Vec<Reply>) -> FlushedCopy {
        let (network, syncs) = with_sync(&["devbox"]).await;
        drop(syncs);
        network.set("devbox", Condition::Answers(answer));
        flush(&network.syncs()).await
    }

    /// Without a timeout, a server that only answers pings would hold the sync forever.
    #[tokio::test(start_paused = true)]
    async fn that_answers_only_pings_is_given_up() {
        let copy = flush_to(|_| Vec::new()).await;
        expect_failure(&copy, "server-not-responding", 4, "disk still responds");
        assert_eq!(copy.changes, None);
    }

    #[tokio::test]
    async fn on_which_a_file_never_stays_restored_ends_the_flush() {
        let copy = flush_to(|request| match request {
            Request::CompareIndex { .. } => {
                let path = "file".to_owned().try_into().unwrap();
                vec![Reply::Drifted(vec![path]), Reply::IndexEqual]
            }
            _ => vec![Reply::Changed {
                failed: Vec::new(),
                overwritten: Vec::new(),
            }],
        })
        .await;

        expect_failure(&copy, "server-file-changing", 6, "Stop the program");
        assert_eq!(copy.changes.unwrap().restored.count, 0);
    }

    #[tokio::test]
    async fn that_never_agrees_ends_the_flush() {
        let copy = flush_to(|request| match request {
            Request::CompareIndex { .. } => vec![Reply::IndexEnd],
            _ => vec![Reply::Changed {
                failed: Vec::new(),
                overwritten: Vec::new(),
            }],
        })
        .await;

        expect_failure(&copy, "server-failed", 1, "");
    }

    /// Returns the postponed refusals kept in memory after a server refuses a large file twice with each
    /// part of it.
    async fn postponed_by_refusals() -> Vec<(change::FailedPath, Entry)> {
        let (network, syncs) = with_sync(&["devbox"]).await;
        drop(syncs);
        fs::write(network.path("my-project/file"), vec![7; 70_000]).unwrap();

        let answer = |request: &Request| match request {
            Request::CompareIndex { .. } => vec![Reply::IndexEnd],
            _ => {
                let failed = change::FailedPath {
                    path: "file".to_owned().try_into().unwrap(),
                    reason: FailureReason::Failed(Failure("the text of the server".to_owned())),
                };
                vec![Reply::Changed {
                    failed: vec![failed; 2],
                    overwritten: Vec::new(),
                }]
            }
        };

        network.set("devbox", Condition::Answers(answer));
        let syncs = network.syncs();
        flush(&syncs).await;

        let key = key(&syncs, "my-project").await.unwrap();
        let copy = syncs.turns.of(&key.id).copy(&server("devbox"));
        copy.postponed.lock().unwrap().files().refused
    }

    /// A large file can have hundreds of thousands of parts.
    #[tokio::test]
    async fn that_names_a_large_file_with_each_part_adds_one_failure() {
        assert_eq!(postponed_by_refusals().await.len(), 1);
    }

    /// Server failure text can be long, and its memory is no longer counted in the budget after the flush.
    #[tokio::test]
    async fn leaves_no_text_behind_with_a_large_file_that_it_refused() {
        let reason = &postponed_by_refusals().await[0].0.reason;
        assert_eq!(*reason, FailureReason::Failed(Failure(String::new())));
    }

    /// The client reads only what its own scan found.
    #[tokio::test]
    async fn cannot_ask_for_files_outside_the_directory() {
        thread_local!(static PUTS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) });

        PUTS.take();
        let copy = flush_to(|request| match request {
            Request::CompareIndex { .. } => {
                let paths: Vec<_> = ["../config.toml", "C:\\file", "missing"]
                    .into_iter()
                    .filter_map(|path| WirePath::try_from(path.to_owned()).ok())
                    .collect();
                let entries = paths
                    .iter()
                    .map(|path| (path.clone(), Entry::Directory))
                    .collect();

                vec![
                    Reply::Drifted(paths),
                    Reply::IndexPart(entries),
                    Reply::IndexEnd,
                ]
            }
            Request::Apply { changes, .. } => {
                // An `Apply` request can contain only removals for paths the server reported.
                let puts = changes.puts.iter().map(|put| put.path.as_str().to_owned());
                PUTS.with_borrow_mut(|all| all.extend(puts));
                vec![Reply::Changed {
                    failed: Vec::new(),
                    overwritten: Vec::new(),
                }]
            }
            request => panic!("{request:?}"),
        })
        .await;

        assert!(!copy.up_to_date);
        let puts = PUTS.take();
        assert!(
            !puts.is_empty() && puts.iter().all(|path| path == "file"),
            "{puts:?}"
        );
    }

    /// Re-reading a very large file takes minutes while other files are still being sent. Even when another
    /// file drifts and triggers a second round, the refused large file is only attempted once.
    /// The client waits for the blocks before it reads the file.
    #[tokio::test]
    async fn cannot_answer_a_question_about_blocks_with_something_else() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        drop(syncs);
        fs::write(network.path("my-project/large"), vec![7; 1_000_000]).unwrap();

        let answer = |request: &Request| match request {
            Request::CompareIndex { .. } => {
                let path = "large".to_owned().try_into().unwrap();
                let old = Entry::file(ContentId::of(b"old"));
                vec![Reply::IndexPart(vec![(path, old)]), Reply::IndexEnd]
            }
            _ => vec![Reply::Changed {
                failed: Vec::new(),
                overwritten: Vec::new(),
            }],
        };
        network.set("devbox", Condition::Answers(answer));
        let syncs = network.syncs();
        let copy = timeout(TIME_LIMIT, flush(&syncs)).await.unwrap();
        expect_failure(&copy, "server-failed", 1, "");
    }

    #[tokio::test]
    async fn without_room_for_a_large_file_gets_it_only_once() {
        thread_local! {
            /// Counts of `StartFile` (`[0]`) and `CompareIndex` (`[1]`) requests.
            static COUNTS: RefCell<[usize; 2]> = RefCell::default();
        }

        COUNTS.take();
        let (network, syncs) = with_sync(&["devbox"]).await;
        drop(syncs);
        fs::write(network.path("my-project/large"), vec![7; 1_000_000]).unwrap();

        let answer = |request: &Request| {
            let path = |path: &str| WirePath::try_from(path.to_owned()).unwrap();

            let failed = match request {
                Request::CompareIndex { .. } => {
                    COUNTS.with_borrow_mut(|counts| counts[1] += 1);

                    let old = Entry::file(ContentId::of(b"old"));
                    let content = plain_file(b"content");
                    let index = vec![(path("file"), content), (path("large"), old)];
                    let mut answer = vec![Reply::IndexPart(index), Reply::IndexEnd];
                    if COUNTS.with_borrow(|counts| counts[1] == 2) {
                        answer.insert(0, Reply::Drifted(vec![path("file")]));
                    }
                    return answer;
                }
                Request::ListBlocks { .. } => return vec![Reply::Blocks(None)],
                Request::StartFile { .. } => {
                    COUNTS.with_borrow_mut(|counts| counts[0] += 1);
                    vec![change::FailedPath {
                        path: path("large"),
                        reason: FailureReason::DiskFull(Failure(String::new())),
                    }]
                }
                _ => Vec::new(),
            };

            vec![Reply::Changed {
                failed,
                overwritten: Vec::new(),
            }]
        };

        network.set("devbox", Condition::Answers(answer));
        let copy = flush(&network.syncs()).await;
        expect_failure(&copy, "server-disk-full", 6, "");
        assert_eq!(copy.failed.len(), 1);
        assert_eq!(COUNTS.take(), [1, 3]);
    }

    /// Returns an index reply containing 1500 server-only paths that the client will try to remove.
    fn many_files() -> Vec<Reply> {
        let files = (0..1500).map(|number| {
            let path = format!("\u{1b}[2J{number}").try_into().unwrap();
            (path, Entry::file(ContentId([0; 32])))
        });
        vec![Reply::IndexPart(files.collect()), Reply::IndexEnd]
    }

    #[tokio::test]
    async fn cannot_fill_the_memory_or_control_the_reader() {
        let copy = flush_to(|request| match request {
            Request::CompareIndex { .. } => many_files(),
            _ => {
                let failed = (0..1500).map(|number| change::FailedPath {
                    path: format!("\u{1b}[2J{number}").try_into().unwrap(),
                    reason: FailureReason::Blocked(Failure("\u{1b}Run \"rm\"".repeat(60))),
                });
                vec![Reply::Changed {
                    failed: failed.collect(),
                    overwritten: Vec::new(),
                }]
            }
        })
        .await;

        let error = expect_failure(&copy, "path-blocked", 6, "yonder path my-project");
        assert!(!error.message.contains('\u{1b}'), "{error:?}");
        assert!(error.message.contains("in the way on the server"));

        // The server's message is quoted so that quotes inside it cannot break out of the quotation.
        let (_, quoted) = error.message.split_once("The server says: \"").unwrap();
        let (_, after) = quoted.split_once('"').unwrap();
        assert!(after.starts_with(", and "), "{error:?}");
        assert!(quoted.len() < 3000);
        assert!(!error.hint.unwrap().contains("rm"));

        assert_eq!(copy.failed.len(), MAX_FAILED);
        assert!(!copy.failed[0].message.contains("rm"));
    }

    /// Otherwise a server could smuggle arbitrary text into output through invented path names.
    #[tokio::test]
    async fn cannot_name_paths_that_neither_side_has() {
        let copy = flush_to(|request| match request {
            Request::CompareIndex { .. } => vec![Reply::IndexEnd],
            _ => {
                let path = |path: &str| WirePath::try_from(path.to_owned()).unwrap();
                vec![Reply::Changed {
                    failed: vec![change::FailedPath {
                        path: path("invented"),
                        reason: FailureReason::Failed(Failure(String::new())),
                    }],
                    overwritten: vec![path("invented")],
                }]
            }
        })
        .await;

        assert_eq!(copy.failed, []);
        assert_eq!(copy.changes, Some(CopyChanges::default()));
        expect_failure(&copy, "server-failed", 1, "");
    }
}

/// The budget in tests is 48 MiB.
mod memory_of_an_index {
    use super::*;

    thread_local!(static IS_STUCK: RefCell<bool> = const { RefCell::new(false) });

    /// Replies with an index taking 12 MiB for `my-project` and 28 MiB for any other sync. The larger index
    /// needs another 14 MiB while the client sorts it.
    fn answer(request: &Request) -> Vec<Reply> {
        match request {
            Request::CompareIndex { key, .. } => {
                let count = match key.name.to_string().as_str() {
                    "my-project" => 80_000,
                    _ => 230_000,
                };
                let entry = ("old".to_owned().try_into().unwrap(), Entry::Directory);
                let index = vec![entry; count];
                index
                    .chunks(100_000)
                    .map(|part| Reply::IndexPart(part.to_vec()))
                    .chain([Reply::IndexEnd])
                    .collect()
            }
            _ if IS_STUCK.with_borrow(|is_stuck| *is_stuck) => Vec::new(),
            _ => vec![Reply::Changed {
                failed: Vec::new(),
                overwritten: Vec::new(),
            }],
        }
    }

    /// Creates `my-project` on a normal server, then replaces the server with one using `answer`.
    async fn with_server(is_stuck: bool) -> (Network, Arc<Syncs>, Arc<Primary>) {
        IS_STUCK.set(is_stuck);
        let (network, syncs) = with_sync(&["devbox"]).await;
        drop(syncs);

        network.set("devbox", Condition::Answers(answer));
        let syncs = network.syncs();
        let primary = command_connection(&syncs).await;
        (network, syncs, primary)
    }

    async fn get_other_index(primary: &Primary) -> Result<(), String> {
        let key = SyncKey {
            name: name("other"),
            id: Id::random(),
        };
        let digest = Digest::of(&Index::new());

        primary
            .compare_index(key, digest, FileCheck::None)
            .await
            .map(drop)
            .map_err(|error| error.code.into_owned())
    }

    #[tokio::test]
    async fn counts_while_a_flush_uses_it() {
        let (network, syncs, primary) = with_server(true).await;

        let sent_before = network.change_count("devbox");
        let flush = tokio::spawn(async move { flush(&syncs).await });
        while network.change_count("devbox") == sent_before {
            tokio::task::yield_now().await;
        }

        let other = get_other_index(&primary).await;
        assert_eq!(other, Err("server-answer-too-large".to_owned()));
        assert!(!flush.is_finished(), "the flush has failed as well");
    }

    #[tokio::test]
    async fn counts_as_long_as_it_is_kept_for_the_next_flush() {
        let (_network, syncs, primary) = with_server(false).await;

        // The server never agrees, so the last index that the client keeps is not its own.
        assert_eq!(flush(&syncs).await.error.unwrap().code, SERVER_FAILED);
        let other = get_other_index(&primary).await;
        assert_eq!(other, Err("server-answer-too-large".to_owned()));

        let key = key(&syncs, "my-project").await.unwrap();
        let turns = syncs.turns.of(&key.id);
        turns.start_empty(&server("devbox"));
        assert_eq!(get_other_index(&primary).await, Ok(()));
    }

    /// Because `old` cannot be read, the client expects the server to keep its existing entry and builds a
    /// combined index that still counts against the budget.
    #[tokio::test]
    async fn counts_with_an_entry_of_a_file_that_cannot_be_read() {
        thread_local!(static HAS_COMPARED: Cell<bool> = const { Cell::new(false) });

        for has_change in [false, true] {
            HAS_COMPARED.set(false);
            let (network, syncs) = with_sync(&["devbox"]).await;
            drop(syncs);

            let root = network.path("my-project");
            fs::write(root.join("old"), "content").unwrap();
            if !has_change {
                fs::remove_file(root.join("file")).unwrap();
            }

            let Some(_locked) = Locked::new(&root, "old".as_ref()) else {
                return;
            };

            network.set(
                "devbox",
                Condition::Answers(|request| match request {
                    Request::CompareIndex { .. } if HAS_COMPARED.replace(true) => {
                        vec![Reply::IndexEqual]
                    }
                    Request::CompareIndex { .. } => {
                        let path = "old".to_owned().try_into().unwrap();
                        let entry = (path, plain_file(b"old"));
                        vec![Reply::IndexPart(vec![entry; 10_000]), Reply::IndexEnd]
                    }
                    _ => vec![Reply::Changed {
                        failed: Vec::new(),
                        overwritten: Vec::new(),
                    }],
                }),
            );

            let syncs = network.syncs();
            let primary = command_connection(&syncs).await;
            expect_failure(&flush(&syncs).await, "file-unreadable", 6, "");
            assert!(primary.budget().used() > 0, "{has_change}");
        }
    }
}

mod restored_paths {
    use super::*;

    /// Edits `file` on the server, then runs an automatic flush to send a local edit over it.
    async fn restore(network: &Network, syncs: &Arc<Syncs>, file: &str) {
        let theirs = network.path("devbox/my-project").join(file);
        fs::write(&theirs, "their edit").unwrap();
        fs::write(network.path("my-project").join(file), "our edit").unwrap();

        let key = key(syncs, "my-project").await.unwrap();
        let server = server("devbox");
        let (copy, ..) = syncs
            .flush_copy(&key, &server, Caller::Watcher, &CancellationToken::new())
            .await;
        expect_success(&copy);
        assert_eq!(fs::read_to_string(theirs).unwrap(), "our edit");
    }

    async fn synced() -> (Network, Arc<Syncs>) {
        let (network, syncs) = with_sync(&["devbox"]).await;
        fs::write(network.path("my-project/other"), "content").unwrap();
        expect_success(&flush(&syncs).await);
        (network, syncs)
    }

    #[tokio::test]
    async fn are_named_once_after_a_restart_of_the_daemon() {
        let (network, syncs) = synced().await;
        restore(&network, &syncs, "file").await;
        drop(syncs);

        for expected in [&["file"][..], &[]] {
            // The cleared list has to outlast the daemon too.
            let syncs = network.syncs();
            let copy = flush(&syncs).await;
            assert_eq!(expect_success(&copy).restored.paths, expected);
        }
    }

    /// Flushes `my-project` and a slower sync with one command, and runs `meanwhile` once only the slower one
    /// is left. Returns what the command names as restored in `my-project`.
    async fn flush_beside_a_slower_sync(
        network: &Network,
        syncs: &Arc<Syncs>,
        meanwhile: impl AsyncFnOnce(),
    ) -> Vec<String> {
        fs::create_dir(network.path("slower")).unwrap();
        create(network, syncs, "slower", &["devbox"]).await.unwrap();
        let slower = key(syncs, "slower").await.unwrap();
        let copy = syncs.turns.of(&slower.id).copy(&server("devbox"));
        let held = copy.known.lock().await;

        let turns = syncs.turns.of(&key(syncs, "my-project").await.unwrap().id);
        fs::write(network.path("my-project/new"), "").unwrap();
        let after_the_first = async {
            while !network.path("devbox/my-project/new").exists() {
                sleep(Duration::from_millis(1)).await;
            }
            // Wait for the rest of the first flush.
            drop(turns.copy(&server("devbox")).known.lock().await);
            meanwhile().await;
            drop(held);
        };

        let names = named(&["my-project", "slower"]);
        let (report, ()) = tokio::join!(syncs.flush(names, BTreeSet::new(), None), after_the_first);
        let copy = report.unwrap().syncs.remove(0).servers.remove(0);
        expect_success(&copy).restored.paths.clone()
    }

    #[tokio::test]
    async fn stay_when_a_running_command_does_not_name_them() {
        let (network, syncs) = synced().await;
        restore(&network, &syncs, "file").await;

        let restore_other = async || restore(&network, &syncs, "other").await;
        let shown = flush_beside_a_slower_sync(&network, &syncs, restore_other).await;
        assert_eq!(shown, ["file"]);

        let copy = flush(&syncs).await;
        assert_eq!(expect_success(&copy).restored.paths, ["other"]);
    }

    #[tokio::test]
    async fn stay_when_a_running_command_names_the_same_path_of_a_deleted_sync() {
        let (network, syncs) = synced().await;
        restore(&network, &syncs, "file").await;

        let create_again = async || {
            syncs.delete(name("my-project"), false, true).await.unwrap();
            create(&network, &syncs, "my-project", &["devbox"])
                .await
                .unwrap();
            fs::write(network.path("my-project/file"), "content").unwrap();
            expect_success(&flush(&syncs).await);
            restore(&network, &syncs, "file").await;
        };
        let shown = flush_beside_a_slower_sync(&network, &syncs, create_again).await;
        assert_eq!(shown, ["file"]);

        let copy = flush(&syncs).await;
        assert_eq!(expect_success(&copy).restored.paths, ["file"]);
    }

    /// Every flush would otherwise wait for the disk.
    #[tokio::test]
    async fn are_the_only_reason_for_a_flush_to_write_the_registry() {
        let (network, syncs) = synced().await;
        let registry = network.path("client/syncs.json");
        fs::remove_file(&registry).unwrap();

        fs::write(network.path("my-project/file"), "new").unwrap();
        expect_success(&flush(&syncs).await);
        assert!(!registry.exists());

        restore(&network, &syncs, "file").await;
        assert!(registry.exists());
    }
}

/// The server applied the other changes anyway, and nothing else records which server edits they replaced.
mod restored_paths_after_an_answer_without_room {
    use super::*;
    use crate::sync::blocks::tests::noise;

    /// Name of the last file. The names of the others are the letters before it.
    const LAST: char = 'i';

    thread_local! {
        static HAS_LARGE_FILE: Cell<bool> = const { Cell::new(false) };
        static CHANGE_COUNT: Cell<usize> = const { Cell::new(0) };
    }

    /// Replies to the first `Apply` with more than the 48 MiB budget, and replies to later `Apply` requests
    /// saying their first path was overwritten.
    fn answer(request: &Request) -> Vec<Reply> {
        let (mut failed, mut overwritten) = (Vec::new(), Vec::new());
        match request {
            Request::CompareIndex { .. } if HAS_LARGE_FILE.get() => {
                let path = "very-large".to_owned().try_into().unwrap();
                let old = plain_file(b"old");
                return vec![Reply::IndexPart(vec![(path, old)]), Reply::IndexEnd];
            }
            Request::CompareIndex { .. } => return vec![Reply::IndexEnd],
            Request::ListBlocks { .. } => return vec![Reply::Blocks(None)],
            Request::Apply { changes, .. } => {
                CHANGE_COUNT.set(CHANGE_COUNT.get() + 1);
                if CHANGE_COUNT.get() == 1 {
                    let one = change::FailedPath {
                        path: "a".to_owned().try_into().unwrap(),
                        reason: FailureReason::NeedsNewFile,
                    };
                    failed = vec![one; 300_000];
                } else {
                    overwritten.push(changes.puts[0].path.clone());
                }
            }
            _ => {}
        }

        vec![Reply::Changed {
            failed,
            overwritten,
        }]
    }

    async fn with_changes() -> (Network, Arc<Syncs>) {
        CHANGE_COUNT.set(0);
        let (network, syncs) = with_sync(&["devbox"]).await;
        drop(syncs);

        let root = network.path("my-project");
        // One message has room for all except the last.
        for (number, file) in ('a'..=LAST).enumerate() {
            fs::write(root.join(file.to_string()), noise(number as u64, 60_000)).unwrap();
        }
        if HAS_LARGE_FILE.get() {
            fs::write(root.join("very-large"), noise(9, 100_000)).unwrap();
        }

        network.set("devbox", Condition::Answers(answer));
        // All requests are in flight before the first reply arrives.
        network.set_delay("devbox", Duration::from_secs(1));
        let syncs = network.syncs();
        (network, syncs)
    }

    async fn flush_changes() {
        let (_network, syncs) = with_changes().await;
        expect_failure(&flush(&syncs).await, "server-answer-too-large", 1, "");
        expect_kept(&syncs).await;
    }

    async fn expect_kept(syncs: &Syncs) {
        let key = key(syncs, "my-project").await.unwrap();
        let unseen = syncs.sync(&key).await.unwrap().unseen;
        assert_eq!(unseen[&server("devbox")].list().paths, [LAST.to_string()]);
    }

    #[tokio::test]
    async fn are_kept_for_the_next_flush() {
        HAS_LARGE_FILE.set(false);
        flush_changes().await;
    }

    #[tokio::test(start_paused = true)]
    async fn are_kept_when_the_flush_gives_way() {
        HAS_LARGE_FILE.set(false);
        let (network, syncs) = with_changes().await;

        let sent_before = network.change_count("devbox");
        let flush = tokio::spawn({
            let syncs = Arc::clone(&syncs);
            async move { flush(&syncs).await }
        });
        while network.change_count("devbox") < sent_before + 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        // The server has not received the changes yet.
        assert_eq!(CHANGE_COUNT.get(), 0);

        flush.abort();
        syncs.stop(&name("my-project")).await.unwrap();
        expect_kept(&syncs).await;
    }

    #[tokio::test]
    async fn are_kept_when_a_large_file_waits_for_an_answer() {
        HAS_LARGE_FILE.set(true);
        flush_changes().await;
    }
}

/// The budget in tests is 48 MiB.
mod memory_of_failed_paths {
    use super::*;

    const PATH_LENGTH: usize = 200;

    thread_local! {
        static PATH_COUNT: Cell<usize> = const { Cell::new(0) };
        static COMPARISON_COUNT: Cell<usize> = const { Cell::new(0) };
    }

    fn long_path(number: usize) -> WirePath {
        format!("{number:0PATH_LENGTH$}").try_into().unwrap()
    }

    /// Replies with an index of server-only long paths, fails every removal, and never answers the second
    /// index comparison.
    fn answer(request: &Request) -> Vec<Reply> {
        match request {
            Request::CompareIndex { .. } => {
                COMPARISON_COUNT.set(COMPARISON_COUNT.get() + 1);
                if COMPARISON_COUNT.get() > 1 {
                    return Vec::new();
                }

                let index: Vec<_> = (0..PATH_COUNT.get())
                    .map(|number| (long_path(number), Entry::Directory))
                    .collect();
                index
                    .chunks(1000)
                    .map(|part| Reply::IndexPart(part.to_vec()))
                    .chain([Reply::IndexEnd])
                    .collect()
            }
            Request::Apply { changes, .. } => {
                let failed = changes.removals.iter().map(|removal| change::FailedPath {
                    path: removal.path().clone(),
                    reason: FailureReason::Failed(Failure(String::new())),
                });
                vec![Reply::Changed {
                    failed: failed.collect(),
                    overwritten: Vec::new(),
                }]
            }
            _ => Vec::new(),
        }
    }

    /// Creates `my-project` on a normal server, then replaces the server with one whose index has
    /// `path_count` paths.
    async fn with_server(path_count: usize) -> (Network, Arc<Syncs>, Arc<Primary>) {
        PATH_COUNT.set(path_count);
        COMPARISON_COUNT.set(0);
        let (network, syncs) = with_sync(&["devbox"]).await;
        drop(syncs);

        network.set("devbox", Condition::Answers(answer));
        let syncs = network.syncs();
        let primary = command_connection(&syncs).await;
        (network, syncs, primary)
    }

    #[tokio::test(start_paused = true)]
    async fn counts_until_the_flush_has_ended() {
        let (_network, syncs, primary) = with_server(10_000).await;
        let used_before = primary.budget().used();
        let flush = tokio::spawn(async move { flush(&syncs).await });

        // After this, the flush is waiting for the second index comparison.
        sleep(Duration::from_secs(10)).await;
        // The index has each path once too.
        let both = 2 * 10_000 * PATH_LENGTH;
        assert!(primary.budget().used() >= used_before + both);

        // The server never answers.
        expect_failure(&flush.await.unwrap(), "server-not-responding", 4, "");
        assert_eq!(primary.budget().used(), used_before);
    }

    #[tokio::test(start_paused = true)]
    async fn has_a_limit() {
        let (_network, syncs, _primary) = with_server(80_000).await;
        expect_failure(&flush(&syncs).await, "server-answer-too-large", 1, "");
    }
}

mod turns {
    use super::*;

    /// A server that only answers pings should block only flushes to that server.
    #[tokio::test(start_paused = true)]
    async fn of_a_stuck_server_do_not_hold_up_another() {
        let (network, syncs) = with_sync(&["buildbox", "devbox"]).await;
        drop(syncs);
        network.set("buildbox", Condition::Answers(|_| Vec::new()));
        let syncs = network.syncs();

        let stuck = tokio::spawn({
            let syncs = Arc::clone(&syncs);
            async move { flush_all(&syncs).await }
        });
        tokio::task::yield_now().await;

        let servers = BTreeSet::from([server("devbox")]);
        let report = syncs
            .flush(named(&["my-project"]), servers, None)
            .await
            .unwrap();
        expect_success(&report.syncs[0].servers[0]);
        assert!(!stuck.is_finished());

        // Stopping the sync waits for the stuck flush, but not forever.
        syncs.stop(&name("my-project")).await.unwrap();
        assert!(stuck.is_finished());
    }

    #[tokio::test]
    async fn of_flushes_at_once_all_succeed() {
        let (_network, syncs) = with_sync(&["devbox"]).await;
        let flushes = (0..5).map(|_| flush(&syncs));
        for copy in futures_util::future::join_all(flushes).await {
            expect_success(&copy);
        }
    }
}

/// Flushing the replacement sync would target a sync the user did not ask for, and the report would still
/// name the old directory.
#[tokio::test(start_paused = true)]
async fn a_flush_leaves_another_sync_alone_that_got_the_name_while_it_waited() {
    let (network, syncs) = with_sync(&["devbox"]).await;
    let key = key(&syncs, "my-project").await.unwrap();

    let turn = syncs.turn(&key.id).await;
    let flushed = tokio::spawn({
        let syncs = Arc::clone(&syncs);
        let names = FlushedSyncs::Named([key.name.clone()].into());
        async move { syncs.flush(names, BTreeSet::new(), None).await }
    });
    sleep(Duration::from_secs(1)).await;

    let other = Sync {
        id: Id::random(),
        ..syncs.sync(&key).await.unwrap()
    };
    let changed = syncs.change(move |content| {
        content.syncs.insert(key.name, other);
    });
    changed.await.unwrap();

    drop(turn);
    let report = flushed.await.unwrap().unwrap();
    let error = report.syncs[0].servers[0].error.as_ref().unwrap();
    assert_eq!(error.code, "sync-not-found");
    assert!(
        error
            .message
            .contains("replaced by another sync with the same name"),
        "{error:?}"
    );
    assert!(!network.path("devbox/my-project/file").exists());
}
