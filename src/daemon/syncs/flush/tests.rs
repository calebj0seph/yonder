use std::{cell::RefCell, fs};

use tokio::time::timeout;

use super::{failure::MAX_FAILED, *};
use crate::{
    daemon::{
        fake::{Condition, Network},
        syncs::tests::{create, expect_error, name, network, replace_directory, states},
    },
    ipc::{flush::PathList, sync::State},
    protocol::{
        change::{self, FailureReason},
        message::{Failure, Reply, Request},
    },
    sync::index::ContentId,
    test_directory::link_directory,
};

mod convergence;
use convergence::Locked;

fn server(name: &str) -> ServerName {
    name.to_owned().try_into().unwrap()
}

fn named(names: &[&str]) -> FlushedSyncs {
    FlushedSyncs::Named(names.iter().map(|one| name(one)).collect())
}

/// A network with the sync `my-project` on these servers. Its directory has the file `file`.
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
    let flushed = syncs.flush(named(&["my-project"]), BTreeSet::new(), None);
    let mut flushed = flushed.await.unwrap();
    syncs.confirm(&flushed);
    flushed.syncs.remove(0).servers
}

/// Flushes `my-project`, which is on one server.
async fn flush(syncs: &Arc<Syncs>) -> FlushedCopy {
    flush_all(syncs).await.remove(0)
}

/// Flushes `my-project` to a server that gives this answer to the first comparison, and then agrees with
/// everything. The first comparison comes between the scan and the sending.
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

/// Checks the error of a flush. `hint` is a part of the way out.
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
        let paths = |paths: &[&str]| -> PathList {
            let paths: Vec<_> = paths.iter().map(|path| (*path).to_owned()).collect();
            paths.into()
        };
        let expected = CopyChanges {
            copied: paths(&[".yonderignore", "new/", "new/file"]),
            changed: paths(&["file"]),
            removed: paths(&["directory/", "directory/old"]),
            restored: paths(&["lost"]),
            kept: paths(&["ignored"]),
        };
        assert_eq!(expect_success(&copy), &expected);
        assert!(network.path("devbox/my-project/ignored").exists());

        let again = flush(&syncs).await;
        assert_eq!(expect_success(&again), &CopyChanges::default());
    }

    /// The daemon knows the server's index, so it sends the files before the server looks at its own.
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

    /// Windows finds a file under every spelling of its name, and Linux tells them apart.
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
    async fn keep_a_locked_file_under_another_capitalisation() {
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
            let mut options = fs::File::options();
            options
                .read(true)
                .share_mode(0)
                .open(ours.join(path))
                .unwrap()
        });
        let copy = flush(&syncs).await;
        drop(locked);
        assert!(!copy.up_to_date);
        let failed: BTreeSet<_> = copy.failed.iter().map(|one| &*one.path).collect();
        let expected = ["Docs/page", "FILE", "docs/page", "file"];
        assert_eq!(failed, BTreeSet::from(expected));
        for path in ["file", "docs/page"] {
            let theirs = network.path("devbox/my-project").join(path);
            assert!(theirs.is_file(), "{path}");
        }
        expect_success(&flush(&syncs).await);
    }

    /// The edit is gone, whatever else keeps the server from being up to date.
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

    /// The test server cannot store these names on Windows, so another one takes its place.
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
        let copy = flush_after(&network, || {
            vec![Reply::IndexPart(vec![file]), Reply::IndexEnd]
        });
        let copy = copy.await;
        for name in names {
            fs::remove_dir(root.join(name)).unwrap();
        }
        let changes = expect_success(&copy);
        assert_eq!(changes.copied.paths, ["con/", "file", "nul.d/"]);
        assert_eq!(changes.changed.paths, ["aux/"]);
    }

    /// Nobody can sync a socket, so it must not make every flush fail.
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

    /// The files would otherwise stay on the server for ever.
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

    /// Each of them takes many messages, and the server accepts only so much without an answer.
    #[tokio::test]
    async fn can_be_larger_than_every_limit() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let mut noise = vec![0; 10 * 1024 * 1024];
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

mod selection {
    use super::*;

    async fn flushed_names(syncs: &Arc<Syncs>, selected: FlushedSyncs) -> Vec<String> {
        let report = syncs.flush(selected, BTreeSet::new(), None).await.unwrap();
        let names = report.syncs.iter().map(|sync| sync.name.to_string());
        names.collect()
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
        let error = syncs.flush(around, BTreeSet::new(), None).await;
        assert_eq!(expect_error(error, "sync-not-found").exit_code, 3);
    }

    #[tokio::test]
    async fn of_all_leaves_out_what_is_stopped() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        fs::create_dir(network.path("other")).unwrap();
        create(&network, &syncs, "other", &["devbox"])
            .await
            .unwrap();
        syncs.stop(&name("my-project")).await.unwrap();
        let report = syncs.flush(FlushedSyncs::All, BTreeSet::new(), None).await;
        let report = report.unwrap();
        assert_eq!(report.syncs.len(), 1);
        assert_eq!(report.syncs[0].name, name("other"));
        assert_eq!(report.skipped, [name("my-project")]);
    }

    #[tokio::test]
    async fn can_be_one_server() {
        let (network, syncs) = with_sync(&["buildbox", "devbox"]).await;
        let servers = BTreeSet::from([server("devbox")]);
        let report = syncs.flush(named(&["my-project"]), servers, None).await;
        let report = report.unwrap();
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
        let mut options = fs::File::options();
        let locked = options
            .read(true)
            .share_mode(0)
            .open(network.path("my-project/file"))
            .unwrap();
        let copy = flush(&syncs).await;
        expect_failure(&copy, "file-unreadable", 6, "Close the program");
        assert_eq!(copy.failed[0].path, "file");
        // The others are there all the same.
        assert!(network.path("devbox/my-project/other").exists());
        drop(locked);
        expect_success(&flush(&syncs).await);
    }

    /// An earlier scan has read the file, so this one takes it for known. The server keeps the directory,
    /// because it would otherwise lose that and get nothing in its place.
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

        let locked = Locked::new(&network.path("my-project"), "a".as_ref());
        // `root` can read everything.
        let Some(locked) = locked else { return };
        let copy = flush(&syncs).await;
        assert!(network.path("devbox/my-project/a/x").exists());
        expect_failure(&copy, "file-unreadable", 6, "Close the program");
        assert_eq!(copy.failed.len(), 1);
        assert_eq!(copy.failed[0].path, "a");
        drop(locked);
        expect_success(&flush(&syncs).await);
        assert!(network.path("devbox/my-project/a").is_file());
    }

    #[tokio::test(start_paused = true)]
    async fn names_a_file_that_changes_all_the_time() {
        use std::io::Write;

        let (network, syncs) = with_sync(&["devbox"]).await;
        let path = network.path("my-project/log");
        fs::write(&path, vec![0; 1024 * 1024]).unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = std::thread::spawn({
            let stop = Arc::clone(&stop);
            move || {
                let mut log = fs::File::options().append(true).open(path).unwrap();
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    log.write_all(b"x").unwrap();
                }
            }
        });
        // On a busy machine the writer pauses now and then, and the flush then succeeds.
        let mut copy = flush(&syncs).await;
        for _ in 0..200 {
            if !copy.up_to_date {
                break;
            }
            copy = flush(&syncs).await;
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        writer.join().unwrap();
        expect_failure(&copy, "file-changing", 6, "`.yonderignore`");
        assert_eq!(copy.failed[0].path, "log");
        expect_success(&flush(&syncs).await);
    }

    #[tokio::test]
    async fn says_how_to_start_a_stopped_sync() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        syncs.stop(&name("my-project")).await.unwrap();
        let copy = flush(&syncs).await;
        expect_failure(&copy, "sync-stopped", 6, "`yonder sync start my-project`");
        assert!(!network.path("devbox/my-project/file").exists());
    }

    /// Every file would otherwise look deleted.
    #[tokio::test]
    async fn deletes_nothing_when_the_local_directory_is_gone() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        expect_success(&flush(&syncs).await);
        replace_directory(&network);
        let copy = flush(&syncs).await;
        expect_failure(
            &copy,
            "local-root-missing",
            6,
            "Put the original directory back",
        );
        assert!(network.path("devbox/my-project/file").exists());
    }

    #[tokio::test]
    async fn copies_nothing_when_the_ignore_file_has_a_mistake() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        fs::write(network.path("my-project/.yonderignore"), "[b-a]\n").unwrap();
        let copy = flush(&syncs).await;
        expect_failure(&copy, "ignore-file-unusable", 6, "Correct the file");
        assert!(!network.path("devbox/my-project/file").exists());
    }

    #[tokio::test]
    async fn says_what_to_do_about_a_lost_index() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        fs::remove_dir_all(network.path("devbox/.yonder/indexes")).unwrap();
        let copy = flush(&syncs).await;
        expect_failure(&copy, "index-lost", 6, "first save the files");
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
        let restored = ["a/", "a/b/", "a/b/large", "file"];
        assert_eq!(expect_success(&copy).restored.paths, restored);
        let large = fs::read(network.path("devbox/my-project/a/b/large")).unwrap();
        assert!(large == noise);
    }

    /// Windows, where no server runs, does not allow a user to move the data root.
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

    /// Replaces the file by one that needs more bytes than each of the next connections carries.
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

    /// The answer that names the file can be lost after the server has replaced it.
    #[tokio::test]
    async fn does_not_hide_what_the_flush_overwrote() {
        let (network, syncs) = with_sync(&["devbox"]).await;
        expect_success(&flush(&syncs).await);
        for budget in (200..2000).step_by(60) {
            fs::write(network.path("devbox/my-project/file"), "theirs").unwrap();
            network.cut("devbox").await;
            network.cut_after("devbox", &[budget]);
            let mut copy = flush(&syncs).await;
            if copy.error.is_some() {
                // The connection broke before the data root was open.
                syncs.servers.forget_failure(&server("devbox")).await;
                copy = flush(&syncs).await;
            }
            let restored = &expect_success(&copy).restored.paths;
            assert_eq!(*restored, ["file"], "after {budget} bytes");
        }
    }

    /// An SSH server can block an address from which many connections come.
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
        let copy = timeout(Duration::from_secs(20), flush(&syncs)).await;
        expect_failure(
            &copy.unwrap(),
            "server-unreachable",
            4,
            "server check devbox",
        );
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

mod time_limit {
    use super::*;

    /// The flush goes on without the command, and the next command waits for it.
    #[tokio::test]
    async fn ends_only_the_wait() {
        let (_network, syncs) = with_sync(&["devbox"]).await;
        let limit = Some(Duration::ZERO);
        let report = syncs.flush(named(&["my-project"]), BTreeSet::new(), limit);
        let report = report.await.unwrap();
        expect_failure(
            &report.syncs[0].servers[0],
            "flush-timed-out",
            5,
            "Run the same command again",
        );
        let list = syncs.list().await.unwrap();
        assert_eq!(states(&list), [("my-project", "devbox", State::Flushing)]);

        expect_success(&flush(&syncs).await);
        let list = syncs.list().await.unwrap();
        assert_eq!(states(&list), [("my-project", "devbox", State::Connected)]);
    }
}

/// A user would otherwise never learn that the server had another content.
#[tokio::test]
async fn what_a_flush_overwrote_is_shown_by_the_next_one_when_nobody_saw_it() {
    let (network, syncs) = with_sync(&["devbox"]).await;
    expect_success(&flush(&syncs).await);
    fs::write(network.path("devbox/my-project/file"), "theirs").unwrap();
    let limit = Some(Duration::ZERO);
    let unseen = syncs.flush(named(&["my-project"]), BTreeSet::new(), limit);
    assert!(!unseen.await.unwrap().syncs[0].servers[0].up_to_date);
    let copy = flush(&syncs).await;
    assert_eq!(expect_success(&copy).restored.paths, ["file"]);
    let copy = flush(&syncs).await;
    assert_eq!(expect_success(&copy), &CopyChanges::default());
}

/// The scan has only seen directories, so no file tells the flush that something is wrong.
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
    let copy = flush_after(&network, move || {
        fs::rename(&directory, old).unwrap();
        link_directory(&secret, &directory);
        vec![Reply::IndexEnd]
    });
    let copy = copy.await;
    let copied = &expect_success(&copy).copied.paths;
    assert!(copied.iter().any(|path| path == "old/name/"), "{copied:?}");
    assert!(
        copied.iter().all(|path| path != "directory/name/"),
        "{copied:?}"
    );
}

/// Servers that answer something that an honest one does not.
mod strange_server {
    use super::*;

    /// Creates the sync on an honest server, and replaces that by one that answers like this.
    async fn flush_to(answer: fn(&Request) -> Vec<Reply>) -> FlushedCopy {
        let (network, syncs) = with_sync(&["devbox"]).await;
        drop(syncs);
        network.set("devbox", Condition::Answers(answer));
        flush(&network.syncs()).await
    }

    /// It would otherwise hold the sync for ever.
    #[tokio::test(start_paused = true)]
    async fn that_answers_only_pings_is_given_up() {
        let copy = flush_to(|_| Vec::new()).await;
        expect_failure(&copy, "server-not-responding", 4, "its disk still answers");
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

    /// The client reads only what its own scan found.
    #[tokio::test]
    async fn cannot_ask_for_files_outside_the_directory() {
        let copy = flush_to(|request| match request {
            Request::CompareIndex { .. } => {
                let paths = ["../config.toml", "C:\\file", "missing"];
                let paths = paths.map(|path| WirePath::try_from(path.to_owned()).ok());
                let paths: Vec<_> = paths.into_iter().flatten().collect();
                let part = paths.iter().map(|path| (path.clone(), Entry::Directory));
                let part = part.collect();
                vec![
                    Reply::Drifted(paths),
                    Reply::IndexPart(part),
                    Reply::IndexEnd,
                ]
            }
            Request::Apply { changes, .. } => {
                let puts = changes.puts.iter().map(|put| put.path.as_str());
                assert!(puts.eq(["file"]));
                vec![Reply::Changed {
                    failed: Vec::new(),
                    overwritten: Vec::new(),
                }]
            }
            request => panic!("{request:?}"),
        })
        .await;
        assert!(!copy.up_to_date);
    }

    /// Returns an answer to a comparison that has the files that the client is about to remove.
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
        // The words of the server are a quotation that nothing in them can end.
        let (_, quoted) = error.message.split_once("The server says: \"").unwrap();
        let (_, after) = quoted.split_once('"').unwrap();
        assert!(after.starts_with(", and "), "{error:?}");
        assert!(quoted.len() < 3000);
        assert!(!error.hint.unwrap().contains("rm"));
        assert_eq!(copy.failed.len(), MAX_FAILED);
        assert!(!copy.failed[0].message.contains("rm"));
    }

    /// The names would otherwise be another place for text of the server.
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

mod turns {
    use super::*;

    /// A server that answers only pings holds only the flushes to itself.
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
        let flushed = syncs.flush(named(&["my-project"]), servers, None).await;
        expect_success(&flushed.unwrap().syncs[0].servers[0]);
        assert!(!stuck.is_finished());

        // Stopping the sync waits for both, and does not wait for ever.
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
