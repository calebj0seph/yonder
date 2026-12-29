//! What the user does while a flush runs, after it has made its plan.

use std::{
    io::{Seek, SeekFrom, Write},
    sync::atomic::{AtomicUsize, Ordering},
    thread,
};

use super::*;
use crate::{
    daemon::local::LocalDirectory,
    sync::{chunks::tests::noise, scan::Reads},
    test_moments,
};

/// The content of files that no server may get.
const SECRET: &str = "secret";

/// The size of a large file that does not fit into the queue to the server, so that the client still has to
/// read the end of it when the server refuses it.
const MANY_PARTS: usize = 4_000_000;

/// Returns a client that has flushed these files, and then changed the large file `a`.
async fn with_large_change(files: &[&str]) -> (Network, Arc<Syncs>) {
    let (network, syncs) = with_sync(&["devbox"]).await;
    fs::write(network.path("my-project/a"), noise(1, 200_000)).unwrap();
    for file in files {
        fs::write(network.path("my-project").join(file), "old").unwrap();
    }
    expect_success(&flush(&syncs).await);
    fs::write(network.path("my-project/a"), noise(2, 200_000)).unwrap();
    (network, syncs)
}

/// Does something while the list of the chunks of `a` is on its way. The client reads nothing until the
/// server has answered.
fn during_large_change(network: &Network, action: impl FnOnce(PathBuf) + Send + 'static) {
    let root = network.path("my-project");
    let is_meant = |request: &Request| matches!(request, Request::AddToRecipe { .. });
    network.before("devbox", is_meant, move || action(root));
}

/// Does something right before the server learns about the first large file that it does not have.
fn before_large_file(network: &Network, action: impl FnOnce(PathBuf) + Send + 'static) {
    let root = network.path("my-project");
    let is_meant = |request: &Request| matches!(request, Request::StartFile { .. });
    network.before("devbox", is_meant, move || action(root));
}

fn on_server(network: &Network, path: &str) -> Option<String> {
    fs::read_to_string(network.path("devbox/my-project").join(path)).ok()
}

/// Both the user and the daemon can start the flush.
const CALLERS: [Caller; 2] = [Caller::Command, Caller::Watcher];

async fn flush_as(syncs: &Arc<Syncs>, caller: Caller) -> FlushedCopy {
    let (key, server) = (key(syncs, "my-project").await.unwrap(), server("devbox"));
    syncs
        .flush_copy(&key, &server, caller, &CancellationToken::new())
        .await
        .0
}

#[tokio::test]
async fn that_leave_out_a_file_keep_what_is_written_then() {
    for caller in CALLERS {
        let (network, syncs) = with_large_change(&["z"]).await;
        fs::write(network.path("my-project/z"), "new").unwrap();
        during_large_change(&network, |root| {
            fs::write(root.join(".yonderignore"), "z\n").unwrap();
            fs::write(root.join("z"), SECRET).unwrap();
        });
        expect_success(&flush_as(&syncs, caller).await);
        assert_eq!(on_server(&network, "z").as_deref(), Some("old"));
        assert_eq!(on_server(&network, ".yonderignore").as_deref(), Some("z\n"));
        let large = fs::read(network.path("devbox/my-project/a")).unwrap();
        assert!(large == noise(2, 200_000));
    }
}

/// Windows finds a directory or a file under any capitalisation, and a pattern is only for one.
#[cfg(windows)]
#[tokio::test]
async fn that_only_change_the_capitalisation_give_away_nothing_that_is_left_out() {
    for (old, new) in [
        ("export", "Export"),
        ("export/deep", "export/Deep"),
        ("export/deep/z", "export/deep/Z"),
    ] {
        let (network, syncs) = with_large_change(&[]).await;
        fs::create_dir_all(network.path("my-project/export/deep")).unwrap();
        fs::write(network.path("my-project/export/deep/z"), "old").unwrap();
        fs::write(
            network.path("my-project/.yonderignore"),
            format!("/{new}\n"),
        )
        .unwrap();
        expect_success(&flush(&syncs).await);
        fs::write(network.path("my-project/a"), noise(3, 200_000)).unwrap();
        fs::write(network.path("my-project/export/deep/z"), "new").unwrap();
        during_large_change(&network, move |root| {
            fs::rename(root.join(old), root.join(new)).unwrap();
            fs::write(root.join("export/deep/z"), SECRET).unwrap();
        });
        expect_success(&flush_as(&syncs, Caller::Watcher).await);
        // The old name is gone, as after any other rename.
        assert_eq!(on_server(&network, "export/deep/z"), None, "{new}");
        assert!(fs::read(network.path("devbox/my-project/a")).unwrap() == noise(3, 200_000));
    }
}

/// The user did not ask to have the files copied that it left out.
#[tokio::test]
async fn that_remove_the_ignore_file_end_the_flush() {
    for caller in CALLERS {
        let (network, syncs) = with_large_change(&[]).await;
        fs::write(network.path("my-project/.yonderignore"), "z\n").unwrap();
        fs::write(network.path("my-project/z"), SECRET).unwrap();
        during_large_change(&network, |root| {
            fs::remove_file(root.join(".yonderignore")).unwrap();
        });
        let copy = flush_as(&syncs, caller).await;
        expect_failure(&copy, "ignore-file-gone", 6, "--without-ignore-file`");
        assert_eq!(on_server(&network, "z"), None);
    }
}

/// The flush has seen no file at its start and none at the end.
#[tokio::test]
async fn that_add_an_ignore_file_for_a_moment_end_the_flush_after_another_scan() {
    for caller in CALLERS {
        let (network, syncs) = with_large_change(&["z"]).await;
        fs::write(network.path("my-project/z"), "new").unwrap();
        let (runtime, others) = (tokio::runtime::Handle::current(), Arc::clone(&syncs));
        during_large_change(&network, move |root| {
            fs::write(root.join(".yonderignore"), "z\n").unwrap();
            fs::write(root.join("z"), SECRET).unwrap();
            // The thread of the runtime cannot wait for this itself.
            let scan = thread::spawn(move || {
                runtime.block_on(async {
                    let key = others.find(&name("my-project")).await.unwrap();
                    let sync = others.sync(&key).await.unwrap();
                    others.scan(&key.name, &sync, Reads::Changed).await.unwrap();
                });
            });
            scan.join().unwrap();
            fs::remove_file(root.join(".yonderignore")).unwrap();
        });
        let copy = flush_as(&syncs, caller).await;
        expect_failure(&copy, "ignore-file-gone", 6, "--without-ignore-file`");
        assert_eq!(on_server(&network, "z").as_deref(), Some("old"));
    }
}

/// No scan ever finds it.
#[tokio::test]
async fn that_add_an_ignore_file_for_a_moment_end_the_flush_that_has_seen_it() {
    for caller in CALLERS {
        let (network, syncs) = with_large_change(&["z"]).await;
        let network = Arc::new(network);
        let later = Arc::clone(&network);
        during_large_change(&network, move |root| {
            fs::write(root.join(".yonderignore"), "z\n").unwrap();
            fs::write(root.join("z"), SECRET).unwrap();
            // The client compares after the plan has ended, and scans again after that.
            let is_meant = |request: &Request| matches!(request, Request::CompareIndex { .. });
            later.before("devbox", is_meant, move || {
                fs::remove_file(root.join(".yonderignore")).unwrap();
            });
        });
        let copy = flush_as(&syncs, caller).await;
        expect_failure(&copy, "ignore-file-gone", 6, "--without-ignore-file`");
        assert_eq!(on_server(&network, "z").as_deref(), Some("old"));
    }
}

/// Someone has put a file in the place of a directory on the server. Only a file that has to go into the
/// directory needs the place.
#[tokio::test]
async fn that_undo_an_edit_keep_what_is_in_the_way_of_it() {
    for is_deleted in [true, false] {
        let (network, syncs) = with_sync(&["devbox"]).await;
        fs::create_dir(network.path("my-project/a")).unwrap();
        fs::write(network.path("my-project/a/file"), "old").unwrap();
        expect_success(&flush(&syncs).await);
        let theirs = network.path("devbox/my-project/a");
        fs::remove_dir_all(&theirs).unwrap();
        fs::write(&theirs, "theirs").unwrap();
        fs::write(network.path("my-project/a/file"), "new").unwrap();
        let root = network.path("my-project");
        let is_meant = |request: &Request| matches!(request, Request::Apply { .. });
        network.before("devbox", is_meant, move || {
            if is_deleted {
                fs::remove_file(root.join("a/file")).unwrap();
            } else {
                fs::write(root.join(".yonderignore"), "a/file\n").unwrap();
            }
        });
        flush_as(&syncs, Caller::Watcher).await;
        assert_eq!(on_server(&network, "a").as_deref(), Some("theirs"));
    }
}

/// The reasons for the failures of the other files are all that the flush had space for.
#[tokio::test]
async fn that_leave_out_many_failures_do_not_hide_another_one() {
    for caller in CALLERS {
        let (network, syncs) = with_sync(&["devbox"]).await;
        network.set_room("devbox", Some(100));
        fs::create_dir(network.path("my-project/build")).unwrap();
        for number in 0..MAX_FAILED {
            let file = network.path("my-project/build").join(number.to_string());
            fs::write(file, [0; 200]).unwrap();
        }
        fs::write(network.path("my-project/code"), noise(1, MANY_PARTS)).unwrap();
        fs::write(network.path("my-project/z"), "small").unwrap();
        before_large_file(&network, |root| {
            fs::write(root.join(".yonderignore"), "build/\n").unwrap();
        });
        let copy = flush_as(&syncs, caller).await;
        expect_failure(&copy, "server-disk-full", 6, "Free some space");
        let failed: Vec<_> = copy.failed.iter().map(|one| &*one.path).collect();
        assert_eq!(failed, ["code"]);
        assert_eq!(on_server(&network, "z").as_deref(), Some("small"));
    }
}

#[tokio::test]
async fn that_leave_out_some_of_many_failures_change_their_number() {
    let (network, syncs) = with_sync(&["devbox"]).await;
    network.set_room("devbox", Some(100));
    for directory in ["build", "src"] {
        fs::create_dir(network.path("my-project").join(directory)).unwrap();
        for number in 0..1100 {
            let file = network.path("my-project").join(directory);
            fs::write(file.join(number.to_string()), [0; 200]).unwrap();
        }
    }
    fs::write(network.path("my-project/z"), noise(1, MANY_PARTS)).unwrap();
    // The server can refuse the large file before Yonder looks at the patterns again, which it does for this one.
    fs::write(network.path("my-project/zz"), "small").unwrap();
    before_large_file(&network, |root| {
        fs::write(root.join(".yonderignore"), "build/\n").unwrap();
    });
    let copy = flush_as(&syncs, Caller::Command).await;
    let error = expect_failure(&copy, "server-disk-full", 6, "Free some space");
    let message = error.message;
    assert!(message.ends_with("and 1100 more paths failed"), "{message}");
    assert_eq!(copy.failed.len(), MAX_FAILED);
    assert!(copy.failed.iter().all(|one| one.path.starts_with("src/")));
}

/// The failure was one of the large file.
#[tokio::test]
async fn that_put_a_directory_in_the_place_of_a_large_file_copy_it_at_once() {
    for caller in CALLERS {
        let (network, syncs) = with_sync(&["devbox"]).await;
        network.set_room("devbox", Some(100));
        fs::write(network.path("my-project/a"), noise(1, MANY_PARTS)).unwrap();
        fs::write(network.path("my-project/z"), "small").unwrap();
        before_large_file(&network, |root| {
            fs::write(root.join(".yonderignore"), "# none\n").unwrap();
            fs::remove_file(root.join("a")).unwrap();
            fs::create_dir(root.join("a")).unwrap();
            fs::write(root.join("a/file"), "content").unwrap();
        });
        expect_success(&flush_as(&syncs, caller).await);
        assert_eq!(on_server(&network, "a/file").as_deref(), Some("content"));
    }
}

/// The plan of the first round only wanted to forget the file.
#[tokio::test]
async fn that_delete_a_file_are_reported_as_a_deletion() {
    let (network, syncs) = with_large_change(&["z"]).await;
    fs::write(network.path("my-project/.yonderignore"), "z\n").unwrap();
    drop(syncs);
    let root = network.path("my-project");
    let is_meant = |request: &Request| matches!(request, Request::CompareIndex { .. });
    // The scan is over, and the plan comes next.
    network.before("devbox", is_meant, move || {
        fs::write(root.join(".yonderignore"), "# none\n").unwrap();
        fs::remove_file(root.join("z")).unwrap();
    });
    let copy = flush(&network.syncs()).await;
    let changes = expect_success(&copy);
    assert_eq!(on_server(&network, "z"), None);
    assert_eq!(changes.removed.paths, ["z"]);
    assert_eq!(changes.kept.count, 0);
}

/// Moves something, as soon as no thread uses a file in it. Windows allows it only then.
fn move_away(from: &Path, to: &Path) {
    let started = std::time::Instant::now();
    while let Err(error) = fs::rename(from, to) {
        assert!(started.elapsed() < TIME_LIMIT, "{from:?}: {error}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// The client has the file open and still reads it.
#[tokio::test]
async fn that_move_a_large_file_to_a_place_that_is_left_out_end_its_sending() {
    // Windows does not let anybody move a directory while a file in it is open.
    for (old, new) in [
        ("d/large", "hidden/large"),
        ("d/large", "hidden/d/large"),
        ("d", "hidden/e"),
    ] {
        if cfg!(windows) && old == "d" {
            continue;
        }
        let (network, syncs) = with_sync(&["devbox"]).await;
        network.forbid("devbox", SECRET.as_bytes());
        for directory in ["d", "hidden/d"] {
            fs::create_dir_all(network.path("my-project").join(directory)).unwrap();
        }
        fs::write(network.path("my-project/.yonderignore"), "/hidden/\n").unwrap();
        fs::write(network.path("my-project/d/large"), noise(1, MANY_PARTS)).unwrap();
        before_large_file(&network, move |root| {
            fs::rename(root.join(old), root.join(new)).unwrap();
            let secrets = SECRET.repeat(MANY_PARTS / SECRET.len() + 1);
            let place = root.join(if old == "d" { "hidden/e/large" } else { new });
            // The size stays the same at every moment.
            let mut file = fs::File::options().write(true).open(place).unwrap();
            file.write_all(&secrets.as_bytes()[..MANY_PARTS]).unwrap();
        });
        expect_success(&flush_as(&syncs, Caller::Watcher).await);
        assert_eq!(network.leak("devbox"), None, "{new}");
        assert!(!network.path("devbox/my-project/d/large").exists());
    }
}

/// The directory that is there now has something else than the server.
#[tokio::test]
async fn that_replace_the_directory_after_the_last_message_are_noticed() {
    let (network, syncs) = with_sync(&["devbox"]).await;
    expect_success(&flush(&syncs).await);
    fs::write(network.path("my-project/file"), "new").unwrap();
    let [root, away] = ["my-project", "away"].map(|path| network.path(path));
    let is_meant = |request: &Request| matches!(request, Request::CompareIndex { .. });
    network.before("devbox", is_meant, move || {
        move_away(&root, &away);
        fs::create_dir(&root).unwrap();
    });
    let copy = flush(&syncs).await;
    expect_failure(&copy, "local-root-missing", 6, "");
    // The server had already got everything.
    assert_eq!(on_server(&network, "file").as_deref(), Some("new"));
}

/// Changes the end of the new file `large` during each of its first `count` uploads. Returns the result of the
/// command, and the number of uploads.
async fn flush_while_large_file_changes(count: usize) -> (Arc<Network>, FlushedCopy, usize) {
    let (network, syncs) = with_sync(&["devbox"]).await;
    expect_success(&flush(&syncs).await);
    let file = network.path("my-project/large");
    fs::write(&file, noise(1, MANY_PARTS)).unwrap();
    let network = Arc::new(network);
    let before = network.change_count("devbox");
    let known = LocalDirectory::find(&network.path("my-project")).unwrap();
    let change_count = AtomicUsize::new(0);
    let watched = Arc::clone(&network);
    test_moments::set(
        known.path(),
        Some(Arc::new(move |_| {
            let uploads = watched.change_count("devbox") - before;
            if uploads <= count && change_count.fetch_max(uploads, Ordering::Relaxed) < uploads {
                let mut file = fs::File::options().write(true).open(&file).unwrap();
                file.seek(SeekFrom::End(-1)).unwrap();
                file.write_all(&[uploads as u8]).unwrap();
            }
        })),
    );
    let copy = flush(&syncs).await;
    test_moments::set(known.path(), None);
    let uploads = network.change_count("devbox") - before;
    (network, copy, uploads)
}

/// The user saves the file once.
#[tokio::test]
async fn that_save_a_large_file_during_its_upload_reach_the_server() {
    let (network, copy, uploads) = flush_while_large_file_changes(1).await;
    expect_success(&copy);
    assert_eq!(uploads, 2);
    let [ours, theirs] = ["my-project", "devbox/my-project"]
        .map(|root| fs::read(network.path(root).join("large")).unwrap());
    assert!(ours == theirs);
}

#[tokio::test]
async fn that_never_end_are_reported_after_an_upload_in_each_round() {
    let (_network, copy, uploads) = flush_while_large_file_changes(usize::MAX).await;
    expect_failure(
        &copy,
        "file-changing",
        6,
        "Try again when nothing writes there",
    );
    assert_eq!(uploads, 3);
}

#[derive(Clone, Copy, PartialEq)]
enum Replacement {
    Nothing,
    Directory,
    Link,
}

/// Another program can put something in the place of the directory, to get at files that it may not read itself.
/// No later flush could correct what the user edits in the directory after the move.
#[tokio::test]
async fn that_move_the_directory_away_end_the_flush() {
    for replacement in [
        Replacement::Nothing,
        Replacement::Directory,
        Replacement::Link,
    ] {
        let (network, syncs) = with_sync(&["devbox"]).await;
        expect_success(&flush(&syncs).await);
        // The files need several messages.
        let write_all = |directory: &str, seed: u64| {
            fs::create_dir_all(network.path(directory)).unwrap();
            for number in 0..300 {
                let mut content = noise(seed + number, 60_000);
                content[..4].copy_from_slice(if seed == 0 { b"ours" } else { b"xxxx" });
                let file = network.path(directory).join(format!("{number:03}"));
                fs::write(file, content).unwrap();
            }
        };
        write_all("my-project", 0);
        write_all("other", 1000);
        let [root, away, other] = ["my-project", "away", "other"].map(|path| network.path(path));
        let is_meant = |request: &Request| matches!(request, Request::Apply { .. });
        network.before("devbox", is_meant, move || {
            move_away(&root, &away);
            for number in 0..300 {
                fs::write(away.join(format!("{number:03}")), "xxxx").unwrap();
            }
            match replacement {
                Replacement::Nothing => {}
                Replacement::Directory => move_away(&other, &root),
                Replacement::Link => link_directory(&other, &root),
            }
        });
        let copy = flush(&syncs).await;
        expect_failure(&copy, "local-root-missing", 6, "");
        for file in fs::read_dir(network.path("devbox/my-project")).unwrap() {
            let file = file.unwrap().path();
            assert!(!fs::read(&file).unwrap().starts_with(b"xxxx"), "{file:?}");
        }
    }
}

/// The files whose bit has changed come after the large file, or before it.
#[cfg(has_server)]
mod with_only_a_new_executable_bit {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn make_executable(network: &Network, path: &str) {
        let file = network.path("my-project").join(path);
        fs::set_permissions(file, fs::Permissions::from_mode(0o755)).unwrap();
    }

    /// The next round does not know which bits the server has already.
    #[tokio::test]
    async fn undo_no_edit_on_the_server_after_a_new_scan() {
        let (network, syncs) = with_large_change(&["z"]).await;
        make_executable(&network, "z");
        fs::write(network.path("devbox/my-project/z"), "theirs").unwrap();
        during_large_change(&network, |root| {
            fs::write(root.join(".yonderignore"), "other\n").unwrap();
        });
        expect_success(&flush_as(&syncs, Caller::Watcher).await);
        assert_eq!(on_server(&network, "z").as_deref(), Some("theirs"));
        let copy = flush_as(&syncs, Caller::Command).await;
        assert_eq!(expect_success(&copy).restored.paths, ["z"]);
    }

    /// The server cannot change the mode of the file, which has another name.
    #[tokio::test]
    async fn undo_no_edit_that_someone_makes_during_the_flush() {
        for (caller, content) in [(Caller::Watcher, "theirs"), (Caller::Command, "old")] {
            let (network, syncs) = with_large_change(&["0"]).await;
            let theirs = network.path("devbox/my-project/0");
            fs::hard_link(&theirs, network.path("elsewhere")).unwrap();
            make_executable(&network, "0");
            // The server has answered about the bit by then.
            let is_meant = |request: &Request| matches!(request, Request::EndFile { .. });
            network.before("devbox", is_meant, move || {
                fs::write(theirs, "theirs").unwrap();
            });
            let copy = flush_as(&syncs, caller).await;
            assert_eq!(on_server(&network, "0").as_deref(), Some(content));
            if caller == Caller::Command {
                assert_eq!(expect_success(&copy).restored.paths, ["0"]);
            } else {
                expect_failure(
                    &copy,
                    "executable-bit-not-set",
                    6,
                    "`yonder flush my-project",
                );
                // Nothing says that the server has the bit.
                let status = syncs.status(name("my-project")).await.unwrap();
                let differences = status.syncs[0].servers[0].differences.as_ref();
                assert_eq!(differences.unwrap().change, ["0"]);
            }
        }
    }
}
