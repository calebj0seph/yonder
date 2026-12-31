//! Tests of local changes made while a flush is running, mostly after the flush has made its plan.

use std::{
    io::{Seek, SeekFrom, Write},
    ops::Range,
    sync::atomic::{AtomicUsize, Ordering},
    thread,
};

use super::*;
use crate::{
    daemon::local::LocalDirectory,
    sync::{blocks::tests::noise, scan::Reads},
    test_moments,
};

/// Content for files that must never reach the server.
const SECRET: &str = "secret";

/// Size of a large file that exceeds the outgoing queue, so the client is still reading the rest of the file
/// when the server refuses it.
const MANY_PARTS: usize = 8_000_000;

/// Flushes `my-project` with `files` and a large file `a`, then overwrites `a` with new content.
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

/// Runs `action` while the client asks about the blocks of `a`. It reads nothing until the server replies.
fn during_large_change(
    network: &Network,
    syncs: &Syncs,
    action: impl FnOnce(PathBuf) + Send + 'static,
) {
    // The client would not ask about a version that it has read recently.
    syncs.recent_lists.clear();
    let root = network.path("my-project");
    let is_meant = |request: &Request| matches!(request, Request::ListBlocks { .. });
    network.before("devbox", is_meant, move || action(root));
}

/// Runs `action` right before the server receives `StartFile` for the first large file it does not have.
fn before_large_file(network: &Network, action: impl FnOnce(PathBuf) + Send + 'static) {
    let root = network.path("my-project");
    let is_meant = |request: &Request| matches!(request, Request::StartFile { .. });
    network.before("devbox", is_meant, move || action(root));
}

fn on_server(network: &Network, path: &str) -> Option<String> {
    fs::read_to_string(network.path("devbox/my-project").join(path)).ok()
}

#[tokio::test]
async fn that_leave_out_a_file_keep_what_is_written_then() {
    for caller in CALLERS {
        let (network, syncs) = with_large_change(&["z"]).await;
        fs::write(network.path("my-project/z"), "new").unwrap();

        during_large_change(&network, &syncs, |root| {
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

/// The server has the new version of `a` completely when the patterns change, but not in its place yet.
#[tokio::test]
async fn that_leave_out_a_large_file_before_the_end_of_its_group_keep_the_old_one() {
    let (network, syncs) = with_large_change(&[]).await;
    fs::write(network.path("my-project/b"), noise(3, MANY_PARTS)).unwrap();

    let is_meant = |request: &Request| {
        let is_other = |path: &WirePath| path.as_str() == "b";
        matches!(request, Request::StartFile { path, .. } if is_other(path))
    };
    let root = network.path("my-project");
    network.before("devbox", is_meant, move || {
        fs::write(root.join(".yonderignore"), "a\n").unwrap();
    });

    expect_success(&flush(&syncs).await);
    let large = |file| fs::read(network.path("devbox/my-project").join(file)).unwrap();
    assert!(large("a") == noise(1, 200_000));
    assert!(large("b") == noise(3, MANY_PARTS));
}

/// The scan cache cannot see such a change.
#[tokio::test]
async fn that_keep_the_size_and_time_of_a_file_arrive() {
    const BLOCK: Range<usize> = 19 * 8192..20 * 8192;
    let old = noise(2, 200_000);

    // The client does not know the content of the first block, so it sees the change when it reads the block.
    // The server has the second one elsewhere, and only the hash of the whole file differs from the scan.
    for block in [&noise(3, BLOCK.len()), &old[..BLOCK.len()]] {
        let (network, syncs) = with_large_change(&[]).await;
        let file = network.path("my-project/a");
        fs::write(&file, &old).unwrap();
        expect_success(&flush(&syncs).await);

        // The insertion moves the rest of the file, so the client reads that part again to compare it.
        let mut inserted = old.clone();
        inserted.splice(50_000..50_000, *b"insertion");
        fs::write(&file, &inserted).unwrap();
        let modified = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
        let set_time = move |file: &Path| {
            let file = fs::File::options().write(true).open(file).unwrap();
            file.set_modified(modified).unwrap();
        };
        set_time(&file);

        let mut changed = inserted;
        changed[BLOCK].copy_from_slice(block);
        let content = changed.clone();
        during_large_change(&network, &syncs, move |root| {
            fs::write(root.join("a"), content).unwrap();
            set_time(&root.join("a"));
        });

        expect_success(&flush(&syncs).await);
        assert!(fs::read(network.path("devbox/my-project/a")).unwrap() == changed);
    }
}

/// Changes `a` in each of the next `count` rounds after the client has asked about the server's blocks.
fn change_in_each_round(network: Arc<Network>, syncs: Arc<Syncs>, count: u8) {
    if count == 0 {
        return;
    }

    let (during, asking) = (Arc::clone(&network), Arc::clone(&syncs));
    during_large_change(&during, &asking, move |root| {
        let mut content = noise(1, 200_000);
        content[0] ^= count;
        fs::write(root.join("a"), content).unwrap();
        change_in_each_round(network, syncs, count - 1);
    });
}

/// Only a change on the server makes the last round send the whole file.
#[tokio::test]
async fn that_use_up_all_rounds_but_the_last_still_send_only_the_changed_blocks() {
    let (network, syncs) = with_large_change(&[]).await;
    let mut content = noise(1, 200_000);
    content[0] ^= 200;
    fs::write(network.path("my-project/a"), content).unwrap();

    let network = Arc::new(network);
    change_in_each_round(Arc::clone(&network), Arc::clone(&syncs), 2);
    let transferred_before = network.transferred("devbox");
    expect_success(&flush(&syncs).await);
    assert!(network.transferred("devbox") - transferred_before < 50_000);

    let mut expected = noise(1, 200_000);
    expected[0] ^= 1;
    assert!(fs::read(network.path("devbox/my-project/a")).unwrap() == expected);
}

/// Windows matches a directory or file under any capitalisation, whereas an ignore pattern matches only one.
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

        during_large_change(&network, &syncs, move |root| {
            fs::rename(root.join(old), root.join(new)).unwrap();
            fs::write(root.join("export/deep/z"), SECRET).unwrap();
        });

        expect_success(&flush_as(&syncs, Caller::Watcher).await);
        // The old name is gone, as after any other rename.
        assert_eq!(on_server(&network, "export/deep/z"), None, "{new}");
        assert!(fs::read(network.path("devbox/my-project/a")).unwrap() == noise(3, 200_000));
    }
}

/// The user did not ask to copy the files that `.yonderignore` excluded.
#[tokio::test]
async fn that_remove_the_ignore_file_end_the_flush() {
    for caller in CALLERS {
        let (network, syncs) = with_large_change(&[]).await;
        fs::write(network.path("my-project/.yonderignore"), "z\n").unwrap();
        fs::write(network.path("my-project/z"), SECRET).unwrap();

        during_large_change(&network, &syncs, |root| {
            fs::remove_file(root.join(".yonderignore")).unwrap();
        });

        let copy = flush_as(&syncs, caller).await;
        expect_failure(&copy, "ignore-file-gone", 6, "--without-ignore-file`");
        assert_eq!(on_server(&network, "z"), None);
    }
}

/// The flush sees no `.yonderignore` at its start and none at the end.
#[tokio::test]
async fn that_add_an_ignore_file_for_a_moment_end_the_flush_after_another_scan() {
    for caller in CALLERS {
        let (network, syncs) = with_large_change(&["z"]).await;
        fs::write(network.path("my-project/z"), "new").unwrap();

        let runtime = tokio::runtime::Handle::current();
        let others = Arc::clone(&syncs);
        during_large_change(&network, &syncs, move |root| {
            fs::write(root.join(".yonderignore"), "z\n").unwrap();
            fs::write(root.join("z"), SECRET).unwrap();

            // Calling `block_on` directly on the runtime thread would panic.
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

/// No scan ever sees the temporary `.yonderignore` file.
#[tokio::test]
async fn that_add_an_ignore_file_for_a_moment_end_the_flush_that_has_seen_it() {
    for caller in CALLERS {
        let (network, syncs) = with_large_change(&["z"]).await;

        let network = Arc::new(network);
        let later = Arc::clone(&network);
        during_large_change(&network, &syncs, move |root| {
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

/// Someone replaced a directory on the server with a file. Only a change that writes into that directory
/// needs to replace the file.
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

/// Failures for the ignored files filled the `MAX_FAILED` limit, which must not hide the failure of the
/// remaining file.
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
    // The server can refuse `z` before Yonder rechecks `.yonderignore`, so `zz` triggers that recheck.
    fs::write(network.path("my-project/zz"), "small").unwrap();

    before_large_file(&network, |root| {
        fs::write(root.join(".yonderignore"), "build/\n").unwrap();
    });

    let copy = flush_as(&syncs, Caller::Command).await;
    let message = expect_failure(&copy, "server-disk-full", 6, "Free some space").message;
    assert!(message.ends_with("and 1100 more paths failed"), "{message}");

    assert_eq!(copy.failed.len(), MAX_FAILED);
    assert!(copy.failed.iter().all(|one| one.path.starts_with("src/")));
}

/// The disk-full failure belonged to the old large file `a` rather than the directory that replaced it.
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

/// The first round's plan only intended to forget `z`, not delete it.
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

/// Renames `from` to `to` once no thread holds an open handle inside it, as Windows requires.
fn move_away(from: &Path, to: &Path) {
    let started = std::time::Instant::now();
    while let Err(error) = fs::rename(from, to) {
        assert!(started.elapsed() < TIME_LIMIT, "{from:?}: {error}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// The client already has the large file open and is still reading the file when it moves.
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

/// The replacement directory at `my-project` no longer matches what the server has.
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
    // The server had already received the change before the directory was replaced.
    assert_eq!(on_server(&network, "file").as_deref(), Some("new"));
}

/// Modifies the end of the new file `large` during each of its first `count` uploads. Returns the network,
/// the flush result and the number of uploads.
async fn flush_while_large_file_changes(count: usize) -> (Arc<Network>, FlushedCopy, usize) {
    let (network, syncs) = with_sync(&["devbox"]).await;
    expect_success(&flush(&syncs).await);

    let large = network.path("my-project/large");
    fs::write(&large, noise(1, MANY_PARTS)).unwrap();

    let network = Arc::new(network);
    let before = network.change_count("devbox");
    let known = LocalDirectory::find(&network.path("my-project")).unwrap();
    let change_count = AtomicUsize::new(0);
    let watched = Arc::clone(&network);
    let change_end = move |_| {
        let uploads = watched.change_count("devbox") - before;
        if uploads <= count && change_count.fetch_max(uploads, Ordering::Relaxed) < uploads {
            let mut file = fs::File::options().write(true).open(&large).unwrap();
            file.seek(SeekFrom::End(-1)).unwrap();
            file.write_all(&[uploads as u8]).unwrap();
        }
    };
    test_moments::set(known.path(), Some(Arc::new(change_end)));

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
        "Run the command again when nothing is writing to that path",
    );
    assert_eq!(uploads, 3);
}

/// Deletes `z` during the upload of `a` in each round, and changes both files again at the end of the round.
fn lose_file_in_each_round(network: Arc<Network>, syncs: Arc<Syncs>, rounds: Arc<AtomicUsize>) {
    let (during, asking) = (Arc::clone(&network), Arc::clone(&syncs));
    during_large_change(&during, &asking, move |root| {
        fs::remove_file(root.join("z")).unwrap();
        let round = rounds.fetch_add(1, Ordering::Relaxed) + 1;

        let is_end = |request: &Request| matches!(request, Request::CompareIndex { .. });
        let next = Arc::clone(&network);
        network.before("devbox", is_end, move || {
            fs::write(root.join("a"), noise(2 + round as u64, 200_000)).unwrap();
            fs::write(root.join("z"), "new".repeat(round)).unwrap();
            lose_file_in_each_round(next, syncs, rounds);
        });
    });
}

#[tokio::test]
async fn that_lose_a_file_in_each_round_are_reported() {
    let (network, syncs) = with_large_change(&["z"]).await;
    fs::write(network.path("my-project/z"), "new").unwrap();

    let network = Arc::new(network);
    let rounds = Arc::new(AtomicUsize::new(0));
    lose_file_in_each_round(
        Arc::clone(&network),
        Arc::clone(&syncs),
        Arc::clone(&rounds),
    );
    let copy = flush(&syncs).await;
    network.cancel_before("devbox");

    let hint = "Run the command again when nothing is writing to that path";
    expect_failure(&copy, "file-changing", 6, hint);
    assert_eq!(rounds.load(Ordering::Relaxed), 3);
    assert_eq!(on_server(&network, "z").as_deref(), Some("old"));
}

#[tokio::test]
async fn that_delete_a_file_before_it_is_sent_delete_it_on_the_server() {
    let (network, syncs) = with_large_change(&["z"]).await;
    fs::write(network.path("my-project/z"), "new").unwrap();
    during_large_change(&network, &syncs, |root| {
        fs::remove_file(root.join("z")).unwrap()
    });

    let copy = flush(&syncs).await;
    let changes = expect_success(&copy);
    assert_eq!(changes.removed.paths, ["z"]);
    assert_eq!(on_server(&network, "z"), None);
}

#[derive(Clone, Copy, PartialEq)]
enum Replacement {
    Nothing,
    Directory,
    Link,
}

/// Another program can replace the synced directory to reach files it may not read itself. No later flush
/// could correct edits made in the moved directory after the move.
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

        for entry in fs::read_dir(network.path("devbox/my-project")).unwrap() {
            let file = entry.unwrap().path();
            assert!(!fs::read(&file).unwrap().starts_with(b"xxxx"), "{file:?}");
        }
    }
}

/// Tests where the file with a changed executable bit sorts either after or before the large file.
#[cfg(has_server)]
mod with_only_a_new_executable_bit {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn make_executable(network: &Network, path: &str) {
        let file = network.path("my-project").join(path);
        fs::set_permissions(file, fs::Permissions::from_mode(0o755)).unwrap();
    }

    /// After the new scan, the next round does not know which executable bits the server already has.
    #[tokio::test]
    async fn undo_no_edit_on_the_server_after_a_new_scan() {
        let (network, syncs) = with_large_change(&["z"]).await;
        make_executable(&network, "z");
        fs::write(network.path("devbox/my-project/z"), "theirs").unwrap();

        during_large_change(&network, &syncs, |root| {
            fs::write(root.join(".yonderignore"), "other\n").unwrap();
        });

        expect_success(&flush_as(&syncs, Caller::Watcher).await);
        assert_eq!(on_server(&network, "z").as_deref(), Some("theirs"));

        let copy = flush_as(&syncs, Caller::Command).await;
        assert_eq!(expect_success(&copy).restored.paths, ["z"]);
    }

    /// The server cannot change the mode of `0` in place because it has another hard link.
    #[tokio::test]
    async fn undo_no_edit_that_someone_makes_during_the_flush() {
        for (caller, content) in [(Caller::Watcher, "theirs"), (Caller::Command, "old")] {
            let (network, syncs) = with_large_change(&["0"]).await;

            let theirs = network.path("devbox/my-project/0");
            fs::hard_link(&theirs, network.path("elsewhere")).unwrap();
            make_executable(&network, "0");

            // By `EndFile`, the server has already answered about `0`'s executable bit.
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

                // Status still reports `0` as changed because the server does not have the executable bit.
                let status = syncs.status(name("my-project")).await.unwrap();
                let differences = status.syncs[0].servers[0].differences.as_ref().unwrap();
                assert_eq!(differences.change, ["0"]);
            }
        }
    }
}

/// The scan misses the file, and an error keeps the plan from finding out whether it exists.
#[tokio::test]
async fn that_cannot_look_for_a_missed_file_keep_it_on_the_server() {
    const FILE: &str = "missed-by-the-scan";

    for caller in CALLERS {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let ours = network.path("my-project").join(FILE);
        fs::write(&ours, "content").unwrap();
        expect_success(&flush(&syncs).await);
        drop(syncs);

        // A new client compares the indexes between the scan and the plan.
        let syncs = network.syncs();
        command_connection(&syncs).await;
        fs::remove_file(&ours).unwrap();
        let is_compare = |request: &Request| matches!(request, Request::CompareIndex { .. });
        network.before("devbox", is_compare, move || {
            fs::write(ours, "content").unwrap();
            test_moments::fail_access(FILE, Some(test_moments::TOO_MANY_OPEN_FILES));
        });

        let copy = flush_as(&syncs, caller).await;
        test_moments::fail_access(FILE, None);
        assert_eq!(on_server(&network, FILE).as_deref(), Some("content"));
        expect_failure(&copy, "file-unreadable", 6, "");
        expect_success(&flush_as(&syncs, caller).await);
    }
}

/// The scan finds a file in the place of the directory, and an error keeps the plan from looking there again.
#[tokio::test]
async fn that_cannot_look_for_a_replaced_directory_keep_it_on_the_server() {
    const DIRECTORY: &str = "replaced-by-a-file";

    for caller in CALLERS {
        let (network, syncs) = with_sync(&["devbox"]).await;
        let ours = network.path("my-project").join(DIRECTORY);
        fs::create_dir(&ours).unwrap();
        fs::write(ours.join("x"), "content").unwrap();
        expect_success(&flush(&syncs).await);
        drop(syncs);

        // A new client compares the indexes between the scan and the plan.
        let syncs = network.syncs();
        command_connection(&syncs).await;
        fs::remove_dir_all(&ours).unwrap();
        fs::write(&ours, "a file").unwrap();
        let is_compare = |request: &Request| matches!(request, Request::CompareIndex { .. });
        network.before("devbox", is_compare, || {
            test_moments::fail_access(DIRECTORY, Some(test_moments::TOO_MANY_OPEN_FILES));
        });

        let copy = flush_as(&syncs, caller).await;
        test_moments::fail_access(DIRECTORY, None);
        let inside = format!("{DIRECTORY}/x");
        assert_eq!(on_server(&network, &inside).as_deref(), Some("content"));
        expect_failure(&copy, "file-unreadable", 6, "");

        expect_success(&flush_as(&syncs, caller).await);
        assert_eq!(on_server(&network, DIRECTORY).as_deref(), Some("a file"));
    }
}

/// The scan finds a directory in the place of the file. The file is back before the plan, but nobody can read it.
#[tokio::test]
async fn that_come_after_a_file_is_back_keep_it_on_the_server() {
    for caller in CALLERS {
        let (network, syncs) = with_sync(&["devbox"]).await;
        expect_success(&flush(&syncs).await);
        drop(syncs);

        // A new client compares the indexes between the scan and the plan.
        let syncs = network.syncs();
        command_connection(&syncs).await;
        let root = network.path("my-project");
        let ours = root.join("file");
        fs::remove_file(&ours).unwrap();
        fs::create_dir(&ours).unwrap();

        let locked = Arc::new(std::sync::Mutex::new(None));
        let lock = Arc::clone(&locked);
        let is_compare = |request: &Request| matches!(request, Request::CompareIndex { .. });
        network.before("devbox", is_compare, move || {
            fs::remove_dir(&ours).unwrap();
            fs::write(&ours, "content").unwrap();
            *lock.lock().unwrap() = Locked::new(&root, "file".as_ref());
        });

        let copy = flush_as(&syncs, caller).await;
        let Some(locked) = locked.lock().unwrap().take() else {
            // `root` can read everything.
            return;
        };
        assert_eq!(on_server(&network, "file").as_deref(), Some("content"));
        expect_failure(&copy, "file-unreadable", 6, "");

        drop(locked);
        expect_success(&flush_as(&syncs, caller).await);
    }
}

/// Rust reports a network drive that cannot be reached as `NotFound`, like a deleted file.
#[cfg(windows)]
#[tokio::test]
async fn that_lose_a_network_drive_keep_the_file_on_the_server() {
    const ERROR_BAD_NETPATH: i32 = 53;
    const FILE: &str = "on-a-lost-drive";

    for caller in CALLERS {
        for is_lost_before_the_scan in [true, false] {
            let (network, syncs) = with_sync(&["devbox"]).await;
            let ours = network.path("my-project").join(FILE);
            fs::write(&ours, "old").unwrap();
            expect_success(&flush(&syncs).await);
            drop(syncs);

            // A new client compares the indexes between the scan and the plan.
            let syncs = network.syncs();
            command_connection(&syncs).await;
            fs::write(&ours, "newer").unwrap();

            let lose = || test_moments::fail_access(FILE, Some(ERROR_BAD_NETPATH));
            if is_lost_before_the_scan {
                lose();
            } else {
                let is_compare =
                    |request: &Request| matches!(request, Request::CompareIndex { .. });
                network.before("devbox", is_compare, lose);
            }

            let copy = flush_as(&syncs, caller).await;
            test_moments::fail_access(FILE, None);
            assert_eq!(on_server(&network, FILE).as_deref(), Some("old"));
            expect_failure(&copy, "file-unreadable", 6, "");

            expect_success(&flush_as(&syncs, caller).await);
            assert_eq!(on_server(&network, FILE).as_deref(), Some("newer"));
        }
    }
}

/// Another program can lock the file only while the plan is made. The plan must not keep the old name, because
/// a server that ignores capitals would then refuse the new one.
#[cfg(windows)]
#[tokio::test]
async fn that_come_after_a_short_lock_on_a_file_with_a_new_capitalisation_copy_it() {
    use std::os::windows::fs::OpenOptionsExt;

    for caller in CALLERS {
        for edit in [None, Some("edited")] {
            let (network, syncs) = with_sync(&["devbox"]).await;
            expect_success(&flush(&syncs).await);
            drop(syncs);

            // A new client compares the indexes between the scan and the plan.
            let syncs = network.syncs();
            command_connection(&syncs).await;
            let known = LocalDirectory::find(&network.path("my-project")).unwrap();
            let file = known.path().join("FILE");
            fs::rename(known.path().join("file"), &file).unwrap();
            if let Some(content) = edit {
                fs::write(&file, content).unwrap();
            }

            let root = known.path().to_owned();
            let is_compare = |request: &Request| matches!(request, Request::CompareIndex { .. });
            network.before("devbox", is_compare, move || {
                let lock = fs::File::options().read(true).share_mode(0).open(file);
                let lock = std::sync::Mutex::new(Some(lock.unwrap()));
                // The first moment after the plan was made.
                let release = move |_: Moment| drop(lock.lock().unwrap().take());
                test_moments::set(&root, Some(Arc::new(release)));
            });

            let copy = flush_as(&syncs, caller).await;
            test_moments::set(known.path(), None);
            expect_success(&copy);
            let expected = edit.unwrap_or("content");
            assert_eq!(on_server(&network, "FILE").as_deref(), Some(expected));
        }
    }
}
