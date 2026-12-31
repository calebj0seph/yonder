//! Automatic-flush behaviour for large files transferred individually.

use std::{
    cell::RefCell,
    io::{Seek, SeekFrom, Write},
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

use super::*;
use crate::{
    daemon::local::LocalDirectory,
    protocol::{
        change::{FailedPath, FailureReason},
        message::{Failure, MAX_UNANSWERED, Reply},
    },
    sync::blocks::tests::noise,
    test_moments::{self, Moment},
};

/// Large enough to be compared by blocks.
const LARGE: usize = 1_000_000;

/// Large enough that the client waits for replies before it has sent the whole file.
const LARGER_THAN_THE_LIMIT: usize = MAX_UNANSWERED + LARGE;

#[tokio::test(start_paused = true)]
async fn count_with_the_blocks_that_were_sent() {
    let world = World::watched(&["devbox"]).await;
    let large = world.network.path("my-project/large");
    let mut content = noise(1, LARGE);
    fs::write(&large, &content).unwrap();

    world.edit("file", "new");
    sleep(SOON).await;
    let before = world.automatic().await.unwrap();
    assert!(before.sent_bytes >= LARGE as u64);

    content[LARGE / 2] ^= 1;
    fs::write(&large, &content).unwrap();
    world
        .network
        .watchers
        .report_change("large", ChangeKind::Modified);
    sleep(SOON).await;

    let after = world.automatic().await.unwrap();
    assert_eq!(after.sent_files, before.sent_files + 1);
    let bytes = after.sent_bytes - before.sent_bytes;
    assert!((1..LARGE as u64 / 2).contains(&bytes), "{bytes} bytes");

    let copy = world.network.path("devbox/my-project/large");
    assert!(fs::read(copy).unwrap() == content);
}

/// A large file is only visible on the server after `EndFile`, so `stop` does not wait for an unfinished
/// transfer.
#[tokio::test]
async fn do_not_hold_up_the_end_of_a_sync() {
    thread_local!(static HAS_CONTENT: RefCell<bool> = const { RefCell::new(false) });

    let world = World::new(&["devbox"]);
    world.create(&["devbox"], true).await.unwrap();
    // Real time runs in this test, so wait for an explicit flush instead of sleeping a fixed duration.
    world.flush().await;

    let answer = |request: &Request| match request {
        Request::CompareIndex { .. } => vec![Reply::IndexEnd],
        Request::FileData { .. } => {
            HAS_CONTENT.set(true);
            Vec::new()
        }
        Request::EndFile { .. } => panic!("the rest of the file was sent"),
        _ => vec![Reply::Changed {
            failed: Vec::new(),
            overwritten: Vec::new(),
        }],
    };

    world.network.set("devbox", Condition::Answers(answer));
    world.network.cut("devbox").await;

    let large = noise(1, LARGER_THAN_THE_LIMIT);
    fs::write(world.network.path("my-project/file"), large).unwrap();
    world.edit("other", "content");
    while !HAS_CONTENT.with_borrow(|has_content| *has_content) {
        sleep(Duration::from_millis(1)).await;
    }

    let started = Instant::now();
    assert_eq!(world.stop().await, []);
    assert!(started.elapsed() < Duration::from_secs(10));
}

/// Keep reporting that something blocks the directory even after subsequent edits to other files.
#[tokio::test(start_paused = true)]
async fn do_not_hide_what_is_in_the_way_of_their_directory() {
    let world = World::watched(&["devbox"]).await;
    fs::write(world.network.path("devbox/my-project/a"), "theirs").unwrap();
    fs::create_dir(world.network.path("my-project/a")).unwrap();
    fs::write(world.network.path("my-project/a/large"), noise(1, LARGE)).unwrap();
    for number in 0..10 {
        let small = world.network.path("my-project/a").join(number.to_string());
        fs::write(small, noise(number, 10_000)).unwrap();
    }

    let sent = async || world.automatic().await.unwrap().sent_files;
    let before = sent().await;
    world.edit("file", "one");
    sleep(SOON).await;
    let first = sent().await;
    // Several files inside `a` can be sent before the server reports that `a` is blocked.
    assert!((1..=12).contains(&(first - before)), "{}", first - before);

    for content in ["two", "three", "four"] {
        world.edit("file", content);
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some(content));
        let error = world.automatic().await.unwrap().error.unwrap();
        assert_eq!(error.code, "path-blocked");
    }

    assert_eq!(sent().await - first, 3);

    // An explicit flush retries postponed paths immediately.
    assert_eq!(world.flush().await.error.unwrap().code, "path-blocked");
    fs::remove_file(world.network.path("devbox/my-project/a")).unwrap();
    assert!(world.flush().await.up_to_date);
    assert!(world.network.path("devbox/my-project/a/9").exists());
}

/// Renaming a blocked directory away clears the error and copies the files at the new path.
#[tokio::test(start_paused = true)]
async fn are_sent_again_when_the_user_moves_what_is_blocked() {
    let world = World::watched(&["devbox"]).await;
    fs::write(world.network.path("devbox/my-project/a"), "theirs").unwrap();
    fs::create_dir(world.network.path("my-project/a")).unwrap();

    world.edit("a/large", "content");
    sleep(SOON).await;
    let error = world.automatic().await.unwrap().error.unwrap();
    assert_eq!(error.code, "path-blocked");

    let [old, new] = ["my-project/a", "my-project/b"].map(|path| world.network.path(path));
    fs::rename(old, new).unwrap();
    world
        .network
        .watchers
        .report_change("a", ChangeKind::Removed);
    world
        .network
        .watchers
        .report_change("b", ChangeKind::NewDirectory);

    sleep(SOON).await;
    assert_eq!(world.automatic().await.unwrap().error, None);
    assert_eq!(world.on("devbox", "b/large").as_deref(), Some("content"));
}

/// Once a large file fails, at its start or later, edits to other files do not resend it until its retry
/// delay elapses.
#[tokio::test(start_paused = true)]
async fn that_failed_are_not_tried_again_for_a_change_of_another_file() {
    thread_local! {
        /// Counts of `StartFile` requests and `Apply` requests received by the fake server.
        static COUNTS: RefCell<[usize; 2]> = const { RefCell::new([0; 2]) };
        static FAILS_LATER: RefCell<bool> = const { RefCell::new(false) };
    }

    for fails_later in [false, true] {
        let world = World::watched(&["devbox"]).await;
        COUNTS.take();
        FAILS_LATER.set(fails_later);

        let answer = |request: &Request| {
            let failed = match request {
                Request::CompareIndex { .. } => {
                    let path = "file".to_owned().try_into().unwrap();
                    let old_content = crate::sync::index::ContentId::of(b"old");
                    let old_entry = crate::sync::index::Entry::file(old_content);
                    return vec![Reply::IndexPart(vec![(path, old_entry)]), Reply::IndexEnd];
                }
                Request::ListBlocks { .. } => return vec![Reply::Blocks(None)],
                Request::Apply { .. } => {
                    COUNTS.with_borrow_mut(|counts| counts[1] += 1);
                    Vec::new()
                }
                Request::StartFile { path, .. } => {
                    COUNTS.with_borrow_mut(|counts| counts[0] += 1);
                    if FAILS_LATER.with_borrow(|fails_later| *fails_later) {
                        Vec::new()
                    } else {
                        vec![FailedPath {
                            path: path.clone(),
                            reason: FailureReason::DiskFull(Failure("full".to_owned())),
                        }]
                    }
                }
                Request::FileData { .. } if FAILS_LATER.with_borrow(|fails_later| *fails_later) => {
                    vec![FailedPath {
                        path: "large".to_owned().try_into().unwrap(),
                        reason: FailureReason::DiskFull(Failure("full".to_owned())),
                    }]
                }
                _ => Vec::new(),
            };

            vec![Reply::Changed {
                failed,
                overwritten: Vec::new(),
            }]
        };

        world.network.set("devbox", Condition::Answers(answer));
        world.network.cut("devbox").await;

        fs::write(world.network.path("my-project/large"), noise(1, LARGE)).unwrap();
        world.edit("file", "new");
        sleep(SOON).await;

        let [start_count, apply_count] = COUNTS.with_borrow(|counts| *counts);
        assert_eq!(start_count, 1);
        let code = "server-disk-full";
        assert_eq!(world.automatic().await.unwrap().error.unwrap().code, code);

        for number in 0..3 {
            world.edit("file", &format!("content {number}"));
            sleep(SOON).await;
        }

        let [start_count, apply_count_now] = COUNTS.with_borrow(|counts| *counts);
        assert_eq!(start_count, 1, "it fails later: {fails_later}");
        assert!(apply_count_now >= apply_count + 3);
        assert_eq!(world.automatic().await.unwrap().error.unwrap().code, code);

        sleep(schedule::FIRST_RETRY).await;
        assert_eq!(COUNTS.with_borrow(|counts| counts[0]), 2);

        // Retry intervals back off up to `LAST_RETRY`.
        sleep(HOUR).await;
        let count = COUNTS.with_borrow(|counts| counts[0]);
        assert!((14..=17).contains(&count), "{count} attempts in an hour");

        world.network.set("devbox", Condition::Up);
        world.network.cut("devbox").await;
        sleep(schedule::LAST_RETRY + SOON).await;

        let copy = world.network.path("devbox/my-project/large");
        assert!(fs::read(copy).unwrap() == noise(1, LARGE));
        assert_eq!(world.automatic().await.unwrap().error, None);
    }
}

/// Smaller files still copy when the disk has room for them, even while a large file exceeds the in-flight
/// window and fails.
#[tokio::test(start_paused = true)]
async fn that_failed_do_not_hold_up_smaller_ones() {
    let world = World::watched(&["devbox"]).await;
    world.network.set_room("devbox", Some(LARGE as u64 / 2));
    fs::write(
        world.network.path("my-project/large"),
        noise(1, LARGER_THAN_THE_LIMIT),
    )
    .unwrap();

    world.edit("small", "content");
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "small").as_deref(), Some("content"));

    sleep(HOUR).await;
    world.edit("small", "new");
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "small").as_deref(), Some("new"));

    let error = world.automatic().await.unwrap().error.unwrap();
    assert_eq!(error.code, "server-disk-full");

    let flushed = world.flush().await;
    assert_eq!(flushed.error.unwrap().code, "server-disk-full");

    world.network.set_room("devbox", None);
    sleep(schedule::LAST_RETRY + SOON).await;

    let copy = world.network.path("devbox/my-project/large");
    assert!(fs::read(copy).unwrap() == noise(1, LARGER_THAN_THE_LIMIT));
}

/// Registers a test hook that mutates `file` whenever the client hits a test moment while reading it.
fn while_it_is_read(
    world: &World,
    file: &str,
    change: impl Fn(Moment, &Path) + Send + std::marker::Sync + 'static,
) {
    let root = world.network.path("my-project");
    let known = LocalDirectory::find(&root).unwrap();
    let path = root.join(file);

    let action = move |moment| change(moment, &path);
    test_moments::set(known.path(), Some(Arc::new(action)));
}

/// A continuously growing file (such as a log) copies up to the scanned length, and subsequent flushes send
/// the appended bytes.
#[tokio::test(start_paused = true)]
async fn that_grow_all_the_time_arrive() {
    let world = World::watched(&["devbox"]).await;
    let log = world.network.path("my-project/log");
    fs::write(&log, noise(1, 3 * LARGE)).unwrap();

    while_it_is_read(&world, "log", |_, log| {
        let mut log = fs::File::options().append(true).open(log).unwrap();
        log.write_all(b"one more line\n").unwrap();
    });

    let before = world.automatic().await.unwrap().sent_bytes;
    let watchers = &world.network.watchers;
    let mut size = 0;
    for _ in 0..5 {
        watchers.report_change("log", ChangeKind::Modified);
        sleep(SOON).await;
        assert_eq!(world.automatic().await.unwrap().error, None);

        let copy = fs::read(world.network.path("devbox/my-project/log")).unwrap();
        assert!(copy.len() >= 3 * LARGE && fs::read(&log).unwrap().starts_with(&copy));
        assert!(copy.len() > size, "nothing new was copied");
        size = copy.len();
    }

    let known = LocalDirectory::find(&world.network.path("my-project")).unwrap();
    test_moments::set(known.path(), None);

    let sent = world.automatic().await.unwrap().sent_bytes - before;
    assert!(sent < 4 * LARGE as u64, "{sent} bytes");
}

/// A large file rewritten mid-transfer is postponed so repeated edits to other files do not keep resending
/// it.
#[tokio::test(start_paused = true)]
async fn that_are_rewritten_all_the_time_are_sent_less_and_less_often() {
    let world = World::watched(&["devbox"]).await;
    let file = world.network.path("my-project/database");
    fs::write(&file, noise(1, 3 * LARGE)).unwrap();

    let count = AtomicU64::new(0);
    while_it_is_read(&world, "database", move |moment, file| {
        if moment != Moment::Between {
            return;
        }

        // Rewrite the last eight bytes on every tenth `Moment::Between`.
        let number = count.fetch_add(1, Ordering::Relaxed);
        if number % 10 == 9 {
            let mut file = fs::File::options().write(true).open(file).unwrap();
            file.seek(SeekFrom::End(-8)).unwrap();
            file.write_all(&number.to_le_bytes()).unwrap();
        }
    });

    let before = world.automatic().await.unwrap().sent_bytes;
    let watchers = &world.network.watchers;
    watchers.report_change("database", ChangeKind::Modified);

    // Postponement suppresses retries while edits to `other` flush.
    for number in 0..4 {
        world.edit("other", &number.to_string());
        sleep(SOON).await;
        let error = world.automatic().await.unwrap().error.unwrap();
        assert_eq!(error.code, "file-changing");
        assert_eq!(world.on("devbox", "other"), Some(number.to_string()));
    }

    let sent = world.automatic().await.unwrap().sent_bytes - before;
    assert!(
        (LARGE as u64..4 * LARGE as u64).contains(&sent),
        "{sent} bytes"
    );

    let known = LocalDirectory::find(&world.network.path("my-project")).unwrap();
    test_moments::set(known.path(), None);
    sleep(HOUR).await;
    assert_eq!(world.automatic().await.unwrap().error, None);

    let copy = fs::read(world.network.path("devbox/my-project/database")).unwrap();
    assert!(copy == fs::read(&file).unwrap());
}
