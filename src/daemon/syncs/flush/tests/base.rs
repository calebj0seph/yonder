//! Tests of the first flush of a sync that has a base.

use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::SystemTime,
};

use super::*;
use crate::{
    daemon::{
        syncs::watch::LAST_RETRY,
        watcher::{Notice, WatchError},
    },
    ipc::sync::NewSync,
    sync::chunks::tests::noise,
};

const COUNT: usize = 40;
const SIZE: usize = 10_000;

/// A flushed `my-project` sync alongside a `my-feature` directory with the same incompressible files,
/// including one large file.
struct Place {
    network: Network,
    syncs: Arc<Syncs>,
}

impl Place {
    async fn new(servers: &[&str]) -> Self {
        let network = network(servers);
        for directory in ["my-project", "my-feature"] {
            fs::create_dir_all(network.path(directory).join("src")).unwrap();
            for number in 0..COUNT {
                let file = network.path(directory).join(format!("src/{number}"));
                fs::write(file, noise(number as u64, SIZE)).unwrap();
            }

            let large = network.path(directory).join("large");
            fs::write(large, noise(1000, 200_000)).unwrap();
        }

        let syncs = network.syncs();
        create(&network, &syncs, "my-project", servers)
            .await
            .unwrap();

        for copy in flush_all(&syncs).await {
            expect_success(&copy);
        }

        Self { network, syncs }
    }

    async fn create(&self, servers: &[&str], base: &str, is_watched: bool) -> Result<(), CliError> {
        let servers = servers.iter().map(|one| server(one)).collect();
        let directory = self.network.path("my-feature");

        self.syncs
            .create(NewSync {
                name: name("my-feature"),
                directory,
                servers,
                is_watched,
                keeps_remote: false,
                base: Some(name(base)),
                skipped: None,
            })
            .await
            .map(drop)
    }

    /// Creates `my-feature` from `my-project` without a watch.
    async fn create_feature(&self) {
        self.create(&["devbox"], "my-project", false).await.unwrap();
    }

    /// Flushes `my-feature` to `devbox`, checks the copy matches, and returns the bytes transferred.
    async fn send(&self) -> u64 {
        let before = self.network.transferred("devbox");
        expect_success(&flush_named(&self.syncs, "my-feature").await);
        self.expect_equal("devbox");
        self.network.transferred("devbox") - before
    }

    #[track_caller]
    fn expect_equal(&self, server: &str) {
        let ours = self.network.path("my-feature");
        let theirs = self.network.path(server).join("my-feature");

        let names = (0..COUNT)
            .map(|number| format!("src/{number}"))
            .chain(["large".to_owned()]);
        for name in names {
            let is_equal = fs::read(ours.join(&name)).ok() == fs::read(theirs.join(&name)).ok();
            assert!(is_equal, "{name}");
        }
    }

    fn has_base(&self, sync: &str) -> bool {
        let text = fs::read_to_string(self.network.path("client/syncs.json")).unwrap();
        let registry: serde_json::Value = serde_json::from_str(&text).unwrap();
        registry["syncs"][sync]["base"] != serde_json::json!({})
    }
}

/// Upper bound on protocol overhead alone: messages describing all files stay below this, while sending even
/// one file's content exceeds it.
const FEW: u64 = SIZE as u64;

#[tokio::test]
async fn sends_only_the_files_that_differ() {
    let place = Place::new(&["devbox"]).await;

    let new = noise(2000, 150_000);
    fs::write(place.network.path("my-feature/src/3"), &new).unwrap();
    fs::remove_file(place.network.path("my-feature/src/4")).unwrap();

    place.create_feature().await;
    let sent = place.send().await;
    assert!((150_000..150_000 + FEW).contains(&sent), "{sent}");

    // The next flush does not ask the server for files from the base again.
    assert!(!place.has_base("my-feature"));
}

/// The base round does not count towards the three-round limit, so the flush runs a fourth round.
#[tokio::test]
async fn does_not_count_as_one_of_the_attempts() {
    static ROUNDS: AtomicUsize = AtomicUsize::new(0);

    let place = Place::new(&["devbox"]).await;
    place.create_feature().await;

    let answer = |request: &Request| match request {
        Request::Apply { base, .. } => {
            let round = ROUNDS.load(Ordering::Relaxed);
            assert_eq!(base.is_some(), round == 1);
            vec![Reply::Changed {
                failed: Vec::new(),
                overwritten: Vec::new(),
            }]
        }
        Request::CompareIndex { .. } => {
            ROUNDS.fetch_add(1, Ordering::Relaxed);
            vec![Reply::IndexEnd]
        }
        _ => vec![Reply::Changed {
            failed: Vec::new(),
            overwritten: Vec::new(),
        }],
    };

    place.network.cut("devbox").await;
    place.network.set("devbox", Condition::Answers(answer));

    assert!(!flush_named(&place.syncs, "my-feature").await.up_to_date);
    // The first comparison comes before anything is sent.
    assert_eq!(ROUNDS.load(Ordering::Relaxed), 1 + 4);
}

#[tokio::test(start_paused = true)]
async fn goes_on_with_the_base_after_a_lost_connection_and_a_restart() {
    let mut place = Place::new(&["devbox"]).await;
    place.create_feature().await;

    // The daemon connects three times for a flush.
    place.network.cut("devbox").await;
    place.network.cut_after("devbox", &[600, 600, 600]);

    let copy = flush_named(&place.syncs, "my-feature").await;
    expect_failure(
        &copy,
        "server-connection-lost",
        4,
        "Run the same command again",
    );
    assert!(place.has_base("my-feature"));

    place.syncs = place.network.syncs();
    let sent = place.send().await;
    assert!(sent < FEW, "{sent}");
}

/// A command interrupts the automatic flush, and the next flush must not send files the base already has.
#[tokio::test(start_paused = true)]
async fn goes_on_with_the_base_after_an_interruption() {
    let place = Place::new(&["devbox"]).await;
    let before = place.network.transferred("devbox");

    // Interrupt at the initial comparison, before any files are sent.
    let is_meant = |request: &Request| matches!(request, Request::CompareIndex { .. });
    let (stop, stopped) = tokio::sync::oneshot::channel();
    place.network.set_delay("devbox", Duration::from_secs(1));
    let runtime = tokio::runtime::Handle::current();
    let syncs = Arc::clone(&place.syncs);
    place.network.before("devbox", is_meant, move || {
        runtime.spawn(async move {
            syncs.stop(&name("my-feature")).await.unwrap();
            let _ = stop.send(());
        });
    });

    place.create(&["devbox"], "my-project", true).await.unwrap();
    stopped.await.unwrap();

    place
        .syncs
        .start(&name("my-feature"), true, None)
        .await
        .unwrap();
    sleep(Duration::from_secs(30)).await;

    place.expect_equal("devbox");
    let sent = place.network.transferred("devbox") - before;
    assert!(sent < FEW, "{sent}");
}

#[tokio::test(start_paused = true)]
async fn sends_every_file_when_the_base_was_deleted_after_the_creation() {
    let place = Place::new(&["devbox"]).await;
    place.create_feature().await;

    place
        .syncs
        .delete(name("my-project"), false, true)
        .await
        .unwrap();

    assert!(place.send().await > (COUNT * SIZE) as u64);
    assert!(!place.has_base("my-feature"));
}

/// The files that did not fit are copied from the base once disk space is available again.
#[tokio::test]
async fn goes_on_with_the_base_after_a_full_disk() {
    let place = Place::new(&["devbox"]).await;
    place.create_feature().await;

    place.network.set_room("devbox", Some(SIZE as u64 / 2));
    let copy = flush_named(&place.syncs, "my-feature").await;
    expect_failure(&copy, "server-disk-full", 6, "");

    place.network.set_room("devbox", None);
    let sent = place.send().await;
    assert!(sent < FEW, "{sent}");
}

/// An automatic flush postpones files the server refused, but files missing from the base are not treated as
/// refused and are sent in the same flush.
#[tokio::test(start_paused = true)]
async fn sends_what_the_base_lacks_in_the_same_automatic_flush() {
    let place = Place::new(&["devbox"]).await;

    for (path, seed) in [("src/3", 2000), ("large", 2001)] {
        let file = place.network.path("my-feature").join(path);
        fs::write(file, noise(seed, 200_000)).unwrap();
    }

    place.create(&["devbox"], "my-project", true).await.unwrap();
    sleep(Duration::from_secs(5)).await;
    place.expect_equal("devbox");

    let sync = key(&place.syncs, "my-feature").await.unwrap();
    let copy = place.syncs.turns.of(&sync.id).copy(&server("devbox"));
    let automatic = copy.automatic.lock().unwrap().report().unwrap();
    assert_eq!((automatic.error, automatic.flush_count), (None, 1));
    assert_eq!(automatic.sent_files, 2);
    assert!(copy.postponed.lock().unwrap().until().is_none());
}

/// Another program can lock a file temporarily so Yonder cannot read it.
#[tokio::test]
async fn goes_on_with_the_base_after_a_file_could_not_be_read() {
    let place = Place::new(&["devbox"]).await;
    place.create_feature().await;

    let Some(locked) = Locked::new(&place.network.path("my-feature"), "large".as_ref()) else {
        // `root` can read everything.
        return;
    };

    let copy = flush_named(&place.syncs, "my-feature").await;
    drop(locked);
    expect_failure(&copy, "file-unreadable", 6, "close any program");

    let sent = place.send().await;
    assert!(sent < FEW, "{sent}");
    assert!(!place.has_base("my-feature"));
}

#[tokio::test]
async fn goes_on_with_the_base_after_something_was_in_the_way() {
    let place = Place::new(&["devbox"]).await;
    place.create_feature().await;

    let in_the_way = place.network.path("devbox/my-feature/large");
    fs::write(&in_the_way, "someone's").unwrap();
    let copy = flush_named(&place.syncs, "my-feature").await;
    expect_failure(&copy, "path-blocked", 6, "Move whatever is in the way");

    fs::remove_file(in_the_way).unwrap();
    let sent = place.send().await;
    assert!(sent < FEW, "{sent}");
    assert!(!place.has_base("my-feature"));
}

/// Only a command undoes a server-side edit, such as one from a build. The base is still active here because
/// the first flush could not place `large`.
#[tokio::test(start_paused = true)]
async fn an_automatic_flush_leaves_edits_on_the_server_alone() {
    for restarts in [false, true] {
        let mut place = Place::new(&["devbox"]).await;
        place.create(&["devbox"], "my-project", true).await.unwrap();

        let theirs = place.network.path("devbox/my-feature");
        fs::write(theirs.join("large"), "someone's").unwrap();
        sleep(LAST_RETRY).await;
        assert!(place.has_base("my-feature"));

        fs::write(theirs.join("src/1"), "theirs").unwrap();
        fs::write(place.network.path("my-feature/src/2"), "ours").unwrap();

        if restarts {
            place.syncs = place.network.syncs();
            place
                .syncs
                .start(&name("my-feature"), true, None)
                .await
                .unwrap();
        } else {
            let watchers = &place.network.watchers;
            watchers.report_in("my-feature", || Notice::Lost);
        }

        sleep(LAST_RETRY).await;
        assert_eq!(fs::read(theirs.join("src/2")).unwrap(), b"ours");
        let edited = fs::read(theirs.join("src/1")).unwrap();
        assert_eq!(edited, b"theirs", "restarts: {restarts}");
    }
}

/// Yonder never copies a socket, and `yonder exec` still runs programs.
#[cfg(unix)]
#[tokio::test]
async fn ends_the_base_although_the_scan_leaves_something_out() {
    let place = Place::new(&["devbox"]).await;
    let socket = place.network.path("my-feature/socket");
    let _socket = std::os::unix::net::UnixListener::bind(socket).unwrap();

    place.create_feature().await;
    place.send().await;
    assert!(!place.has_base("my-feature"));
}

/// The server already has every file, and `yonder exec` runs programs.
#[cfg(windows)]
#[tokio::test]
async fn ends_the_base_although_executable_bits_are_unclear() {
    let place = Place::new(&["devbox"]).await;

    let feature = place.network.path("my-feature");
    crate::test_git::run(&feature, &["init", "--quiet"]);
    crate::test_git::run(&feature, &["add", "large"]);
    crate::test_git::run(&feature, &["update-index", "--split-index"]);
    fs::write(feature.join(".yonderignore"), ".git\n").unwrap();

    place.create_feature().await;
    let copy = flush_named(&place.syncs, "my-feature").await;
    expect_failure(&copy, "executable-bits-unclear", 6, "");
    assert!(!place.has_base("my-feature"));
}

/// Files that did not fit are postponed before the next automatic flush retries them, and that retry must
/// still copy them from the base rather than sending them.
#[tokio::test(start_paused = true)]
async fn automatic_flushes_go_on_with_the_base_after_a_full_disk() {
    let place = Place::new(&["devbox"]).await;
    let before = place.network.transferred("devbox");

    place.network.set_room("devbox", Some(SIZE as u64 / 2));
    place.create(&["devbox"], "my-project", true).await.unwrap();
    sleep(Duration::from_secs(60)).await;
    assert!(!place.network.path("devbox/my-feature/large").exists());

    place.network.set_room("devbox", None);
    sleep(2 * LAST_RETRY).await;
    place.expect_equal("devbox");
    let sent = place.network.transferred("devbox") - before;
    // Most of these bytes are pings. Sending even one file would still exceed the limit.
    assert!(sent < 3 * FEW, "{sent}");
}

/// The base has forgotten `large`, yet still has the file on disk.
#[tokio::test]
async fn patterns_of_each_side_count_only_there() {
    let place = Place::new(&["devbox"]).await;
    let path = |path: &str| place.network.path(path);

    fs::write(path("my-project/.yonderignore"), "large\n").unwrap();
    expect_success(&flush_all(&place.syncs).await[0]);

    fs::write(path("my-feature/.yonderignore"), "src/7\n").unwrap();
    place.create_feature().await;

    let before = place.network.transferred("devbox");
    expect_success(&flush_named(&place.syncs, "my-feature").await);
    let sent = place.network.transferred("devbox") - before;
    assert!(sent < FEW, "{sent}");
    assert!(path("devbox/my-feature/large").exists());
    assert!(!path("devbox/my-feature/src/7").exists());
}

#[tokio::test]
async fn uses_the_base_on_each_server_until_that_has_every_file() {
    let place = Place::new(&["buildbox", "devbox"]).await;
    place
        .create(&["buildbox", "devbox"], "my-project", false)
        .await
        .unwrap();

    let before = place.network.transferred("buildbox");
    let only_devbox = BTreeSet::from([server("devbox")]);
    let flushed = place
        .syncs
        .flush(named(&["my-feature"]), only_devbox, None)
        .await
        .unwrap();
    expect_success(&flushed.syncs[0].servers[0]);
    assert!(place.has_base("my-feature"));

    // A file copied from the base inherits the base file's modification time.
    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1);
    for root in ["buildbox", "devbox"] {
        let path = place.network.path(root).join("my-project/late");
        fs::write(&path, "late").unwrap();
        let file = fs::File::options().write(true).open(path).unwrap();
        file.set_modified(old).unwrap();
    }

    fs::write(place.network.path("my-feature/late"), "late").unwrap();

    let flushed = place
        .syncs
        .flush(named(&["my-feature"]), BTreeSet::new(), None)
        .await
        .unwrap();
    for copy in &flushed.syncs[0].servers {
        expect_success(copy);
    }

    let is_from_base = ["buildbox", "devbox"].map(|root| {
        let late = place.network.path(root).join("my-feature/late");
        fs::metadata(late).unwrap().modified().unwrap() == old
    });
    assert_eq!(is_from_base, [true, false]);

    place.expect_equal("buildbox");
    let sent = place.network.transferred("buildbox") - before;
    assert!(sent < FEW, "{sent}");
    assert!(!place.has_base("my-feature"));
}

mod creation {
    use super::*;

    #[tokio::test]
    async fn refuses_a_base_that_does_not_fit() {
        let place = Place::new(&["devbox"]).await;
        for (base, code) in [("missing", "sync-not-found"), ("my-feature", "usage")] {
            expect_error(place.create(&["devbox"], base, false).await, code);
        }

        let registry = place.syncs.registry.lock().await;
        assert_eq!(registry.syncs().len(), 1);
    }

    /// The base is already being removed before Yonder notices, before the servers know and after a restart,
    /// so allowing creation to proceed would depend on timing.
    #[tokio::test(start_paused = true)]
    async fn refuses_a_base_whose_directory_was_deleted() {
        let mut place = Place::new(&["devbox"]).await;
        place
            .syncs
            .start(&name("my-project"), true, None)
            .await
            .unwrap();
        fs::remove_dir_all(place.network.path("my-project")).unwrap();

        for moment in 0..3 {
            let created = place.create(&["devbox"], "my-project", false).await;
            let error = expect_error(created, "sync-not-found");
            let hint = error.hint.unwrap();
            assert!(hint.contains("leave out `--base`"), "{moment}: {hint}");

            match moment {
                0 => {
                    let watchers = &place.network.watchers;
                    watchers.report_in("my-project", || Notice::Ended(WatchError::RootGone));
                    sleep(LAST_RETRY).await;
                }
                _ => place.syncs = place.network.syncs(),
            }
        }
    }

    /// Another command can delete the base after the check.
    #[tokio::test(start_paused = true)]
    async fn succeeds_when_the_base_is_deleted_meanwhile() {
        let place = Place::new(&["devbox"]).await;

        let syncs = Arc::clone(&place.syncs);
        let runtime = tokio::runtime::Handle::current();
        let (done, deleted) = tokio::sync::oneshot::channel();
        let is_meant = |request: &Request| matches!(request, Request::CreateSync(_));
        place.network.before("devbox", is_meant, move || {
            runtime.spawn(async move {
                let deletion = syncs.delete(name("my-project"), false, true).await;
                let _ = done.send(deletion);
            });
        });

        place.create_feature().await;
        deleted.await.unwrap().unwrap();
        assert!(place.send().await > (COUNT * SIZE) as u64);
    }

    /// The registry lists the base on both servers even though one server refused to create it.
    #[tokio::test]
    async fn refuses_a_base_that_a_server_never_created() {
        let network = network(&["buildbox", "devbox"]);
        fs::create_dir(network.path("my-feature")).unwrap();
        fs::create_dir(network.path("buildbox/my-project")).unwrap();
        let syncs = network.syncs();

        let servers = ["buildbox", "devbox"];
        let base_result = create(&network, &syncs, "my-project", &servers).await;
        expect_error(base_result, "server-directory-exists");

        let place = Place { network, syncs };
        let created = place.create(&servers, "my-project", false).await;
        let error = expect_error(created, "base-not-on-server");
        assert!(error.message.contains("not on buildbox,"), "{error:?}");
        let hint = error.hint.unwrap();
        assert!(hint.contains("leave out `--base`"), "{hint}");

        assert!(!place.network.path("devbox/my-feature").exists());
        assert_eq!(place.syncs.registry.lock().await.syncs().len(), 1);
    }

    /// Repeating `create` keeps the sync's existing base, so a different, missing base does not fail.
    #[tokio::test]
    async fn does_not_look_at_another_base_when_it_is_repeated() {
        let place = Place::new(&["devbox"]).await;
        place.create_feature().await;

        place.create(&["devbox"], "missing", false).await.unwrap();
        assert!(place.has_base("my-feature"));
    }

    /// Programs may have created something from the files since the first flush, and files copied from the
    /// base carry old modification times.
    #[tokio::test]
    async fn does_not_bring_the_base_back_when_it_is_repeated() {
        let place = Place::new(&["devbox"]).await;

        for _ in 0..2 {
            place.create_feature().await;
            assert!(place.has_base("my-feature"));
        }

        place.send().await;
        place.create_feature().await;
        assert!(!place.has_base("my-feature"));
    }
}
