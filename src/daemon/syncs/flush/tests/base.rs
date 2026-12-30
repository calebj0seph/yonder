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
    sync::chunks::tests::noise,
};

const COUNT: usize = 40;
const SIZE: usize = 10_000;

/// The sync `my-project`, which has been flushed, and the directory `my-feature` with the same files. One of
/// them is large, and they do not compress.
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
        let created = self.syncs.create(
            name("my-feature"),
            directory,
            servers,
            is_watched,
            Some(name(base)),
            None,
        );
        created.await.map(drop)
    }

    /// Creates `my-feature` from `my-project` without a watch.
    async fn create_feature(&self) {
        let created = self.create(&["devbox"], "my-project", false).await;
        created.unwrap();
    }

    /// Flushes `my-feature`, and returns how many bytes that sent.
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
        let names = (0..COUNT).map(|number| format!("src/{number}"));
        for name in names.chain(["large".to_owned()]) {
            let is_equal = fs::read(ours.join(&name)).ok() == fs::read(theirs.join(&name)).ok();
            assert!(is_equal, "{name}");
        }
    }

    fn has_base(&self, sync: &str) -> bool {
        let registry = fs::read_to_string(self.network.path("client/syncs.json")).unwrap();
        let registry: serde_json::Value = serde_json::from_str(&registry).unwrap();
        registry["syncs"][sync]["base"] != serde_json::json!({})
    }
}

/// The messages about all files take less than this, and the content of one more file goes beyond it.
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
    // The next flush does not ask for the files of the base again.
    assert!(!place.has_base("my-feature"));
}

/// The fourth round is the last one that a flush without a base would not have.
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

/// A command interrupts it, and the next flush must not send what the base has.
#[tokio::test(start_paused = true)]
async fn goes_on_with_the_base_after_an_interruption() {
    let place = Place::new(&["devbox"]).await;
    let before = place.network.transferred("devbox");
    let syncs = Arc::clone(&place.syncs);
    // The files are not on their way yet.
    let is_meant = |request: &Request| matches!(request, Request::CompareIndex { .. });
    let (stop, stopped) = tokio::sync::oneshot::channel();
    place.network.set_delay("devbox", Duration::from_secs(1));
    let runtime = tokio::runtime::Handle::current();
    place.network.before("devbox", is_meant, move || {
        runtime.spawn(async move {
            syncs.stop(&name("my-feature")).await.unwrap();
            let _ = stop.send(());
        });
    });
    let created = place.create(&["devbox"], "my-project", true).await;
    created.unwrap();
    stopped.await.unwrap();
    let started = place.syncs.start(&name("my-feature"), true).await;
    started.unwrap();
    sleep(Duration::from_secs(30)).await;
    place.expect_equal("devbox");
    let sent = place.network.transferred("devbox") - before;
    assert!(sent < FEW, "{sent}");
}

#[tokio::test(start_paused = true)]
async fn sends_every_file_when_the_base_was_deleted_after_the_creation() {
    let place = Place::new(&["devbox"]).await;
    place.create_feature().await;
    let deleted = place.syncs.delete(name("my-project"), false, true).await;
    deleted.unwrap();
    assert!(place.send().await > (COUNT * SIZE) as u64);
    assert!(!place.has_base("my-feature"));
}

/// The files that did not fit come from the base when there is space again.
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

/// An automatic flush leaves out for a while what the server refused. The files that the base lacks are no
/// such files, and go in the same flush.
#[tokio::test(start_paused = true)]
async fn sends_what_the_base_lacks_in_the_same_automatic_flush() {
    let place = Place::new(&["devbox"]).await;
    for (path, seed) in [("src/3", 2000), ("large", 2001)] {
        let file = place.network.path("my-feature").join(path);
        fs::write(file, noise(seed, 200_000)).unwrap();
    }
    let created = place.create(&["devbox"], "my-project", true).await;
    created.unwrap();
    sleep(Duration::from_secs(5)).await;
    place.expect_equal("devbox");
    let sync = key(&place.syncs, "my-feature").await.unwrap();
    let copy = place.syncs.turns.of(&sync.id).copy(&server("devbox"));
    let automatic = copy.automatic.lock().unwrap().report().unwrap();
    assert_eq!((automatic.error, automatic.flush_count), (None, 1));
    assert_eq!(automatic.sent_files, 2);
    assert!(copy.postponed.lock().unwrap().until().is_none());
}

/// Another program can keep a file for itself for a while.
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
    expect_failure(&copy, "file-unreadable", 6, "Close the program");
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
    expect_failure(&copy, "path-blocked", 6, "Move what is in the way");
    fs::remove_file(in_the_way).unwrap();
    let sent = place.send().await;
    assert!(sent < FEW, "{sent}");
    assert!(!place.has_base("my-feature"));
}

/// Only a command undoes an edit, for example one of a build. The base still counts, because the first flush could
/// not put `large` into its place.
#[tokio::test(start_paused = true)]
async fn an_automatic_flush_leaves_edits_on_the_server_alone() {
    for restarts in [false, true] {
        let mut place = Place::new(&["devbox"]).await;
        let created = place.create(&["devbox"], "my-project", true).await;
        created.unwrap();
        let theirs = place.network.path("devbox/my-feature");
        fs::write(theirs.join("large"), "someone's").unwrap();
        sleep(LAST_RETRY).await;
        assert!(place.has_base("my-feature"));

        fs::write(theirs.join("src/1"), "theirs").unwrap();
        fs::write(place.network.path("my-feature/src/2"), "ours").unwrap();
        if restarts {
            place.syncs = place.network.syncs();
            let started = place.syncs.start(&name("my-feature"), true).await;
            started.unwrap();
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

/// Yonder never copies a socket, and `yonder exec` runs programs all the same.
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

/// The server has every file then, and `yonder exec` runs programs.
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

/// They wait a while before the next automatic flush tries them, which must not send them either.
#[tokio::test(start_paused = true)]
async fn automatic_flushes_go_on_with_the_base_after_a_full_disk() {
    let place = Place::new(&["devbox"]).await;
    let before = place.network.transferred("devbox");
    place.network.set_room("devbox", Some(SIZE as u64 / 2));
    let created = place.create(&["devbox"], "my-project", true).await;
    created.unwrap();
    sleep(Duration::from_secs(60)).await;
    assert!(!place.network.path("devbox/my-feature/large").exists());
    place.network.set_room("devbox", None);
    sleep(2 * LAST_RETRY).await;
    place.expect_equal("devbox");
    let sent = place.network.transferred("devbox") - before;
    assert!(sent < 2 * FEW, "{sent}");
}

/// The base has forgotten the file, and still has it.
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
    let base = place.create(&["buildbox", "devbox"], "my-project", false);
    base.await.unwrap();
    let before = place.network.transferred("buildbox");
    let only = BTreeSet::from([server("devbox")]);
    let flushed = place.syncs.flush(named(&["my-feature"]), only, None).await;
    expect_success(&flushed.unwrap().syncs[0].servers[0]);
    assert!(place.has_base("my-feature"));

    // A file from the base would have its time.
    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1);
    for root in ["buildbox", "devbox"] {
        let path = place.network.path(root).join("my-project/late");
        fs::write(&path, "late").unwrap();
        let file = fs::File::options().write(true).open(path);
        file.unwrap().set_modified(old).unwrap();
    }
    fs::write(place.network.path("my-feature/late"), "late").unwrap();
    let flushed = place
        .syncs
        .flush(named(&["my-feature"]), BTreeSet::new(), None);
    for copy in &flushed.await.unwrap().syncs[0].servers {
        expect_success(copy);
    }
    let is_from_base = ["buildbox", "devbox"].map(|root| {
        let late = fs::metadata(place.network.path(root).join("my-feature/late"));
        late.unwrap().modified().unwrap() == old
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

    /// It is on the way out before Yonder notices that, before the servers know it and after a restart. A
    /// creation that went on would depend on the moment.
    #[tokio::test(start_paused = true)]
    async fn refuses_a_base_whose_directory_was_deleted() {
        let mut place = Place::new(&["devbox"]).await;
        let started = place.syncs.start(&name("my-project"), true).await;
        started.unwrap();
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
        let (syncs, runtime) = (Arc::clone(&place.syncs), tokio::runtime::Handle::current());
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

    /// The registry has the base on both servers, although one of them has refused it.
    #[tokio::test]
    async fn refuses_a_base_that_a_server_never_created() {
        let network = network(&["buildbox", "devbox"]);
        fs::create_dir(network.path("my-feature")).unwrap();
        fs::create_dir(network.path("buildbox/my-project")).unwrap();
        let syncs = network.syncs();
        let servers = ["buildbox", "devbox"];
        let base = create(&network, &syncs, "my-project", &servers).await;
        expect_error(base, "server-directory-exists");
        let place = Place { network, syncs };
        let created = place.create(&servers, "my-project", false).await;
        let error = expect_error(created, "base-not-on-server");
        assert!(error.message.contains("not on buildbox,"), "{error:?}");
        let hint = error.hint.unwrap();
        assert!(hint.contains("leave out `--base`"), "{hint}");
        assert!(!place.network.path("devbox/my-feature").exists());
        assert_eq!(place.syncs.registry.lock().await.syncs().len(), 1);
    }

    /// The sync keeps the base that it has, so another one that is missing is no reason to fail.
    #[tokio::test]
    async fn does_not_look_at_another_base_when_it_is_repeated() {
        let place = Place::new(&["devbox"]).await;
        place.create_feature().await;
        let again = place.create(&["devbox"], "missing", false).await;
        again.unwrap();
        assert!(place.has_base("my-feature"));
    }

    /// Programs can have made something from the files since then, and files from the base have an old time.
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
