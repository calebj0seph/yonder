use std::{collections::BTreeSet, fs, time::Duration};

use tokio::time::{Instant, sleep};

use super::*;
use crate::{
    config::ServerName,
    daemon::{
        fake::{Condition, Network},
        syncs::tests::{expect_error, key, name, network, replace_directory},
        watcher::{ChangeKind, Notice, watch_with_notify},
    },
    ipc::{
        flush::FlushedCopy,
        sync::{AutomaticFlushes, Creation, FlushedSyncs, NewSync, State, SyncReport},
    },
    protocol::{
        content::Compressed,
        message::{MAX_UNANSWERED, Request},
    },
    sync::scan::Reads,
};

mod a_deleted_directory;
mod a_full_disk;
mod a_missing_ignore_file;
mod a_replaced_sync;
mod changed_servers;
mod connection;
mod convergence;
#[cfg(any(windows, has_server))]
mod executable_bits;
mod large_files;
mod the_regular_check;

/// Longer than the pause before a flush and the rest after a quick flush.
const SOON: Duration = Duration::from_secs(3);
const HOUR: Duration = Duration::from_secs(60 * 60);

/// A client whose directory `my-project` has the file `file`.
struct World {
    network: Network,
    syncs: Arc<Syncs>,
}

impl World {
    fn new(servers: &[&str]) -> Self {
        let network = network(servers);
        fs::write(network.path("my-project/file"), "content").unwrap();
        let syncs = network.syncs();
        Self { network, syncs }
    }

    /// Creates a watched sync and waits until its initial files are copied to `servers`.
    async fn watched(servers: &[&str]) -> Self {
        let world = Self::new(servers);
        world.create(servers, true).await.unwrap();
        sleep(SOON).await;

        for server in servers {
            assert_eq!(world.on(server, "file").as_deref(), Some("content"));
        }

        world
    }

    async fn create(&self, servers: &[&str], is_watched: bool) -> Result<Creation, CliError> {
        let servers = servers.iter().map(|name| server(name)).collect();
        let directory = self.network.path("my-project");

        self.syncs
            .create(NewSync {
                name: name("my-project"),
                directory,
                servers,
                is_watched,
                keeps_remote: false,
                base: None,
                skipped: None,
            })
            .await
    }

    async fn id(&self) -> Id {
        key(&self.syncs, "my-project").await.unwrap().id
    }

    async fn registered(&self) -> Sync {
        let key = key(&self.syncs, "my-project").await.unwrap();
        self.syncs.registered(&key).await.unwrap()
    }

    /// Restarts the daemon and resumes watches for previously watched syncs.
    async fn restart(&mut self) {
        self.syncs = self.network.syncs();
        self.syncs.watch_all().await;

        // The sync may have been deleted along with its directory.
        if let Some(key) = key(&self.syncs, "my-project").await {
            self.syncs.watching(&key.id).await;
        }
    }

    /// Writes a local file and reports the modification through the fake watcher.
    fn edit(&self, path: &str, content: &str) {
        fs::write(self.network.path("my-project").join(path), content).unwrap();
        self.network
            .watchers
            .report_change(path, ChangeKind::Modified);
    }

    /// Modifies `file` locally without sending a watcher notice.
    fn edit_unnoticed(&self) {
        fs::write(self.network.path("my-project/file"), "new").unwrap();
    }

    /// Changes the server configuration to point to a different data root.
    fn lead_to_another_root(&self) {
        let path = self.network.config_path();
        let config = fs::read_to_string(&path).unwrap();
        fs::write(path, config.replace("/srv/yonder", "/srv/other")).unwrap();
    }

    /// Returns the content of a file on a server.
    fn on(&self, server: &str, path: &str) -> Option<String> {
        let copy = self.network.path(server).join("my-project");
        fs::read_to_string(copy.join(path)).ok()
    }

    async fn flush(&self) -> FlushedCopy {
        self.flush_to("devbox").await
    }

    async fn flush_to(&self, on: &str) -> FlushedCopy {
        let names = FlushedSyncs::Named(BTreeSet::from([name("my-project")]));
        let servers = BTreeSet::from([server(on)]);

        let mut flushed = self.syncs.flush(names, servers, None).await.unwrap();
        flushed.syncs.remove(0).servers.remove(0)
    }

    /// Stops the watch tasks without changing the sync's state in the registry.
    async fn stop_watching(&self) {
        let turn = match key(&self.syncs, "my-project").await {
            Some(key) => Some(self.syncs.turn(&key.id).await),
            None => None,
        };

        self.syncs.watches.lock().unwrap().clear();
        drop(turn);
    }

    async fn stop(&self) -> Vec<ServerName> {
        self.syncs
            .stop(&name("my-project"))
            .await
            .unwrap()
            .unfinished_servers
    }

    async fn report(&self) -> SyncReport {
        self.syncs.list().await.unwrap().syncs.remove(0)
    }

    /// Returns the daemon's recorded automatic-flush report for `devbox`, without contacting the server.
    async fn automatic(&self) -> Option<AutomaticFlushes> {
        let key = key(&self.syncs, "my-project").await?;
        let copy = self.syncs.turns.of(&key.id).copy(&server("devbox"));
        let automatic = copy.automatic.lock().unwrap();
        automatic.report()
    }
}

fn server(name: &str) -> ServerName {
    name.to_owned().try_into().unwrap()
}

mod changes {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn are_copied_after_the_creation_which_does_not_wait() {
        let world = World::new(&["devbox"]);
        let created = world.create(&["devbox"], true).await.unwrap();
        assert_eq!(created.sync.watching, Some(Watching::On));
        assert_eq!(world.on("devbox", "file"), None);

        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn in_a_directory_that_may_not_be_read_give_a_hint() {
        use std::os::unix::fs::PermissionsExt;

        if rustix::process::geteuid().is_root() {
            // `root` can read everything.
            return;
        }

        let world = World::watched(&["devbox"]).await;
        let directory = world.network.path("my-project");
        let set_mode = |mode| fs::set_permissions(&directory, fs::Permissions::from_mode(mode));
        set_mode(0o000).unwrap();

        world
            .network
            .watchers
            .report_change("file", ChangeKind::Appeared);
        sleep(SOON).await;

        let automatic = world.automatic().await.unwrap();
        set_mode(0o700).unwrap();

        let error = automatic.error.unwrap();
        assert_eq!(error.code, "local-root-unreadable");
        let hint = error.hint.unwrap();
        assert!(hint.contains("permission"), "{hint}");

        assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
    }

    #[tokio::test(start_paused = true)]
    async fn are_copied_after_a_pause_without_a_command() {
        let world = World::watched(&["buildbox", "devbox"]).await;

        world.edit("file", "new");
        sleep(schedule::SHORT_PAUSE / 2).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));

        sleep(schedule::SHORT_PAUSE).await;
        for server in ["buildbox", "devbox"] {
            assert_eq!(world.on(server, "file").as_deref(), Some("new"));
        }
    }

    /// A flush only promises the changes from before it started.
    #[tokio::test(start_paused = true)]
    async fn of_a_file_that_is_already_on_its_way_arrive_with_another_flush() {
        for is_renamed in [false, true] {
            let world = World::watched(&["devbox"]).await;
            let root = world.network.path("my-project");
            if is_renamed {
                // The server copies the file.
                fs::rename(root.join("file"), root.join("0")).unwrap();
            } else {
                // One message carries all of these files.
                for name in 0..10 {
                    fs::write(root.join(name.to_string()), format!("old {name}")).unwrap();
                }
            }

            let is_change = |request: &Request| matches!(request, Request::Apply { .. });
            let watchers = world.network.watchers.clone();
            let file = root.join("0");
            world.network.before("devbox", is_change, move || {
                fs::write(file, "edited").unwrap();
                watchers.report_change("0", ChangeKind::Modified);
            });

            let before = world.automatic().await.unwrap().flush_count;
            let watchers = &world.network.watchers;
            watchers.report_change("0", ChangeKind::Modified);
            sleep(2 * SOON).await;
            assert_eq!(world.on("devbox", "0").as_deref(), Some("edited"));
            let flush_count = world.automatic().await.unwrap().flush_count - before;
            assert_eq!(flush_count, 2, "is_renamed: {is_renamed}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn arrive_soon_while_a_program_creates_and_deletes_a_file_all_the_time() {
        let world = World::watched(&["devbox"]).await;
        let temporary = world.network.path("my-project/temporary");
        let (mut edit_count, mut edited) = (0, Instant::now());
        for step in 0..300 {
            if step % 6 == 0 {
                world.edit("temporary", "content");
            } else if step % 6 == 3 {
                fs::remove_file(&temporary).unwrap();
                let watchers = &world.network.watchers;
                watchers.report_change("temporary", ChangeKind::Removed);
            }

            let has_arrived = world.on("devbox", "file") == Some(edit_count.to_string());
            if edit_count == 0 || has_arrived {
                edit_count += 1;
                edited = Instant::now();
                world.edit("file", &edit_count.to_string());
            }
            assert!(edited.elapsed() <= schedule::LONGEST_WAIT, "{step}");
            sleep(Duration::from_millis(100)).await;
        }
        assert!(edit_count > 10, "{edit_count}");
    }

    #[tokio::test(start_paused = true)]
    async fn arrive_soon_with_a_deletion_while_a_log_grows_all_the_time() {
        let world = World::watched(&["devbox"]).await;
        let log = |line_count: usize| world.edit("log", &"line\n".repeat(line_count));
        world.edit("old", "content");
        for line_count in 0..10 {
            log(line_count);
            sleep(Duration::from_millis(500)).await;
        }
        assert!(world.on("devbox", "old").is_some());

        fs::remove_file(world.network.path("my-project/old")).unwrap();
        let watchers = &world.network.watchers;
        watchers.report_change("old", ChangeKind::Removed);
        world.edit("file", "new");
        for line_count in 10..16 {
            log(line_count);
            sleep(Duration::from_millis(500)).await;
        }
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
        assert_eq!(world.on("devbox", "old"), None);
    }

    /// Without a change, the daemon does nothing.
    #[tokio::test(start_paused = true)]
    async fn alone_cause_a_flush() {
        let world = World::watched(&["devbox"]).await;
        sleep(HOUR).await;
        assert_eq!(world.automatic().await.unwrap().flush_count, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn that_nobody_knows_are_copied() {
        let world = World::watched(&["devbox"]).await;

        fs::write(world.network.path("my-project/file"), "new").unwrap();
        world.network.watchers.report(|| Notice::Lost);
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
    }

    /// The daemon or watch may have been off while the user edited files.
    #[tokio::test(start_paused = true)]
    async fn from_before_the_watch_are_copied() {
        let world = World::watched(&["devbox"]).await;

        world.syncs.stop(&name("my-project")).await.unwrap();
        fs::write(world.network.path("my-project/file"), "new").unwrap();

        let started = world.syncs.start(&name("my-project"), true, None).await;
        assert_eq!(started.unwrap().watching, Watching::On);
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
    }

    #[tokio::test(start_paused = true)]
    async fn at_ignored_paths_cause_no_flush() {
        let world = World::watched(&["devbox"]).await;

        world.edit(".yonderignore", "ignored\n");
        sleep(SOON).await;

        let before = world.automatic().await.unwrap().flush_count;
        world.edit("ignored", "new");
        sleep(SOON).await;
        assert_eq!(world.automatic().await.unwrap().flush_count, before);
        assert_eq!(world.on("devbox", "ignored"), None);
    }

    /// A newly ignored file can appear right after `.yonderignore` is updated.
    #[tokio::test(start_paused = true)]
    async fn of_the_patterns_apply_at_once() {
        let world = World::watched(&["devbox"]).await;

        world.edit(".yonderignore", "secret\n");
        world.edit("secret", "secret");
        sleep(HOUR).await;
        assert_eq!(world.on("devbox", "secret"), None);

        world.edit(".yonderignore", "");
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "secret").as_deref(), Some("secret"));
    }

    /// The server would otherwise keep the file.
    #[tokio::test(start_paused = true)]
    async fn of_a_file_into_an_ignored_directory_are_copied() {
        let world = World::watched(&["devbox"]).await;

        world.edit(".yonderignore", "target/\n");
        world.edit("target", "a file");
        sleep(SOON).await;
        assert!(world.on("devbox", "target").is_some());

        let place = world.network.path("my-project/target");
        fs::remove_file(&place).unwrap();
        fs::create_dir(&place).unwrap();
        let watchers = &world.network.watchers;
        watchers.report_change("target", ChangeKind::Removed);
        watchers.report_change("target", ChangeKind::NewDirectory);
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "target"), None);
    }

    #[tokio::test(start_paused = true)]
    async fn stay_here_without_watching() {
        let world = World::new(&["devbox"]);

        let created = world.create(&["devbox"], false).await.unwrap();
        assert_eq!(created.sync.watching, Some(Watching::Off));
        assert_eq!(world.network.watchers.count(), 0);

        sleep(HOUR).await;
        assert_eq!(world.on("devbox", "file"), None);
        assert!(world.flush().await.up_to_date);

        world
            .syncs
            .start(&name("my-project"), true, None)
            .await
            .unwrap();
        world.edit("file", "new");
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
    }

    #[tokio::test(start_paused = true)]
    async fn that_were_sent_are_reported() {
        let world = World::watched(&["devbox"]).await;

        for content in ["one", "two"] {
            world.edit("file", content);
            sleep(SOON).await;
        }

        let report = world.report().await;
        let automatic = report.servers[0].automatic_flushes.as_ref().unwrap();
        assert_eq!((automatic.flush_count, automatic.sent_files), (3, 3));

        let sizes = ["content", "one", "two"].map(|content| {
            let content = Compressed::new(content.as_bytes());
            content.compressed_length() as u64
        });
        assert_eq!(automatic.sent_bytes, sizes.iter().sum::<u64>());

        assert_eq!(automatic.most_sent[0].path, "file");
        assert_eq!(automatic.most_sent[0].count, 3);
    }
}

/// Automatic flushes follow the same ownership rules as commands, but skip checking untouched server files.
mod files_on_the_server {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn are_restored_only_by_a_command() {
        let world = World::watched(&["devbox"]).await;

        let theirs = world.network.path("devbox/my-project/file");
        fs::write(&theirs, "theirs").unwrap();
        world.edit("other", "new");
        sleep(SOON).await;
        assert!(world.on("devbox", "other").is_some());
        assert_eq!(world.on("devbox", "file").as_deref(), Some("theirs"));

        assert_eq!(
            world.flush().await.changes.unwrap().restored.paths,
            ["file"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn that_an_automatic_flush_overwrites_are_named_by_the_next_command() {
        let world = World::watched(&["devbox"]).await;

        fs::write(world.network.path("devbox/my-project/file"), "theirs").unwrap();
        world.edit("file", "new");
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));

        assert_eq!(
            world.flush().await.changes.unwrap().restored.paths,
            ["file"]
        );
    }

    /// Every later change in such a directory would otherwise fail until the next command.
    #[tokio::test(start_paused = true)]
    async fn come_back_as_far_as_a_change_needs_their_directory() {
        let world = World::watched(&["devbox"]).await;

        fs::create_dir_all(world.network.path("my-project/a/b")).unwrap();
        fs::create_dir_all(world.network.path("my-project/a/unrelated")).unwrap();
        for file in ["a/b/file", "a/b/other"] {
            world.edit(file, "content");
        }
        sleep(SOON).await;

        let theirs = world.network.path("devbox/my-project/a");
        for replace in [false, true] {
            fs::remove_dir_all(&theirs).unwrap();
            if replace {
                fs::write(&theirs, "theirs").unwrap();
            }

            let content = format!("new, {replace}");
            world.edit("a/b/file", &content);
            sleep(SOON).await;
            assert_eq!(world.on("devbox", "a/b/file"), Some(content));
            assert_eq!(world.on("devbox", "a/b/other"), None);
            assert!(!theirs.join("unrelated").exists());
            assert_eq!(world.automatic().await.unwrap().error, None);
        }

        let restored = world.flush().await.changes.unwrap().restored.paths;
        assert!(restored.contains(&"a/b/other".to_owned()), "{restored:?}");
    }

    /// Once the local edit is undone, nothing needs the server directory any more, so a file placed there on
    /// the server stays.
    #[tokio::test(start_paused = true)]
    async fn stay_when_the_user_undoes_the_change() {
        let world = World::watched(&["devbox"]).await;

        fs::create_dir(world.network.path("my-project/a")).unwrap();
        world.edit("a/file", "old");
        sleep(SOON).await;

        let theirs = world.network.path("devbox/my-project/a");
        fs::remove_dir_all(&theirs).unwrap();
        fs::write(&theirs, "theirs").unwrap();

        world.network.set_delay("devbox", Duration::from_secs(2));
        world.edit("a/file", "new");
        sleep(schedule::PAUSE + Duration::from_secs(1)).await;
        world.edit("a/file", "old");
        sleep(HOUR).await;
        assert_eq!(world.on("devbox", "a").as_deref(), Some("theirs"));
    }

    #[tokio::test(start_paused = true)]
    async fn that_are_not_ours_stay() {
        let world = World::watched(&["devbox"]).await;

        fs::write(world.network.path("devbox/my-project/other"), "theirs").unwrap();
        world.edit("other", "ours");
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "other").as_deref(), Some("theirs"));

        // The content went to the server, although the server refused it.
        let automatic = world.automatic().await.unwrap();
        assert_eq!(automatic.sent_files, 2);

        let error = automatic.error.unwrap();
        assert_eq!(error.code, "path-blocked");
        let hint = error.hint.unwrap();
        assert!(hint.contains("`yonder flush my-project --server devbox`"));
        assert!(!hint.contains("--yes"));

        assert_eq!(world.report().await.servers[0].state, State::Connected);

        fs::remove_file(world.network.path("devbox/my-project/other")).unwrap();
        assert!(world.flush().await.up_to_date);
        assert_eq!(world.automatic().await.unwrap().error, None);
    }
}

mod commands {
    use super::*;

    /// Returns a world where an automatic flush of `file` is blocked waiting for an automatic-scan permit.
    async fn with_waiting_flush() -> World {
        let world = World::watched(&["devbox"]).await;
        world.syncs.automatic_scans.forget_permits(1);
        world.edit("file", "new");
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
        world
    }

    #[tokio::test(start_paused = true)]
    async fn that_flush_do_not_wait_for_an_automatic_scan() {
        let world = with_waiting_flush().await;

        assert!(world.flush().await.up_to_date);
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));

        // Nothing is left to do for the automatic flush.
        world.syncs.automatic_scans.add_permits(1);
        sleep(HOUR).await;
        assert_eq!(world.automatic().await.unwrap().flush_count, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn that_interrupt_an_automatic_flush_do_not_hide_what_it_sent() {
        let world = World::watched(&["devbox"]).await;
        let before = world.automatic().await.unwrap().sent_files;
        world.network.set_delay("devbox", Duration::from_secs(5));
        let changes = world.network.change_count("devbox");

        world.edit("file", "new");
        while world.network.change_count("devbox") == changes {
            sleep(Duration::from_millis(1)).await;
        }

        // `create` takes an exclusive turn and interrupts the flush. The next flush finds the server already
        // up to date.
        world.create(&["devbox"], true).await.unwrap();
        world.network.set_delay("devbox", Duration::ZERO);
        sleep(HOUR).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
        assert_eq!(world.automatic().await.unwrap().sent_files - before, 1);
    }

    /// Without a watch, only commands copy.
    #[tokio::test(start_paused = true)]
    async fn alone_copy_after_a_watch_ends() {
        let world = with_waiting_flush().await;

        let watchers = &world.network.watchers;
        let error = || WatchError::Failed("the drive has gone".to_owned());
        watchers.set_error(Some(error()));
        watchers.report(|| Notice::Ended(error()));
        sleep(SOON).await;

        world.syncs.automatic_scans.add_permits(1);
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));

        watchers.set_error(None);
        sleep(HOUR).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
    }

    #[tokio::test]
    async fn alone_send_files_after_a_watch_ends() {
        let world = World::new(&["devbox"]);
        world.create(&["devbox"], true).await.unwrap();
        // Real time runs in this test, so wait for an explicit flush instead of sleeping a fixed duration.
        world.flush().await;

        world
            .network
            .set_delay("devbox", Duration::from_millis(500));

        // Write more files than can be in flight without a reply, so sending is still in progress.
        for number in 0..250 {
            let file = world.network.path(&format!("my-project/{number}"));
            let content = crate::sync::blocks::tests::noise(number, MAX_UNANSWERED / 200);
            fs::write(file, content).unwrap();
        }

        let count = || world.network.change_count("devbox");
        let before = count();
        world.edit("file", "new");
        while count() == before {
            sleep(Duration::from_millis(1)).await;
        }

        let watchers = &world.network.watchers;
        let error = || WatchError::Failed("the drive has gone".to_owned());
        watchers.set_error(Some(error()));
        watchers.report(|| Notice::Ended(error()));

        let mut watching = world
            .syncs
            .turns
            .of(&key(&world.syncs, "my-project").await.unwrap().id)
            .watching
            .subscribe();
        let failed = watching.wait_for(|watching| matches!(watching, Watching::Failed { .. }));
        drop(failed.await.unwrap());

        // One request can already be in flight to the connection.
        let allowed = count() + 1;
        sleep(SOON).await;
        assert!(count() <= allowed, "{} messages more", count() - allowed);
        assert!(!world.network.path("devbox/my-project/99").exists());
    }

    /// One command after another could otherwise interrupt every automatic scan.
    #[tokio::test(start_paused = true)]
    async fn that_scan_share_the_result_with_an_automatic_flush() {
        let world = World::watched(&["devbox"]).await;
        let sync = world.registered().await;
        world.syncs.automatic_scans.forget_permits(1);

        let automatic = tokio::spawn({
            let (syncs, sync) = (Arc::clone(&world.syncs), sync.clone());
            async move { syncs.scan_automatically(&name("my-project"), &sync).await }
        });
        sleep(SOON).await;

        let name = name("my-project");
        let scanned = world
            .syncs
            .scan(&name, &sync, Reads::Changed)
            .await
            .unwrap()
            .unwrap();
        world.syncs.automatic_scans.add_permits(1);

        let shared = automatic.await.unwrap().unwrap().unwrap();
        assert!(Arc::ptr_eq(&shared, &scanned));
    }

    #[tokio::test(start_paused = true)]
    async fn that_end_a_sync_do_not_wait_for_an_automatic_flush() {
        for is_deleted in [false, true] {
            let world = World::watched(&["buildbox", "devbox"]).await;

            let stuck = Condition::Answers(|_| Vec::new());
            world.network.set("devbox", stuck);
            world.network.cut("devbox").await;

            world.edit("file", "new");
            sleep(SOON).await;

            let started = Instant::now();
            let sync = name("my-project");
            if is_deleted {
                // Make `devbox` fail immediately on delete instead of hanging until its own deletion timeout.
                world.network.set("devbox", Condition::Down);
                world.network.cut("devbox").await;
                world.syncs.delete(sync, true, true).await.unwrap();
            } else {
                world.syncs.stop(&sync).await.unwrap();
            }

            assert!(started.elapsed() < Duration::from_secs(10));
            assert_eq!(world.network.watchers.count(), 0);
        }
    }

    /// An automatic flush interrupted by a no-op command resumes afterwards.
    #[tokio::test(start_paused = true)]
    async fn that_change_nothing_only_delay_an_automatic_flush() {
        let world = with_waiting_flush().await;

        let started = Instant::now();
        world.create(&["devbox"], true).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));

        world.syncs.automatic_scans.add_permits(1);
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
    }

    #[tokio::test(start_paused = true)]
    async fn that_stop_a_sync_end_the_copying() {
        let world = World::watched(&["devbox"]).await;

        world.syncs.stop(&name("my-project")).await.unwrap();
        assert_eq!(world.network.watchers.count(), 0);

        fs::write(world.network.path("my-project/file"), "new").unwrap();
        sleep(HOUR).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
        assert_eq!(world.report().await.watching, Some(Watching::Off));
    }

    /// Returns a world where an automatic flush of `file` is in flight with `delay` on `devbox`.
    async fn with_delay(delay: Duration) -> World {
        let world = World::watched(&["devbox"]).await;
        world.network.set_delay("devbox", delay);
        world.edit("file", "new");
        sleep(schedule::PAUSE + Duration::from_millis(100)).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
        world
    }

    /// Runs `sync stop` or `sync start --no-watch`, and returns the servers that can still change files.
    async fn end_watching(world: &World, is_stopped: bool) -> Vec<ServerName> {
        if is_stopped {
            world.stop().await
        } else {
            let started = world.syncs.start(&name("my-project"), false, None).await;
            started.unwrap().unfinished_servers
        }
    }

    #[tokio::test(start_paused = true)]
    async fn that_stop_a_sync_wait_for_a_change_on_a_slow_line() {
        for is_stopped in [true, false] {
            let world = with_delay(Duration::from_secs(8)).await;
            assert_eq!(end_watching(&world, is_stopped).await, []);
            assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn that_stop_a_sync_say_when_a_change_can_still_arrive() {
        let world = with_delay(Duration::from_secs(70)).await;

        let started = Instant::now();
        assert_eq!(world.stop().await, [server("devbox")]);
        assert!(started.elapsed() < Duration::from_secs(61));
        assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));

        sleep(HOUR).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
        assert_eq!(world.stop().await, []);
    }

    /// A running flush keeps using its connection when the configuration leads to another machine.
    #[tokio::test(start_paused = true)]
    async fn that_stop_a_sync_say_when_a_change_can_still_arrive_on_the_former_server() {
        for is_stopped in [true, false] {
            let mut world = World::new(&["devbox", "spare"]);
            world.create(&["devbox"], false).await.unwrap();
            world.flush().await;
            // The first flush of a daemon sends no change before the server has compared the files. No
            // automatic flush comes before it, because the sync is not watched.
            world.restart().await;
            world.syncs.list().await.unwrap();

            world.edit_unnoticed();
            let changes = world.network.change_count("devbox");
            world.network.set_delay("devbox", Duration::from_secs(5));
            let change_and_end = async {
                sleep(Duration::from_secs(1)).await;
                // The flush is still comparing, so it sends the change after the server has changed.
                world.network.set_delay("devbox", Duration::from_secs(70));
                let config = "[servers.devbox]\ndestination = \"spare\"\nroot = \"/srv/yonder\"\n";
                fs::write(world.network.config_path(), config).unwrap();
                world.syncs.server_changed(&server("devbox")).await.unwrap();
                world.syncs.list().await.unwrap();

                sleep(Duration::from_secs(10)).await;
                end_watching(&world, is_stopped).await
            };

            let cut = async {
                // The flush has given up by then, and `spare` can't tell what `devbox` still changes.
                sleep(Duration::from_secs(68)).await;
                world.network.cut("devbox").await;
            };

            let (flushed, unfinished, ()) = tokio::join!(world.flush(), change_and_end, cut);
            assert_eq!(flushed.error.unwrap().code, "server-not-responding");
            assert_eq!(world.network.change_count("devbox"), changes + 1);
            assert_eq!(unfinished, [server("devbox")], "is_stopped: {is_stopped}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn that_stop_a_sync_name_a_server_that_was_removed_during_the_login() {
        let world = World::watched(&["devbox"]).await;
        world.network.cut("devbox").await;
        world.edit_unnoticed();
        world.network.set_delay("devbox", Duration::from_secs(5));

        let remove_and_stop = async {
            sleep(Duration::from_secs(1)).await;
            world.network.configure(&[]);
            world.syncs.list().await.unwrap();
            sleep(Duration::from_secs(10)).await;
            world.stop().await
        };
        let slow_down_and_cut = async {
            // The flush has logged in and is comparing, so it sends the change after this.
            sleep(Duration::from_secs(7)).await;
            world.network.set_delay("devbox", Duration::from_secs(70));
            // The flush has given up by then.
            sleep(Duration::from_secs(65)).await;
            world.network.cut("devbox").await;
        };

        let changes = world.network.change_count("devbox");
        let (flushed, unfinished, ()) =
            tokio::join!(world.flush(), remove_and_stop, slow_down_and_cut);
        assert_eq!(flushed.error.unwrap().code, "server-not-responding");
        assert_eq!(world.network.change_count("devbox"), changes + 1);
        assert_eq!(unfinished, [server("devbox")]);
    }

    #[tokio::test(start_paused = true)]
    async fn that_stop_a_sync_do_not_log_in_again_when_the_connection_breaks_meanwhile() {
        let world = with_delay(Duration::from_secs(70)).await;
        sleep(Duration::from_secs(30)).await;
        let logins = world.network.login_count("devbox");

        let cut = async {
            // The flush has given up by then.
            sleep(Duration::from_secs(35)).await;
            world.network.cut("devbox").await;
        };
        let (unfinished, ()) = tokio::join!(world.stop(), cut);
        assert_eq!(unfinished, [server("devbox")]);
        assert_eq!(world.network.login_count("devbox"), logins);
    }

    /// After a restart, the new daemon does not know whether the previous daemon left changes in flight.
    #[tokio::test(start_paused = true)]
    async fn that_stop_a_sync_after_a_restart_ask_the_server() {
        let mut world = with_delay(Duration::from_secs(70)).await;

        world.restart().await;
        assert_eq!(world.stop().await, [server("devbox")]);

        world.network.set_delay("devbox", Duration::ZERO);
        sleep(HOUR).await;
        world.restart().await;
        assert_eq!(world.stop().await, []);
    }

    /// When no changes are in flight, stopping skips an unnecessary login.
    #[tokio::test(start_paused = true)]
    async fn that_stop_a_sync_do_not_connect_again_without_a_reason() {
        let world = World::watched(&["devbox"]).await;

        world.network.set("devbox", Condition::Down);
        world.network.cut("devbox").await;
        assert_eq!(world.stop().await, []);
        assert_eq!(world.network.login_count("devbox"), 1);
    }

    /// The server may have received the change before the connection dropped.
    #[tokio::test(start_paused = true)]
    async fn that_stop_a_sync_say_when_the_connection_was_lost() {
        let world = with_delay(Duration::from_secs(8)).await;

        world.network.set("devbox", Condition::Down);
        world.network.cut("devbox").await;
        sleep(HOUR).await;
        assert_eq!(world.stop().await, [server("devbox")]);

        // Only one connection at a time has the data root open.
        world.network.set("devbox", Condition::Up);
        sleep(schedule::FIRST_RETRY).await;
        assert_eq!(world.stop().await, []);

        world.network.set("devbox", Condition::Down);
        world.network.cut("devbox").await;
        assert_eq!(world.stop().await, []);
    }

    /// A command run on the server after `stop` returns must not see files still changing.
    #[tokio::test]
    async fn that_stop_a_sync_return_after_the_last_change_on_the_server() {
        let world = World::new(&["devbox"]);

        let mut noise = vec![0; 60_000];
        getrandom::fill(&mut noise).unwrap();
        // Write enough files to span many `Apply` requests.
        for number in 0..100 {
            let file = world.network.path(&format!("my-project/{number}"));
            fs::write(file, &noise).unwrap();
        }

        world.create(&["devbox"], true).await.unwrap();

        let copy = world.network.path("devbox/my-project");
        let count = || fs::read_dir(&copy).unwrap().count();
        while count() == 0 {
            sleep(Duration::from_millis(1)).await;
        }

        world.syncs.stop(&name("my-project")).await.unwrap();
        let stopped_at = count();
        sleep(Duration::from_millis(200)).await;
        assert_eq!(count(), stopped_at);
    }

    /// A newly created sync with the same name must not inherit state from the deleted sync.
    #[tokio::test(start_paused = true)]
    async fn that_delete_a_sync_leave_nothing_for_another_one_with_the_name() {
        let world = World::watched(&["devbox"]).await;

        world.edit("file", "new");
        sleep(SOON).await;

        world
            .syncs
            .delete(name("my-project"), false, true)
            .await
            .unwrap();

        let limit = Some(WatchError::TooManyDirectories);
        world.network.watchers.set_error(limit);
        world.create(&["devbox"], true).await.unwrap();
        sleep(HOUR).await;
        // The failed watch told the user that only `yonder flush` copies until watching works.
        assert_eq!(world.on("devbox", "file"), None);
    }

    /// Repeating `sync create` for the same directory with `--no-watch` fails, because the user would expect
    /// automatic copying to stop.
    #[tokio::test(start_paused = true)]
    async fn that_want_no_watching_fail_for_a_watched_sync() {
        let world = World::watched(&["devbox"]).await;

        let error = expect_error(world.create(&["devbox"], false).await, "sync-exists");
        assert!(error.hint.unwrap().contains("--no-watch"));
    }

    #[tokio::test(start_paused = true)]
    async fn do_not_start_an_ended_watch_when_they_are_repeated() {
        let world = World::watched(&["devbox"]).await;
        let started = world.syncs.start(&name("my-project"), false, None).await;
        assert_eq!(started.unwrap().watching, Watching::Off);

        for is_watched in [false, true] {
            let created = world.create(&["devbox"], is_watched).await.unwrap();
            assert_eq!(created.sync.watching, Some(Watching::Off), "{is_watched}");
        }
    }
}

mod watch {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn lasts_after_a_restart() {
        let mut world = World::watched(&["devbox"]).await;

        world.restart().await;
        assert_eq!(world.report().await.watching, Some(Watching::On));

        world
            .syncs
            .start(&name("my-project"), false, None)
            .await
            .unwrap();
        world.restart().await;
        assert_eq!(world.report().await.watching, Some(Watching::Off));
        assert_eq!(world.report().await.servers[0].state, State::Connected);
    }

    /// `status` is read-only, so it does not mark the server as used for automatic flushes.
    #[tokio::test(start_paused = true)]
    async fn waits_after_a_restart_for_a_command_that_tries_the_server() {
        let mut world = World::watched(&["devbox"]).await;
        world.restart().await;

        for state in [State::NotTried, State::Connected] {
            let status = world.syncs.status(name("my-project")).await.unwrap();
            assert_eq!(status.syncs[0].servers[0].state, state);
            world.syncs.list().await.unwrap();
            // The daemon flushes as soon as it is connected.
            sleep(SOON).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn that_fails_is_tried_again() {
        let world = World::new(&["devbox"]);
        let limit = Some(WatchError::TooManyDirectories);
        world.network.watchers.set_error(limit);

        let created = world.create(&["devbox"], true).await.unwrap();
        let Some(Watching::Failed { error }) = created.sync.watching else {
            panic!("{created:?}");
        };
        assert_eq!(error.code, "watch-limit");

        let hint = error.hint.unwrap();
        let limit_setting = if cfg!(target_os = "macos") {
            "yonder sync stop"
        } else {
            "fs.inotify.max_user_watches"
        };
        assert!(hint.contains(limit_setting), "{hint}");

        sleep(schedule::FIRST_RETRY / 2).await;
        assert_eq!(world.on("devbox", "file"), None);

        world.network.watchers.set_error(None);
        sleep(schedule::FIRST_RETRY).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
        assert_eq!(world.report().await.watching, Some(Watching::On));
    }

    #[tokio::test(start_paused = true)]
    async fn that_failed_is_tried_at_once_by_a_start() {
        let world = World::new(&["devbox"]);
        let limit = Some(WatchError::TooManyWatchers);
        world.network.watchers.set_error(limit);
        world.create(&["devbox"], true).await.unwrap();

        world.network.watchers.set_error(None);
        let started = world.syncs.start(&name("my-project"), true, None).await;
        assert_eq!(started.unwrap().watching, Watching::On);
    }

    #[tokio::test(start_paused = true)]
    async fn that_ends_starts_again_with_a_flush() {
        let world = World::watched(&["devbox"]).await;

        let failed = || Notice::Ended(WatchError::Failed("the drive has gone".to_owned()));
        world.network.watchers.report(failed);
        sleep(schedule::PAUSE).await;

        let Some(Watching::Failed { error }) = world.report().await.watching else {
            panic!("the sync is still watched");
        };
        assert!(error.message.contains("the drive has gone"), "{error:?}");
        assert_eq!(world.network.watchers.count(), 0);

        fs::write(world.network.path("my-project/file"), "new").unwrap();
        sleep(schedule::FIRST_RETRY + SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
    }

    /// Windows can report a missing or replaced directory as access denied.
    #[tokio::test(start_paused = true)]
    async fn that_ends_with_the_directory_says_so() {
        let world = World::watched(&["devbox"]).await;

        replace_directory(&world.network);
        let failed = || Notice::Ended(WatchError::Failed("access is denied".to_owned()));
        world.network.watchers.report(failed);
        sleep(schedule::PAUSE).await;

        let Some(Watching::Failed { error }) = world.report().await.watching else {
            panic!("the sync is still watched");
        };
        assert_eq!(error.code, "local-root-missing");
    }

    /// An unreadable subdirectory can become readable later without producing a watcher event.
    #[tokio::test(start_paused = true)]
    async fn that_lacks_a_directory_is_repeated() {
        let world = World::watched(&["devbox"]).await;

        world.network.watchers.report(|| Notice::Incomplete);
        sleep(SOON).await;
        assert_eq!(world.report().await.watching, Some(Watching::On));

        fs::write(world.network.path("my-project/file"), "new").unwrap();
        sleep(schedule::LAST_RETRY).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
    }

    /// On Linux, lost events can miss a new directory, so the watcher restarts with a cooldown.
    #[tokio::test(start_paused = true)]
    async fn that_lost_reports_starts_again_but_not_all_the_time() {
        let world = World::watched(&["devbox"]).await;
        let watchers = &world.network.watchers;
        let before = watchers.start_count();

        watchers.report(|| Notice::Lost);
        sleep(Duration::from_millis(100)).await;
        assert_eq!(watchers.start_count(), before + 1);

        for _ in 0..120 {
            watchers.report(|| Notice::Lost);
            sleep(Duration::from_secs(1)).await;
        }

        let count = watchers.start_count() - before;
        assert!((2..=4).contains(&count), "{count} new watches");
        assert_eq!(world.report().await.watching, Some(Watching::On));
    }

    /// On Linux, a subdirectory created while the root was moved away is not watched until the watcher
    /// restarts.
    #[tokio::test(start_paused = true)]
    async fn starts_again_after_the_directory_was_moved_away_and_back() {
        let world = World::watched(&["devbox"]).await;
        let before = world.network.watchers.start_count();
        let (root, away) = (world.network.path("my-project"), world.network.path("away"));

        fs::rename(&root, &away).unwrap();
        world
            .network
            .watchers
            .report_change("new", ChangeKind::NewDirectory);
        sleep(SOON).await;

        fs::rename(&away, &root).unwrap();
        sleep(HOUR).await;
        assert!(world.network.watchers.start_count() > before);
        assert_eq!(world.report().await.watching, Some(Watching::On));
    }

    #[tokio::test(start_paused = true)]
    async fn follows_a_renamed_directory_after_a_command_has_named_it() {
        let world = World::watched(&["devbox"]).await;

        let renamed = world.network.path("renamed");
        fs::rename(world.network.path("my-project"), &renamed).unwrap();

        let servers = BTreeSet::from([server("devbox")]);
        let created = world
            .syncs
            .create(NewSync {
                name: name("my-project"),
                directory: renamed.clone(),
                servers,
                is_watched: true,
                keeps_remote: false,
                base: None,
                skipped: None,
            })
            .await
            .unwrap();
        assert!(!created.is_new);

        // Wait out the post-rename flush so the next edit proves the watcher is watching the renamed path.
        sleep(SOON).await;
        fs::write(renamed.join("file"), "new").unwrap();
        let watchers = &world.network.watchers;
        watchers.report_change_in("renamed", "file", ChangeKind::Modified);
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
    }

    /// A slow watch startup for the old directory must not set `Watching::On` after the rename.
    #[tokio::test(start_paused = true)]
    async fn of_the_old_directory_says_nothing_after_a_rename() {
        let world = World::watched(&["devbox"]).await;

        let id = world.id().await;
        let turns = world.syncs.turns.of(&id);

        let late_start = async move {
            let mut watching = turns.watching.subscribe();
            let is_off = watching
                .wait_for(|watching| *watching == Watching::Off)
                .await;
            drop(is_off);
            turns.watching.send_replace(Watching::On);
        };

        let watches = || world.syncs.watches.lock().unwrap();
        watches().get_mut(&id).unwrap().spawn(late_start);

        let renamed = world.network.path("renamed");
        fs::rename(world.network.path("my-project"), &renamed).unwrap();

        let (name, servers) = (name("my-project"), BTreeSet::from([server("devbox")]));
        world
            .syncs
            .create(NewSync {
                name,
                directory: renamed,
                servers,
                is_watched: true,
                keeps_remote: false,
                base: None,
                skipped: None,
            })
            .await
            .unwrap();

        fs::write(world.network.path("renamed/new"), "new").unwrap();
        world
            .network
            .watchers
            .report_change_in("renamed", "new", ChangeKind::Modified);
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "new").as_deref(), Some("new"));
    }

    /// Windows does not report that the directory was renamed.
    #[tokio::test(start_paused = true)]
    async fn of_a_directory_that_was_replaced_copies_nothing() {
        let world = World::watched(&["devbox"]).await;

        replace_directory(&world.network);
        let report = world.report().await;
        assert_eq!(report.servers[0].state, State::LocalRootMissing);
        let Some(Watching::Failed { error }) = report.watching else {
            panic!("{report:?}");
        };
        assert_eq!(error.code, "local-root-missing");

        world.network.watchers.report(|| Notice::Lost);
        sleep(HOUR).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
    }
}

/// Windows does not allow newlines in directory names.
#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn a_line_break_in_the_name_of_the_directory_ends_no_line_of_a_message() {
    let network = Network::new(&["devbox"]);
    let root = network.path("my\nproject");
    fs::create_dir(&root).unwrap();
    fs::write(root.join(".yonderignore"), "[b-a]\n").unwrap();
    let syncs = network.syncs();

    let servers = BTreeSet::from([server("devbox")]);
    syncs
        .create(NewSync {
            name: name("my-project"),
            directory: root,
            servers,
            is_watched: true,
            keeps_remote: false,
            base: None,
            skipped: None,
        })
        .await
        .unwrap();
    sleep(SOON).await;

    let report = syncs.list().await.unwrap().syncs.remove(0);
    assert!(report.directory.unwrap().contains('\n'));

    let automatic = report.servers[0].automatic_flushes.clone().unwrap();
    let message = automatic.error.unwrap().message;
    assert!(message.contains("my\\nproject"), "{message:?}");
    assert!(!message.contains('\n'), "{message:?}");
}

/// A scan must not trigger watcher events that cause another flush. Uses a real watcher in real time.
#[tokio::test]
async fn an_automatic_flush_does_not_cause_the_next_one() {
    let network = network(&["devbox"]);
    let root = network.path("my-project");
    fs::create_dir(root.join("directory")).unwrap();
    fs::write(root.join("directory/file"), "content").unwrap();
    fs::write(root.join(".yonderignore"), "ignored\n").unwrap();

    // macOS can deliver events from before the watch started, or deliver scan events after a later write.
    let late_reports = async || {
        if cfg!(target_os = "macos") {
            sleep(Duration::from_secs(2)).await;
        }
    };
    late_reports().await;

    // Forward each reported path to the test after the daemon's callback has handled it.
    let (report, mut reported) = mpsc::unbounded_channel();
    let start_watcher = watch_with_notify();
    let syncs = network.syncs_with(Box::new(move |root, on_notice| {
        let report = report.clone();
        let on_notice = move |notice| {
            let path = match &notice {
                Notice::Change(change) => change.path.clone(),
                notice => panic!("{notice:?}"),
            };
            on_notice(notice);
            let _ = report.send(path);
        };
        start_watcher(root, Box::new(on_notice))
    }));

    let world = World { network, syncs };
    let created = world.create(&["devbox"], true).await.unwrap();
    assert_eq!(created.sync.watching, Some(Watching::On));

    let flushed = async {
        while world.automatic().await.is_none() {
            sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), flushed)
        .await
        .expect("no automatic flush has ended");

    let file = world.on("devbox", "directory/file");
    assert_eq!(file.as_deref(), Some("content"));

    // Write an ignored file to wait for the watcher to catch up. On macOS, `late_reports` below also waits
    // for flush events that can arrive out of order.
    fs::write(root.join("ignored"), "").unwrap();
    let last = async { while reported.recv().await.unwrap().as_os_str() != "ignored" {} };
    tokio::time::timeout(Duration::from_secs(20), last)
        .await
        .expect("nobody reported the last change");
    late_reports().await;

    let turns = world.syncs.turns.of(&world.id().await);
    assert_eq!(*turns.changes.subscribe().borrow(), 1);
}

/// When the kernel inotify queue overflows, a new directory's event is dropped and it goes unwatched until
/// restart. This test fills the real queue while holding the watcher callback.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_directory_whose_report_was_lost_is_watched_later() {
    let limit = fs::read_to_string("/proc/sys/fs/inotify/max_queued_events").unwrap();
    let limit: usize = limit.trim().parse().unwrap();

    let network = network(&["devbox"]);
    let root = network.path("my-project");

    let gate = Arc::new(std::sync::Mutex::new(()));
    let start_watcher = watch_with_notify();
    let syncs = network.syncs_with(Box::new({
        let gate = Arc::clone(&gate);
        move |root, on_notice| {
            let gate = Arc::clone(&gate);
            let on_notice = move |notice| {
                drop(gate.lock().unwrap());
                on_notice(notice);
            };
            start_watcher(root, Box::new(on_notice))
        }
    }));

    let world = World { network, syncs };
    world.create(&["devbox"], true).await.unwrap();

    let held = gate.lock().unwrap();
    // inotify coalesces consecutive identical events, so alternate between two files.
    for _ in 0..=limit / 2 {
        fs::write(root.join("a"), "").unwrap();
        fs::write(root.join("b"), "").unwrap();
    }

    fs::create_dir(root.join("new")).unwrap();
    drop(held);

    let copied = async |path: &str| {
        while world.on("devbox", path).is_none() {
            sleep(Duration::from_millis(10)).await;
        }
    };

    fs::write(root.join("new/first"), "").unwrap();
    copied("new/first").await;

    // The flush alone does not prove the watcher has restarted yet.
    sleep(schedule::PAUSE).await;
    fs::write(root.join("new/second"), "").unwrap();
    tokio::time::timeout(Duration::from_secs(20), copied("new/second"))
        .await
        .expect("nothing watches the new directory");
}

/// Returns a real watcher that blocks on a change notice for `path`, stalling new directory watches until
/// the returned sender is dropped.
#[cfg(target_os = "linux")]
fn busy_after(
    path: &'static str,
) -> (
    crate::daemon::watcher::StartWatcher,
    std::sync::mpsc::Sender<()>,
) {
    let start_watcher = watch_with_notify();
    let (busy, idle) = std::sync::mpsc::channel();
    let idle = Arc::new(std::sync::Mutex::new(idle));

    let start_busy_watcher = Box::new(
        move |root: &std::path::Path, on_notice: crate::daemon::watcher::OnNotice| {
            let idle = Arc::clone(&idle);
            let on_notice = move |notice| {
                let is_meant = matches!(&notice, Notice::Change(one) if one.path.ends_with(path));
                on_notice(notice);
                if is_meant {
                    let _ = idle.lock().unwrap().recv();
                }
            };
            start_watcher(root, Box::new(on_notice))
        },
    );

    (start_busy_watcher, busy)
}

/// Writes a file in `new` once the server receives that directory, then unblocks the watcher and waits for
/// the file to be copied.
#[cfg(target_os = "linux")]
async fn expect_copied_from_new(world: &World, busy: std::sync::mpsc::Sender<()>) {
    let copied = async {
        while !world.network.path("devbox/my-project/new").exists() {
            sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(15), copied)
        .await
        .expect("nobody noticed the directory");

    fs::write(world.network.path("my-project/new/file"), "").unwrap();
    drop(busy);

    let copied = async {
        while world.on("devbox", "new/file").is_none() {
            sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(15), copied)
        .await
        .expect("nobody noticed the file");
}

/// Installing watches on a large tree can take longer than `PAUSE`.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn an_edit_in_a_directory_that_waits_for_its_watch_is_copied() {
    let network = network(&["devbox"]);
    let (start_watcher, busy) = busy_after("new");
    let syncs = network.syncs_with(start_watcher);
    let world = World { network, syncs };
    world.create(&["devbox"], true).await.unwrap();

    fs::create_dir(world.network.path("my-project/new")).unwrap();
    expect_copied_from_new(&world, busy).await;
}

/// The old ignore patterns filter out `new`, so its creation event alone does not queue a watch barrier.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn an_edit_in_a_directory_that_the_old_patterns_left_out_is_copied() {
    use crate::sync::ignore::IGNORE_FILE;

    let network = network(&["devbox"]);
    let root = network.path("my-project");
    fs::write(root.join(IGNORE_FILE), "new/\n").unwrap();

    let gate = Arc::new(std::sync::Mutex::new(()));
    let (start_watcher, busy) = busy_after(IGNORE_FILE);
    let syncs = network.syncs_with(Box::new({
        let gate = Arc::clone(&gate);
        move |root, on_notice| {
            let gate = Arc::clone(&gate);
            let on_notice = move |notice| {
                drop(gate.lock().unwrap());
                on_notice(notice);
            };
            start_watcher(root, Box::new(on_notice))
        }
    }));

    let world = World { network, syncs };
    world.create(&["devbox"], true).await.unwrap();
    while world.automatic().await.is_none() {
        sleep(Duration::from_millis(10)).await;
    }

    // Wait out the minimum rest so it does not give the watcher extra time to install the new watch.
    sleep(schedule::SHORTEST_REST).await;

    let held = gate.lock().unwrap();
    // Hold the watcher on the first event so the directory creation and `.yonderignore` update arrive
    // together.
    fs::write(root.join("first"), "").unwrap();
    std::thread::sleep(Duration::from_millis(20));

    fs::create_dir(root.join("new")).unwrap();
    let patterns = world.network.path("patterns");
    fs::write(&patterns, "other/\n").unwrap();
    fs::rename(patterns, root.join(IGNORE_FILE)).unwrap();

    drop(held);
    expect_copied_from_new(&world, busy).await;
}

/// When watching fails, `sync start` tells the user that only `yonder flush` copies changes.
#[tokio::test(start_paused = true)]
async fn a_failed_watch_copies_nothing() {
    for is_stopped in [true, false] {
        let world = World::watched(&["devbox"]).await;
        let failure = WatchError::Failed("reason".to_owned());
        world.network.watchers.set_error(Some(failure.clone()));

        if is_stopped {
            world.stop().await;
            fs::write(world.network.path("my-project/file"), "new").unwrap();
            let started = world.syncs.start(&name("my-project"), true, None).await;
            let watching = started.unwrap().watching;
            assert!(matches!(watching, Watching::Failed { .. }));
        } else {
            world.edit("file", "new");
            let end = || Notice::Ended(failure.clone());
            world.network.watchers.report(end);
        }

        sleep(HOUR).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
        assert!(world.flush().await.up_to_date);

        world.edit("file", "newer");
        world.network.watchers.set_error(None);
        sleep(schedule::LAST_RETRY + SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("newer"));
    }
}

/// When the local directory is still in place, every watch-failure hint tells the user how to flush
/// manually and never suggests `--yes`.
#[tokio::test]
async fn a_failed_watch_has_a_hint() {
    let world = World::new(&["devbox"]);
    world.create(&["devbox"], false).await.unwrap();
    let sync = world.registered().await;

    let start = "`yonder sync start my-project`";
    for (error, command) in [
        (WatchError::NetworkDrive, "`yonder flush my-project`"),
        (WatchError::TooManyDirectories, start),
        (WatchError::TooManyWatchers, start),
        (WatchError::Failed("reason".to_owned()), start),
    ] {
        let hint = not_watched(&name("my-project"), &sync, &error)
            .hint
            .unwrap();
        assert!(hint.contains(command), "{hint}");
        assert!(!hint.contains("--yes"), "{hint}");
    }
}
