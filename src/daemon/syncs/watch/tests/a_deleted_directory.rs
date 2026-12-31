//! Deleting a watched sync's local directory deletes its copies on the configured servers whose routes
//! stay the same, and nothing else triggers automatic deletion.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use tokio::time::timeout;

use super::*;
use crate::{
    daemon::{registry::Registry, syncs::tests::copy_directory},
    ipc::sync::Reports,
    protocol::message::{Failure, Reply},
};

const SYNC: &str = "my-project";

/// Deletes the local directory and its contents without emitting a watcher notice.
fn delete_directory(world: &World) {
    fs::remove_dir_all(world.network.path(SYNC)).unwrap();
}

/// Deletes the local directory and emits `RootGone` as Windows does. Linux only reports removals inside the
/// directory.
fn delete_and_report(world: &World) {
    delete_directory(world);
    let watchers = &world.network.watchers;
    watchers.report(|| Notice::Ended(WatchError::RootGone));
}

/// Recreates the local directory containing a different file (`other`).
fn create_directory(world: &World) {
    let directory = world.network.path(SYNC);
    fs::create_dir(&directory).unwrap();
    fs::write(directory.join("other"), "other").unwrap();
}

fn has_copy(world: &World, server: &str) -> bool {
    world.network.path(server).join(SYNC).exists()
}

async fn take_away(world: &World, server: &str) {
    world.network.set(server, Condition::Down);
    world.network.cut(server).await;
}

/// Fake server handler that rejects `DeleteSync` as if another program still holds the directory open.
fn refuse_deletion(request: &Request) -> Vec<Reply> {
    match request {
        Request::DeleteSync(_) => {
            vec![Reply::Failed(Failure("a program still runs".to_owned()))]
        }
        _ => vec![Reply::Syncs(Vec::new())],
    }
}

fn states(report: &SyncReport) -> Vec<(&str, State)> {
    report
        .servers
        .iter()
        .map(|on| (on.server.as_str(), on.state))
        .collect()
}

/// Returns the states of all syncs in a list.
fn all_states(reports: &Reports) -> Vec<(&str, State)> {
    reports.syncs.iter().flat_map(states).collect()
}

mod deletes_the_sync {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn on_every_server_with_files_of_others() {
        let world = World::watched(&["buildbox", "devbox"]).await;
        fs::write(world.network.path("devbox/my-project/output"), "").unwrap();

        delete_and_report(&world);
        sleep(SOON).await;
        for server in ["buildbox", "devbox"] {
            assert!(!has_copy(&world, server));
        }

        let reports = world.syncs.list().await.unwrap();
        assert!(reports.syncs.is_empty(), "{reports:?}");
        assert_eq!(world.network.watchers.count(), 0);
    }

    /// On Linux, inotify does not report deletion of the root while a handle keeps it open.
    #[tokio::test(start_paused = true)]
    async fn after_a_report_about_its_last_file() {
        let world = World::watched(&["devbox"]).await;

        delete_directory(&world);
        let watchers = &world.network.watchers;
        watchers.report_change("file", ChangeKind::Removed);
        sleep(SOON).await;
        assert!(!has_copy(&world, "devbox"));
    }

    #[tokio::test(start_paused = true)]
    async fn after_a_list_when_nothing_was_reported() {
        let world = World::watched(&["devbox"]).await;

        delete_directory(&world);
        world.report().await;
        sleep(SOON).await;
        assert!(!has_copy(&world, "devbox"));
    }

    /// Owed deletions must be persisted before asking any server, so a crash cannot lose track of them.
    #[tokio::test(start_paused = true)]
    async fn after_storing_that() {
        let world = World::watched(&["devbox"]).await;

        let stored = world.network.path("client/syncs.json");
        let is_deletion = |request: &Request| matches!(request, Request::DeleteSync(_));
        let (send, receive) = std::sync::mpsc::channel();
        world.network.before("devbox", is_deletion, move || {
            let registry = Registry::open(stored).unwrap();
            let owing = registry.owed_deletions()[0].server.clone();
            send.send(owing).unwrap();
        });

        delete_and_report(&world);
        sleep(SOON).await;
        let owing = receive.try_recv().expect("nobody asked for a deletion");
        assert_eq!(owing, server("devbox"));
    }

    #[tokio::test(start_paused = true)]
    async fn only_when_that_could_be_stored() {
        let world = World::watched(&["devbox"]).await;

        let stored = world.network.path("client/syncs.json");
        let moved = world.network.path("client/moved");
        fs::rename(&stored, &moved).unwrap();
        fs::create_dir_all(stored.join("in the way")).unwrap();

        delete_and_report(&world);
        sleep(SOON).await;
        assert!(has_copy(&world, "devbox"));

        let report = format!("{:?}", world.report().await);
        assert!(report.contains("state-unavailable"), "{report}");

        let error = expect_error(world.syncs.status(name(SYNC)).await, "sync-not-found");
        let hint = error.hint.unwrap();
        assert!(hint.contains("could not write the list of syncs"), "{hint}");

        fs::remove_dir_all(&stored).unwrap();
        fs::rename(&moved, &stored).unwrap();
        sleep(schedule::FIRST_RETRY).await;
        assert!(!has_copy(&world, "devbox"));
    }

    /// Without the configuration file, the daemon cannot tell which servers still owe a deletion.
    #[tokio::test(start_paused = true)]
    async fn only_when_the_configuration_file_is_there() {
        let world = World::watched(&["devbox"]).await;

        let config = world.network.config_path();
        let away = world.network.path("client/away");
        fs::rename(&config, &away).unwrap();

        delete_and_report(&world);
        sleep(SOON).await;
        assert!(has_copy(&world, "devbox"));

        let report = format!("{:?}", world.report().await);
        assert!(report.contains("config-missing"), "{report}");

        let error = expect_error(world.syncs.store_deletions().await, "config-missing");
        assert!(error.message.contains("config.toml"), "{error:?}");

        fs::rename(&away, &config).unwrap();
        sleep(schedule::LAST_RETRY).await;
        assert!(!has_copy(&world, "devbox"));
    }

    /// A command can arrive right after deletion, before the watch task has handled it.
    #[tokio::test(start_paused = true)]
    async fn before_a_command_that_comes_at_once() {
        for stops in [true, false] {
            let world = World::watched(&["devbox"]).await;
            delete_directory(&world);

            let error = if stops {
                world.syncs.stop(&name(SYNC)).await.err()
            } else {
                // Without `is_confirmed`, deleting a live sync would ask for confirmation instead of
                // reporting deletion.
                world.syncs.delete(name(SYNC), false, false).await.err()
            };

            let error = error.expect("the command succeeded");
            assert_eq!(error.code, "sync-not-found");
            assert!(error.message.contains("was deleted"), "{error:?}");

            sleep(SOON).await;
            assert!(!has_copy(&world, "devbox"));
        }
    }

    /// These commands are waiting on a slow login when the local directory is deleted.
    #[tokio::test(start_paused = true)]
    async fn during_a_command_that_then_fails() {
        for command in ["create", "start", "status", "verify"] {
            let world = World::watched(&["devbox"]).await;
            world.network.cut("devbox").await;
            world.network.set_delay("devbox", Duration::from_secs(8));

            let delete = async {
                sleep(Duration::from_secs(1)).await;
                delete_and_report(&world);
            };

            let run = async {
                let (syncs, name) = (&world.syncs, name(SYNC));
                match command {
                    "create" => world.create(&["devbox"], true).await.err(),
                    "start" => syncs.start(&name, true).await.err(),
                    "status" => syncs.status(name).await.err(),
                    _ => syncs.verify(&name, BTreeSet::new()).await.err(),
                }
            };

            let (error, ()) = tokio::join!(run, delete);
            let error = error.unwrap_or_else(|| panic!("`{command}` succeeded"));
            assert_eq!(error.code, "sync-not-found");
            assert!(error.message.contains("was deleted"), "{error:?}");

            world.network.set_delay("devbox", Duration::ZERO);
            sleep(schedule::LAST_RETRY).await;
            assert!(!has_copy(&world, "devbox"));
            assert_eq!(all_states(&world.syncs.list().await.unwrap()), []);
        }
    }

    /// The directory was deleted after the command took its turn and before the watch stopped.
    #[tokio::test(start_paused = true)]
    async fn during_the_end_of_the_watch() {
        for can_store in [true, false] {
            let world = World::watched(&["devbox"]).await;
            let key = key(&world.syncs, SYNC).await.unwrap();
            let turn = world.syncs.turn(&key.id).await;

            delete_directory(&world);
            world
                .syncs
                .set_state(&key, SyncState::Stopped)
                .await
                .unwrap();

            let config = world.network.config_path();
            let away = world.network.path("client/away");
            if !can_store {
                fs::rename(&config, &away).unwrap();
            }

            world.syncs.update_watch(&key).await;
            drop(turn);
            sleep(SOON).await;

            if !can_store {
                assert!(has_copy(&world, "devbox"));
                fs::rename(&away, &config).unwrap();
                sleep(schedule::FIRST_RETRY).await;
            }

            assert!(!has_copy(&world, "devbox"));
        }
    }

    /// Returning the path would let a script write into a server directory about to be deleted.
    #[tokio::test(start_paused = true)]
    async fn before_a_command_for_its_path() {
        let world = World::watched(&["devbox"]).await;
        delete_directory(&world);

        let error = expect_error(world.syncs.path(&name(SYNC), None).await, "sync-not-found");
        assert!(error.message.contains("was deleted"), "{error:?}");

        sleep(SOON).await;
        assert!(!has_copy(&world, "devbox"));
    }

    /// Later commands see `sync-not-found` explaining that the sync was deleted, rather than an unknown-name
    /// error.
    #[tokio::test(start_paused = true)]
    async fn and_later_commands_say_so() {
        let world = World::watched(&["devbox"]).await;
        delete_and_report(&world);
        sleep(SOON).await;

        let error = expect_error(world.syncs.status(name(SYNC)).await, "sync-not-found");
        assert!(error.message.contains("was deleted"), "{error:?}");
        assert!(error.hint.unwrap().contains("No action is needed"));
    }

    /// Removing files every 200 ms leaves no pause, so `LONGEST_WAIT` triggers flushes during the removal.
    #[tokio::test(start_paused = true)]
    async fn without_many_flushes_or_an_error_before() {
        let world = World::watched(&["devbox"]).await;
        let root = world.network.path(SYNC);

        let names: Vec<_> = (0..100).map(|number| number.to_string()).collect();
        for name in &names {
            world.edit(name, "content");
        }
        sleep(SOON).await;

        let before = world.automatic().await.unwrap().flush_count;
        for name in &names {
            fs::remove_file(root.join(name)).unwrap();
            let watchers = &world.network.watchers;
            watchers.report_change(name, ChangeKind::Removed);
            sleep(Duration::from_millis(200)).await;
            assert_eq!(world.automatic().await.unwrap().error, None);
        }

        let flush_count = world.automatic().await.unwrap().flush_count - before;
        assert!(flush_count <= 6, "{flush_count} flushes in 20 seconds");

        delete_and_report(&world);
        sleep(SOON).await;
        assert!(!has_copy(&world, "devbox"));
        assert_eq!(world.automatic().await, None);
        assert_eq!(world.network.login_count("devbox"), 1);
    }
}

/// A deleted directory must show as `Deleting`, not `LocalRootMissing`, whose hint would tell the user to
/// preserve files Yonder is already deleting.
#[tokio::test(start_paused = true)]
async fn is_never_listed_as_missing() {
    let world = World::watched(&["devbox"]).await;
    delete_directory(&world);

    let reports = world.syncs.list().await.unwrap();
    assert_eq!(all_states(&reports), [("devbox", State::Deleting)]);
    assert_eq!(reports.syncs[0].watching, None);

    sleep(SOON).await;
    assert!(!has_copy(&world, "devbox"));
}

#[tokio::test(start_paused = true)]
async fn is_the_reason_that_a_command_right_after_it_fails() {
    for flushes in [true, false] {
        let world = World::watched(&["devbox"]).await;
        delete_directory(&world);

        let error = if flushes {
            let names = FlushedSyncs::Named(BTreeSet::from([name(SYNC)]));
            world.syncs.flush(names, BTreeSet::new(), None).await.err()
        } else {
            world.syncs.status(name(SYNC)).await.err()
        };

        let error = error.expect("the command succeeded");
        assert_eq!(error.code, "sync-not-found");
        assert!(error.message.contains("was deleted"), "{error:?}");
    }
}

mod keeps_the_sync {
    use super::*;

    #[track_caller]
    fn expect_kept(world: &World) {
        assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
    }

    #[tokio::test(start_paused = true)]
    async fn when_the_directory_is_renamed() {
        let world = World::watched(&["devbox"]).await;

        let root = world.network.path(SYNC);
        let moved = world.network.path("moved");
        fs::rename(&root, &moved).unwrap();
        let watchers = &world.network.watchers;
        watchers.report(|| Notice::Ended(WatchError::RootGone));
        sleep(HOUR).await;
        expect_kept(&world);

        assert_eq!(
            states(&world.report().await),
            [("devbox", State::LocalRootMissing)]
        );

        fs::rename(&moved, &root).unwrap();
        sleep(schedule::LAST_RETRY).await;
        assert_eq!(world.report().await.watching, Some(Watching::On));

        delete_and_report(&world);
        sleep(SOON).await;
        assert!(!has_copy(&world, "devbox"));
    }

    /// Emptying the directory only flushes the file removals and keeps the sync.
    #[tokio::test(start_paused = true)]
    async fn when_the_directory_is_emptied() {
        let world = World::watched(&["devbox"]).await;

        fs::remove_file(world.network.path("my-project/file")).unwrap();
        let watchers = &world.network.watchers;
        watchers.report_change("file", ChangeKind::Removed);
        sleep(HOUR).await;
        assert!(has_copy(&world, "devbox"));
        assert_eq!(
            states(&world.report().await),
            [("devbox", State::Connected)]
        );
    }

    /// `create` checks for deleted directories, but must not delete a sync that was not watched.
    #[tokio::test(start_paused = true)]
    async fn when_nobody_watches_it() {
        for is_stopped in [true, false] {
            let world = World::watched(&["devbox"]).await;

            if is_stopped {
                world.stop().await;
            } else {
                world.syncs.start(&name(SYNC), false).await.unwrap();
            }

            delete_directory(&world);
            world.report().await;
            create_directory(&world);

            let created = world.create(&["devbox"], true).await;
            expect_error(created, "local-root-missing");

            sleep(HOUR).await;
            expect_kept(&world);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn when_the_watch_has_failed() {
        let world = World::watched(&["devbox"]).await;

        let failure = WatchError::Failed("reason".to_owned());
        let watchers = &world.network.watchers;
        watchers.set_error(Some(failure.clone()));
        watchers.report(|| Notice::Ended(failure.clone()));
        sleep(SOON).await;

        delete_directory(&world);
        world.report().await;
        sleep(HOUR).await;
        expect_kept(&world);
    }

    #[tokio::test(start_paused = true)]
    async fn when_the_daemon_did_not_run() {
        let mut world = World::watched(&["devbox"]).await;
        world.stop_watching().await;
        delete_directory(&world);

        world.restart().await;
        world.report().await;
        sleep(HOUR).await;
        expect_kept(&world);
    }
}

mod is_done_later {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn on_a_server_that_is_away() {
        let world = World::watched(&["buildbox", "devbox"]).await;
        take_away(&world, "devbox").await;

        delete_and_report(&world);
        sleep(SOON).await;
        assert!(!has_copy(&world, "buildbox"));

        let report = world.report().await;
        assert_eq!(states(&report), [("devbox", State::Deleting)]);
        assert!(report.directory.unwrap().ends_with(SYNC));

        sleep(HOUR).await;
        world.network.set("devbox", Condition::Up);
        sleep(schedule::LAST_RETRY).await;
        assert!(!has_copy(&world, "devbox"));
    }

    /// Retry backoff has grown by this point, so a command reaching the server triggers the deletion
    /// immediately.
    #[tokio::test(start_paused = true)]
    async fn as_soon_as_a_command_reaches_the_server() {
        let world = World::watched(&["devbox"]).await;
        take_away(&world, "devbox").await;
        delete_and_report(&world);
        sleep(HOUR).await;

        world.network.set("devbox", Condition::Up);
        world.syncs.list().await.unwrap();
        sleep(Duration::from_secs(1)).await;
        assert!(!has_copy(&world, "devbox"));
    }

    /// Logging in can require touching a security key, so the daemon waits for a command after a restart.
    #[tokio::test(start_paused = true)]
    async fn after_a_restart_only_when_a_command_has_reached_the_server() {
        let mut world = World::watched(&["devbox"]).await;
        take_away(&world, "devbox").await;
        delete_and_report(&world);
        sleep(SOON).await;

        world.network.set("devbox", Condition::Up);
        let login_count = world.network.login_count("devbox");
        world.restart().await;
        sleep(HOUR).await;
        assert_eq!(world.network.login_count("devbox"), login_count);

        // Hold deletions so `list` can observe `State::Deleting` before the deletion finishes.
        world.network.hold_deletions("devbox", true);
        let reports = world.syncs.list().await.unwrap();
        assert_eq!(all_states(&reports), [("devbox", State::Deleting)]);
        assert!(has_copy(&world, "devbox"));

        world.network.hold_deletions("devbox", false);
        sleep(Duration::from_secs(1)).await;
        assert!(!has_copy(&world, "devbox"));
        assert!(world.syncs.list().await.unwrap().syncs.is_empty());
    }

    /// Commands keep reaching the server while deletions are refused, and retries must still back off.
    #[tokio::test(start_paused = true)]
    async fn when_the_server_refuses_it_for_a_while() {
        static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);

        let world = World::watched(&["devbox"]).await;
        let refusing = Condition::Answers(|request| {
            if let Request::DeleteSync(_) = request {
                ATTEMPTS.fetch_add(1, Ordering::Relaxed);
            }
            refuse_deletion(request)
        });
        world.network.set("devbox", refusing);
        world.network.cut("devbox").await;

        delete_and_report(&world);
        sleep(SOON).await;

        for _ in 0..120 {
            let report = world.report().await;
            assert_eq!(states(&report), [("devbox", State::Deleting)]);
            sleep(Duration::from_secs(1)).await;
        }

        // After about 0, 15, 45 and 105 seconds.
        assert_eq!(ATTEMPTS.load(Ordering::Relaxed), 4);

        world.network.set("devbox", Condition::Up);
        world.network.cut("devbox").await;
        sleep(schedule::LAST_RETRY).await;
        assert!(!has_copy(&world, "devbox"));
    }

    /// Status and list must surface the server's refusal reason so the user knows what blocks deletion.
    #[tokio::test(start_paused = true)]
    async fn with_the_reason_of_the_last_failure() {
        let world = World::watched(&["devbox"]).await;

        world
            .network
            .set("devbox", Condition::Answers(refuse_deletion));
        world.network.cut("devbox").await;

        delete_and_report(&world);
        sleep(SOON).await;

        let error = expect_error(world.syncs.status(name(SYNC)).await, "sync-not-found");
        let error = format!("{error:?}");
        assert!(error.contains("a program still runs"), "{error}");
        assert!(!error.contains("No action is needed"), "{error}");

        let report = format!("{:?}", world.report().await);
        assert!(report.contains("a program still runs"), "{report}");
    }
}

/// Even after the server deletes the copy, the daemon keeps reporting it until the registry update succeeds.
#[tokio::test(start_paused = true)]
async fn is_reported_until_its_end_is_stored() {
    let world = World::watched(&["devbox"]).await;

    let stored = world.network.path("client/syncs.json");
    let is_deletion = |request: &Request| matches!(request, Request::DeleteSync(_));
    world.network.before("devbox", is_deletion, move || {
        fs::remove_file(&stored).unwrap();
        fs::create_dir_all(stored.join("in the way")).unwrap();
    });

    delete_and_report(&world);
    sleep(SOON).await;
    assert!(!has_copy(&world, "devbox"));

    let report = format!("{:?}", world.report().await);
    assert!(report.contains("state-unavailable"), "{report}");
}

/// Editors and Yonder can briefly leave `config.toml` absent while replacing it.
#[tokio::test(start_paused = true)]
async fn outlasts_a_moment_without_a_configuration_file() {
    let world = World::watched(&["devbox"]).await;
    take_away(&world, "devbox").await;
    delete_and_report(&world);
    sleep(SOON).await;

    let config = world.network.config_path();
    let away = world.network.path("client/away");
    fs::rename(&config, &away).unwrap();
    world.syncs.list().await.unwrap();
    fs::rename(&away, &config).unwrap();

    world.network.set("devbox", Condition::Up);
    sleep(HOUR).await;
    assert!(!has_copy(&world, "devbox"));
}

/// After a refused login, Yonder waits for `yonder server check` rather than retrying automatically.
#[tokio::test(start_paused = true)]
async fn waits_for_the_user_after_a_refused_login() {
    let world = World::watched(&["devbox"]).await;
    world.network.set("devbox", Condition::RefusesLogins);
    world.network.cut("devbox").await;
    delete_and_report(&world);
    sleep(SOON).await;

    let error = expect_error(world.syncs.status(name(SYNC)).await, "sync-not-found");
    let hint = error.hint.unwrap();
    assert!(hint.contains("`yonder server check devbox`"), "{hint}");
    assert!(
        !hint.contains("retries the deletion automatically"),
        "{hint}"
    );
}

/// Once a server is removed or its route changes, the old deletion is cancelled so it cannot affect another
/// machine.
mod is_not_owed_any_more {
    use super::*;

    /// Returns a world where `devbox` still owes a deletion for the deleted sync.
    async fn with_owed_deletion() -> World {
        let network = network(&["buildbox", "devbox", "restored"]);
        network.configure(&["buildbox", "devbox"]);
        fs::write(network.path("my-project/file"), "content").unwrap();

        let syncs = network.syncs();
        let world = World { network, syncs };
        world.create(&["buildbox", "devbox"], true).await.unwrap();
        sleep(SOON).await;

        take_away(&world, "devbox").await;
        delete_and_report(&world);
        sleep(SOON).await;
        assert!(!has_copy(&world, "buildbox"));

        world
    }

    async fn expect_orphan(world: &World, root: &str) {
        sleep(HOUR).await;
        assert!(has_copy(world, root));
        assert_eq!(states(&world.report().await), [("devbox", State::Orphan)]);

        sleep(HOUR).await;
        assert!(has_copy(world, root));
    }

    #[tokio::test(start_paused = true)]
    async fn when_the_server_was_removed_for_a_moment() {
        let world = with_owed_deletion().await;
        let change = async || world.syncs.server_changed(&server("devbox")).await.unwrap();

        world.network.configure(&["buildbox"]);
        change().await;
        sleep(Duration::from_secs(5)).await;

        world.network.set("devbox", Condition::Up);
        world.network.configure(&["buildbox", "devbox"]);
        change().await;
        expect_orphan(&world, "devbox").await;
    }

    #[tokio::test(start_paused = true)]
    async fn when_the_name_leads_there_in_another_way() {
        for (from, to, root) in [
            (
                "destination = \"devbox\"",
                "destination = \"restored\"",
                "restored",
            ),
            ("/srv/yonder", "/srv/restored", "devbox"),
            ("/srv/yonder\"", "/srv/yonder\"\nssh = \"other\"", "devbox"),
            (
                "/srv/yonder\"",
                "/srv/yonder\"\nremote_command = \"other\"",
                "devbox",
            ),
        ] {
            let world = with_owed_deletion().await;

            let restored = world.network.path("restored");
            fs::remove_dir(&restored).unwrap();
            copy_directory(&world.network.path("devbox"), &restored);
            world.network.set("devbox", Condition::Up);

            let config = fs::read_to_string(world.network.config_path()).unwrap();
            fs::write(world.network.config_path(), config.replace(from, to)).unwrap();

            world.syncs.server_changed(&server("devbox")).await.unwrap();
            expect_orphan(&world, root).await;
        }
    }

    /// Changing a non-routing option like `exec_ready` must not cancel the owed deletion.
    #[tokio::test(start_paused = true)]
    async fn but_still_is_after_a_change_that_leads_to_the_same_place() {
        let world = with_owed_deletion().await;

        let path = world.network.config_path();
        let config = fs::read_to_string(&path)
            .unwrap()
            .replace("/srv/yonder\"", "/srv/yonder\"\nexec_ready = 1");
        fs::write(path, config).unwrap();

        world.network.set("devbox", Condition::Up);
        world.syncs.server_changed(&server("devbox")).await.unwrap();
        sleep(HOUR).await;
        assert!(!has_copy(&world, "devbox"));
    }

    #[tokio::test(start_paused = true)]
    async fn when_the_server_was_removed_during_the_login() {
        for keeps_file in [true, false] {
            let world = with_owed_deletion().await;

            world.network.set_delay("devbox", Duration::from_secs(8));
            world.network.set("devbox", Condition::Up);
            let login_count = world.network.login_count("devbox");
            while world.network.login_count("devbox") == login_count {
                sleep(Duration::from_secs(1)).await;
            }

            // Remove the server as `yonder server remove` does, or delete the configuration file.
            if keeps_file {
                world.network.configure(&["buildbox"]);
            } else {
                fs::remove_file(world.network.config_path()).unwrap();
            }

            world.syncs.server_changed(&server("devbox")).await.unwrap();
            sleep(HOUR).await;
            assert!(has_copy(&world, "devbox"));
        }
    }
}

mod leaves_the_path_and_the_name_for_a_new_sync {
    use super::*;

    /// `create` can arrive before any watcher notice of the deletion.
    #[tokio::test(start_paused = true)]
    async fn at_once() {
        let world = World::watched(&["devbox"]).await;
        delete_directory(&world);
        create_directory(&world);

        let created = world.create(&["devbox"], true).await.unwrap();
        assert!(created.is_new);
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file"), None);
        assert_eq!(world.on("devbox", "other").as_deref(), Some("other"));
    }

    /// `store_deletions` persists pending deletions on shutdown because the next daemon cannot tell a
    /// deletion from a rename.
    #[tokio::test(start_paused = true)]
    async fn after_a_restart_that_comes_before_any_report() {
        let mut world = World::watched(&["devbox"]).await;
        delete_directory(&world);
        create_directory(&world);

        let caches = || fs::read_dir(world.network.path("client/scan-cache")).unwrap();
        assert_eq!(caches().count(), 1);
        world.syncs.store_deletions().await.unwrap();
        assert_eq!(caches().count(), 0);

        world.stop_watching().await;
        world.restart().await;
        world.create(&["devbox"], true).await.unwrap();
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file"), None);
        assert_eq!(world.on("devbox", "other").as_deref(), Some("other"));
    }

    #[tokio::test(start_paused = true)]
    async fn with_another_name() {
        let world = World::watched(&["devbox"]).await;
        delete_directory(&world);
        create_directory(&world);

        let servers = BTreeSet::from([server("devbox")]);
        let directory = world.network.path(SYNC);
        world
            .syncs
            .create(NewSync {
                name: name("other"),
                directory,
                servers,
                is_watched: true,
                base: None,
                skipped: None,
            })
            .await
            .unwrap();

        sleep(SOON).await;
        assert!(!has_copy(&world, "devbox"));
        assert!(world.network.path("devbox/other/other").exists());
    }

    #[tokio::test(start_paused = true)]
    async fn with_another_path() {
        let world = World::watched(&["devbox"]).await;
        delete_directory(&world);
        let other = world.network.path("other");
        fs::create_dir(&other).unwrap();

        let servers = BTreeSet::from([server("devbox")]);
        let created = world
            .syncs
            .create(NewSync {
                name: name(SYNC),
                directory: other,
                servers,
                is_watched: true,
                base: None,
                skipped: None,
            })
            .await
            .unwrap();
        assert!(created.is_new);
        assert_eq!(world.on("devbox", "file"), None);
    }

    #[tokio::test(start_paused = true)]
    async fn while_a_server_of_the_old_one_is_away() {
        let world = World::watched(&["buildbox", "devbox"]).await;
        take_away(&world, "devbox").await;
        delete_directory(&world);
        create_directory(&world);
        world.create(&["buildbox"], true).await.unwrap();

        world.network.set("devbox", Condition::Up);
        sleep(HOUR).await;
        assert!(!has_copy(&world, "devbox"));
        assert_eq!(world.on("buildbox", "other").as_deref(), Some("other"));
    }

    /// `create` retries the owed deletion immediately instead of waiting for the daemon's retry backoff.
    #[tokio::test(start_paused = true)]
    async fn as_soon_as_a_server_can_delete_the_old_one() {
        let world = World::watched(&["devbox"]).await;
        world
            .network
            .set("devbox", Condition::Answers(refuse_deletion));
        world.network.cut("devbox").await;

        delete_and_report(&world);
        sleep(HOUR).await;

        create_directory(&world);
        let error = expect_error(world.create(&["devbox"], true).await, "server-failed");
        assert!(error.message.contains("older sync"), "{error:?}");

        world.network.set("devbox", Condition::Up);
        world.network.cut("devbox").await;
        world.create(&["devbox"], true).await.unwrap();

        // Ensure no stale `DeleteSync` is sent after the new sync is created.
        let is_sent = Arc::new(AtomicBool::new(false));
        let is_deletion = |request: &Request| matches!(request, Request::DeleteSync(_));
        world.network.before("devbox", is_deletion, {
            let is_sent = Arc::clone(&is_sent);
            move || is_sent.store(true, Ordering::Relaxed)
        });

        sleep(HOUR).await;
        assert!(!is_sent.load(Ordering::Relaxed));
        assert_eq!(world.on("devbox", "file"), None);
        assert_eq!(world.on("devbox", "other").as_deref(), Some("other"));
    }

    /// A server can take arbitrarily long to delete a large copy, so `create` waits for the in-flight
    /// deletion instead of sending a second one.
    #[tokio::test(start_paused = true)]
    async fn after_a_deletion_that_runs_already() {
        static ASKED: AtomicUsize = AtomicUsize::new(0);

        let world = World::watched(&["devbox"]).await;
        let busy = Condition::Answers(|request| match request {
            Request::DeleteSync(_) => {
                ASKED.fetch_add(1, Ordering::Relaxed);
                Vec::new()
            }
            request => refuse_deletion(request),
        });
        world.network.set("devbox", busy);
        world.network.cut("devbox").await;

        delete_and_report(&world);
        sleep(SOON).await;
        create_directory(&world);

        let finish = async {
            sleep(Duration::from_secs(60)).await;
            assert_eq!(ASKED.load(Ordering::Relaxed), 1);
            world.network.set("devbox", Condition::Up);
            world.network.cut("devbox").await;
        };

        let (created, ()) = tokio::join!(world.create(&["devbox"], true), finish);
        created.unwrap();
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file"), None);
        assert_eq!(world.on("devbox", "other").as_deref(), Some("other"));
    }

    #[tokio::test(start_paused = true)]
    async fn whatever_other_deleted_directories_wait_for() {
        let world = World::watched(&["devbox", "stuck"]).await;
        let other = world.network.path("other");
        fs::create_dir(&other).unwrap();

        world
            .network
            .set("stuck", Condition::Answers(|_| Vec::new()));
        world.network.cut("stuck").await;

        let verification = tokio::spawn({
            let syncs = Arc::clone(&world.syncs);
            async move { syncs.verify(&name(SYNC), BTreeSet::new()).await }
        });
        sleep(Duration::from_secs(1)).await;

        delete_directory(&world);
        let servers = BTreeSet::from([server("devbox")]);
        let started = Instant::now();
        world
            .syncs
            .create(NewSync {
                name: name("other"),
                directory: other,
                servers,
                is_watched: true,
                base: None,
                skipped: None,
            })
            .await
            .unwrap();

        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(!verification.is_finished());
        verification.abort();
    }
}

/// Tests using a real OS watcher in real time.
mod seen_by_a_real_watcher {
    use super::*;

    /// Creates a watched sync for `parent/my-project` with a real watcher and waits for the first flush.
    async fn watched() -> World {
        let network = Network::new(&["devbox"]);
        let root = network.path("parent/my-project");
        fs::create_dir_all(root.join("directory")).unwrap();
        fs::write(root.join("directory/file"), "content").unwrap();

        let syncs = network.syncs_with(watch_with_notify());
        let world = World { network, syncs };
        create(&world).await;

        let first_flush = async {
            while world.automatic().await.is_none() {
                sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(Duration::from_secs(20), first_flush)
            .await
            .expect("nothing copied the files");

        world
    }

    async fn create(world: &World) {
        let servers = BTreeSet::from([server("devbox")]);
        let root = world.network.path("parent/my-project");
        let created = world
            .syncs
            .create(NewSync {
                name: name(SYNC),
                directory: root,
                servers,
                is_watched: true,
                base: None,
                skipped: None,
            })
            .await
            .unwrap();
        assert!(created.is_new);
    }

    async fn expect_deleted(world: &World) {
        let deletion = async {
            while has_copy(world, "devbox") {
                sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(Duration::from_secs(20), deletion)
            .await
            .expect("the server still has the sync");
    }

    #[tokio::test]
    async fn deletes_the_sync_with_a_directory_whose_path_is_free_at_once() {
        let world = watched().await;
        let root = world.network.path("parent/my-project");
        fs::remove_dir_all(&root).unwrap();
        fs::create_dir(&root).unwrap();
        expect_deleted(&world).await;
    }

    #[tokio::test]
    async fn deletes_the_sync_with_the_parent_of_its_directory() {
        let world = watched().await;
        fs::remove_dir_all(world.network.path("parent")).unwrap();
        expect_deleted(&world).await;
    }

    #[tokio::test]
    async fn keeps_the_sync_after_a_rename() {
        let world = watched().await;
        let root = world.network.path("parent/my-project");
        fs::rename(root, world.network.path("moved")).unwrap();

        // Trigger a check because Windows does not emit a watcher event when the root directory is renamed.
        world.report().await;
        sleep(3 * schedule::PAUSE).await;
        assert!(world.on("devbox", "directory/file").is_some());
        assert_eq!(
            states(&world.report().await),
            [("devbox", State::LocalRootMissing)]
        );
    }

    /// On Unix, the OS delays reporting the root's deletion while another process has it as its working
    /// directory.
    #[cfg(unix)]
    #[tokio::test]
    async fn deletes_the_sync_while_a_program_is_in_the_directory() {
        let world = watched().await;
        let root = world.network.path("parent/my-project");
        let mut program = std::process::Command::new("sleep")
            .arg("60")
            .current_dir(&root)
            .spawn()
            .unwrap();

        fs::remove_dir_all(&root).unwrap();
        expect_deleted(&world).await;

        program.kill().unwrap();
        program.wait().unwrap();
    }

    #[tokio::test]
    async fn follows_the_worktrees_of_git() {
        let world = watched().await;

        let git = |arguments: &str| {
            let output = std::process::Command::new("git")
                .args(["-c", "user.name=name", "-c", "user.email=name@example.com"])
                .args(arguments.split(' '))
                .current_dir(world.network.path("repository"))
                // Isolate git from user and system config (for example commit signing).
                .env("HOME", world.network.path("repository"))
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .output()
                .unwrap();
            assert!(output.status.success(), "{arguments}: {output:?}");
        };

        world.syncs.delete(name(SYNC), false, true).await.unwrap();
        fs::remove_dir_all(world.network.path("parent/my-project")).unwrap();

        fs::create_dir(world.network.path("repository")).unwrap();
        git("init -q");
        git("commit -q --allow-empty -m first");
        git("worktree add -q ../parent/my-project");
        create(&world).await;

        git("worktree remove ../parent/my-project");
        git("worktree add -q --force ../parent/my-project");
        create(&world).await;

        git("worktree move ../parent/my-project ../moved");
        world.report().await;
        sleep(3 * schedule::PAUSE).await;
        assert!(has_copy(&world, "devbox"));
    }
}

/// Windows reports a drive or a share that it cannot reach like a path that does not exist.
#[cfg(windows)]
#[tokio::test(start_paused = true)]
async fn a_directory_on_a_drive_that_cannot_be_reached_is_not_deleted() {
    let mut world = World::watched(&["devbox"]).await;
    world.stop_watching().await;

    let stored = world.network.path("client/syncs.json");
    let mut content: serde_json::Value =
        serde_json::from_slice(&fs::read(&stored).unwrap()).unwrap();
    content["syncs"]["my-project"]["directory"]["path"] =
        r"\\?\UNC\localhost\no-such-share\my-project".into();
    fs::write(stored, content.to_string()).unwrap();

    world.restart().await;
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));

    let error = world.flush().await.error.unwrap();
    assert_eq!(error.code, "local-root-unreadable");
    assert!(!error.hint.unwrap().contains("sync delete"));
    assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
}
