//! Adding and removing servers on an existing sync without disturbing copies on other servers.

use std::{path::PathBuf, pin::pin};

use super::{a_replaced_sync::wait_times, *};
use crate::daemon::syncs::tests::states;

const BOTH: [&str; 2] = ["buildbox", "devbox"];

/// Returns a world configured with both servers, where the sync is watched and initially copied to `servers`.
async fn watched_on(servers: &[&str]) -> World {
    let world = World::new(&BOTH);
    world.create(servers, true).await.unwrap();
    sleep(SOON).await;
    world
}

/// Runs an operation on the sync: `"add"` adds the missing server, `"delete"` deletes the sync, and any other
/// string removes that server.
async fn change(world: &World, what: &str) -> Result<(), CliError> {
    let servers = match what {
        "add" => return world.create(&BOTH, true).await.map(drop),
        "delete" => BTreeSet::new(),
        on => BTreeSet::from([server(on)]),
    };

    world
        .syncs
        .delete_on(name("my-project"), servers, false, true)
        .await
        .map(drop)
}

/// Calls `create` with the new local directory and `buildbox` as the only server.
async fn create_after_rename(
    world: &World,
    directory: &str,
    is_watched: bool,
) -> Result<(), CliError> {
    let name = name("my-project");
    let directory = world.network.path(directory);
    let servers = BTreeSet::from([server("buildbox")]);

    world
        .syncs
        .create(NewSync {
            name,
            directory,
            servers,
            is_watched,
            keeps_remote: false,
            base: None,
            skipped: None,
        })
        .await
        .map(drop)
}

/// Renames the local directory `my-project` to `directory` and returns its new path.
fn rename_directory(world: &World, directory: &str) -> PathBuf {
    let renamed = world.network.path(directory);
    fs::rename(world.network.path("my-project"), &renamed).unwrap();
    renamed
}

/// Swaps the two servers in the configuration, and restarts the daemon.
async fn swap_servers(world: &mut World) {
    let config = fs::read_to_string(world.network.config_path())
        .unwrap()
        .replace("\"devbox\"", "\"other\"")
        .replace("\"buildbox\"", "\"devbox\"")
        .replace("\"other\"", "\"buildbox\"");
    fs::write(world.network.config_path(), config).unwrap();

    for on in BOTH {
        world.network.cut_if_connected(on).await;
    }
    world.restart().await;
}

/// Waits for pending work to settle, asserts the copies on disk and in `list` match the registry, and returns
/// the remaining servers.
async fn expect_settled(world: &World) -> Vec<&'static str> {
    // Trigger a command so the daemon connects to any servers with pending work.
    world.syncs.list().await.unwrap();
    sleep(HOUR).await;

    let registry = world.syncs.registry.lock().await.syncs().clone();
    let sync = registry.get(&name("my-project"));
    let is_on = |on: &&str| sync.is_some_and(|sync| sync.servers.contains_key(&server(on)));

    for on in BOTH {
        assert_eq!(world.on(on, "file").is_some(), is_on(&on), "{on}");
    }

    let servers: Vec<_> = BOTH.into_iter().filter(is_on).collect();
    let expected_states: Vec<_> = servers
        .iter()
        .map(|on| ("my-project", *on, State::Connected))
        .collect();
    let reports = world.syncs.list().await.unwrap();
    assert_eq!(states(&reports), expected_states);

    servers
}

/// Asserts that `buildbox` is `Connected` and `devbox` is `Deleting`.
async fn expect_deleting(world: &World) {
    world.syncs.list().await.unwrap();
    // The daemon flushes as soon as it is connected.
    sleep(SOON).await;
    let reports = world.syncs.list().await.unwrap();
    let states: Vec<_> = states(&reports).iter().map(|(.., state)| *state).collect();
    assert_eq!(states, [State::Connected, State::Deleting]);
}

/// Returns the expected server set after applying `what` to `servers`.
fn after(servers: &[&'static str], what: &str) -> Vec<&'static str> {
    match what {
        "add" => BOTH.to_vec(),
        "delete" => Vec::new(),
        _ => servers.iter().copied().filter(|on| *on != what).collect(),
    }
}

#[tokio::test(start_paused = true)]
async fn two_changes_at_once_end_like_one_after_the_other() {
    for (servers, first, second) in [
        (&BOTH[..], "buildbox", "devbox"),
        (&BOTH, "devbox", "add"),
        (&BOTH, "devbox", "delete"),
        (&BOTH, "delete", "devbox"),
        (&BOTH[..1], "add", "delete"),
        (&BOTH[..1], "delete", "add"),
    ] {
        for count in 1.. {
            let world = watched_on(servers).await;
            let mut command = pin!(change(&world, first));
            if !wait_times(command.as_mut(), count).await {
                break;
            }

            let results = tokio::join!(command, change(&world, second));
            let settled = expect_settled(&world).await;

            let expected = match results {
                (Ok(()), Ok(())) => vec![
                    after(&after(servers, first), second),
                    after(&after(servers, second), first),
                ],
                (Ok(()), Err(_)) => vec![after(servers, first)],
                (Err(_), Ok(())) => vec![after(servers, second)],
                errors => panic!("{errors:?}"),
            };

            assert!(
                expected.contains(&settled),
                "{first}, {second}: {settled:?}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_change_is_finished_after_the_daemon_was_killed() {
    for (servers, what) in [(&BOTH[..], "devbox"), (&BOTH[..1], "add")] {
        for count in 1.. {
            let mut world = watched_on(servers).await;
            let is_killed = wait_times(pin!(change(&world, what)), count).await;

            world.restart().await;
            if what == "add" {
                // The user retries the interrupted `add` command.
                change(&world, what).await.unwrap();
            }

            let settled = expect_settled(&world).await;
            if !is_killed {
                assert_eq!(settled, after(servers, what));
                break;
            }

            assert!([after(servers, what), servers.to_vec()].contains(&settled));
        }
    }
}

mod removal {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn deletes_only_the_copy_on_that_server() {
        let world = watched_on(&BOTH).await;

        let servers = BTreeSet::from([server("devbox")]);
        let deleted = world
            .syncs
            .delete_on(name("my-project"), servers, false, false)
            .await;
        let error = expect_error(deleted, "confirmation-required");
        assert!(error.message.contains("devbox") && !error.message.contains("buildbox"));

        change(&world, "devbox").await.unwrap();
        assert_eq!(world.on("devbox", "file"), None);
        assert!(world.syncs.cache(&world.registered().await).exists());

        sleep(SOON).await;
        world.edit("file", "new");
        sleep(SOON).await;
        assert_eq!(world.on("buildbox", "file").as_deref(), Some("new"));
        assert_eq!(expect_settled(&world).await, ["buildbox"]);
        assert!(world.automatic().await.is_none());

        expect_error(change(&world, "devbox").await, "usage");
        let error = expect_error(change(&world, "buildbox").await, "usage");
        assert!(error.message.contains("`yonder sync delete my-project`"));
    }

    #[tokio::test(start_paused = true)]
    async fn refuses_a_flush_to_that_server_that_waited() {
        let world = watched_on(&BOTH).await;
        let turn = world.syncs.lone_turn(&name("my-project")).await;

        let flush = async {
            sleep(SOON).await;
            world.flush().await.error.unwrap().code
        };
        let end_turn = async {
            sleep(2 * SOON).await;
            drop(turn);
        };

        let (deleted, code, ()) = tokio::join!(change(&world, "devbox"), flush, end_turn);
        deleted.unwrap();
        assert_eq!(code, "usage");
    }

    #[tokio::test(start_paused = true)]
    async fn waits_for_a_server_that_was_skipped_until_it_leaves_the_configuration() {
        for is_gone_for_good in [false, true] {
            let mut world = watched_on(&BOTH).await;
            world.network.set("devbox", Condition::Down);
            world.network.cut("devbox").await;

            expect_error(change(&world, "devbox").await, "server-unreachable");
            assert_eq!(world.registered().await.servers.len(), 2);

            let delete = |is_confirmed| {
                let servers = BTreeSet::from([server("devbox")]);
                let name = name("my-project");
                world.syncs.delete_on(name, servers, true, is_confirmed)
            };

            expect_error(delete(false).await, "confirmation-required");

            let deletion = delete(true).await.unwrap();
            assert_eq!(deletion.skipped, [server("devbox")]);
            assert_eq!(deletion.owing, [server("devbox")]);
            assert_eq!(deletion.remaining, [server("buildbox")]);

            world.restart().await;
            expect_deleting(&world).await;

            if is_gone_for_good {
                world.network.configure(&["buildbox"]);
                world.syncs.server_changed(&server("devbox")).await.unwrap();
                assert_eq!(states(&world.syncs.list().await.unwrap()).len(), 1);
                world.network.configure(&BOTH);
            }

            world.network.set("devbox", Condition::Up);
            world.syncs.list().await.unwrap();
            sleep(HOUR).await;
            assert_eq!(world.on("devbox", "file").is_some(), is_gone_for_good);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn promises_nothing_for_a_server_that_left_the_configuration_before() {
        let world = watched_on(&BOTH).await;
        world.network.configure(&["buildbox"]);

        let servers = BTreeSet::from([server("devbox")]);
        let deletion = world
            .syncs
            .delete_on(name("my-project"), servers, true, true)
            .await
            .unwrap();
        assert_eq!(deletion.skipped, [server("devbox")]);
        assert_eq!(deletion.owing, []);
        assert!(world.on("devbox", "file").is_some());

        // Once the server returns to the configuration, its copy shows up as an orphan.
        world.network.configure(&BOTH);
        let reports = world.syncs.list().await.unwrap();
        assert!(states(&reports).contains(&("my-project", "devbox", State::Orphan)));

        world
            .syncs
            .delete_orphan(name("my-project"), server("devbox"), true)
            .await
            .unwrap();

        change(&world, "add").await.unwrap();
        assert_eq!(expect_settled(&world).await, BOTH);
    }

    /// Removing a server clears its base sync, unseen restored paths and automatic-flush history.
    #[tokio::test(start_paused = true)]
    async fn forgets_what_belonged_to_the_copy() {
        let world = watched_on(&BOTH).await;

        let key = key(&world.syncs, "my-project").await.unwrap();
        let on = server("devbox");
        let setup = world.syncs.change(move |content| {
            let sync = content.sync_mut(&key).unwrap();
            sync.base.insert(on.clone(), sync.copy(&key.name, &on));
            sync.unseen.insert(on, Default::default());
        });
        setup.await.unwrap();
        assert!(world.automatic().await.is_some());

        change(&world, "devbox").await.unwrap();
        assert!(world.automatic().await.is_none());
        let sync = world.registered().await;
        assert!(sync.base.is_empty() && sync.unseen.is_empty(), "{sync:?}");
    }

    /// Each server copy has its own ID, so removing a server whose destination now points to another server
    /// leaves that other copy intact.
    #[tokio::test(start_paused = true)]
    async fn leaves_the_copy_of_another_server_alone_that_got_the_name() {
        let mut world = watched_on(&BOTH).await;

        let config = fs::read_to_string(world.network.config_path())
            .unwrap()
            .replace("\"devbox\"", "\"buildbox\"");
        fs::write(world.network.config_path(), config).unwrap();
        world.restart().await;
        world.network.cut_if_connected("buildbox").await;

        change(&world, "devbox").await.unwrap();
        assert!(world.on("buildbox", "file").is_some());
        assert_eq!(world.registered().await.servers.len(), 1);
    }

    /// Removing one server counts as a command for the sync's remaining servers, so the daemon connects to
    /// them automatically.
    #[tokio::test(start_paused = true)]
    async fn goes_on_with_a_server_that_no_command_has_tried() {
        let mut world = watched_on(&BOTH).await;
        world.restart().await;

        change(&world, "devbox").await.unwrap();
        sleep(SOON).await;

        world.edit("file", "new");
        sleep(SOON).await;
        assert_eq!(world.on("buildbox", "file").as_deref(), Some("new"));
    }

    /// When the configuration swaps the two servers, neither server holds the copy ID expected for its name.
    #[tokio::test(start_paused = true)]
    async fn names_the_servers_that_did_not_have_the_copy() {
        let mut world = watched_on(&BOTH).await;

        swap_servers(&mut world).await;

        let reports = world.syncs.list().await.unwrap();
        let expected = BOTH.map(|on| ("my-project", on, State::InUse));
        assert_eq!(states(&reports), expected);

        let deletion = world
            .syncs
            .delete(name("my-project"), false, true)
            .await
            .unwrap();
        assert_eq!(deletion.missing, BOTH.map(server));
        assert!(deletion.deleted.is_empty());

        for on in BOTH {
            assert!(world.on(on, "file").is_some());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn leaves_a_copy_alone_that_was_added_meanwhile() {
        let world = watched_on(&["buildbox"]).await;
        change(&world, "add").await.unwrap();

        // Pause the first removal once it has checked the sync's servers and is probing `devbox`.
        let is_check = |request: &Request| matches!(request, Request::OpenRoot { .. });
        let (ask, asked) = tokio::sync::oneshot::channel();
        let on_check = move || ask.send(()).unwrap();
        world.network.before("devbox", is_check, on_check);

        let mut command = pin!(change(&world, "devbox"));
        tokio::select! {
            // Stop polling `command` as soon as the probe fires.
            biased;
            asked = asked => asked.unwrap(),
            result = &mut command => panic!("{result:?}"),
        }

        change(&world, "devbox").await.unwrap();
        change(&world, "add").await.unwrap();
        let output = world.network.path("devbox/my-project/output");
        fs::write(&output, "").unwrap();

        expect_error(command.await, "usage");
        assert_eq!(expect_settled(&world).await, BOTH);
        assert!(output.exists());
    }

    #[tokio::test(start_paused = true)]
    async fn that_is_owed_comes_before_the_server_is_added_again() {
        let mut world = watched_on(&BOTH).await;
        fs::write(world.network.path("devbox/my-project/output"), "").unwrap();
        world.network.hold_deletions("devbox", true);

        let removed = tokio::time::timeout(SOON, change(&world, "devbox"));
        assert!(removed.await.is_err());
        expect_deleting(&world).await;

        world.restart().await;
        world.network.hold_deletions("devbox", false);
        change(&world, "add").await.unwrap();
        assert_eq!(expect_settled(&world).await, BOTH);
        assert_eq!(world.on("devbox", "output"), None);
    }
}

mod addition {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn copies_to_the_new_server_before_the_other_one_has_answered() {
        let world = watched_on(&["buildbox"]).await;
        world.network.set("buildbox", Condition::Hangs);
        world.network.cut("buildbox").await;

        let mut added = pin!(change(&world, "add"));
        assert!(tokio::time::timeout(2 * SOON, &mut added).await.is_err());
        assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
        added.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn is_reported() {
        let world = watched_on(&["buildbox"]).await;

        let created = world.create(&BOTH, true).await.unwrap();
        assert_eq!(created.added, [server("devbox")]);

        let repeated = world.create(&BOTH, true).await.unwrap();
        assert_eq!(repeated.added, []);
    }

    /// Calls `create` with both servers at `directory` and optional `base`.
    async fn add_from(world: &World, directory: &str, base: Option<&str>) -> Result<(), CliError> {
        let directory = world.network.path(directory);
        let servers = BOTH.map(server).into();
        let base = base.map(name);

        world
            .syncs
            .create(NewSync {
                name: name("my-project"),
                directory,
                servers,
                is_watched: true,
                keeps_remote: false,
                base,
                skipped: None,
            })
            .await
            .map(drop)
    }

    #[tokio::test(start_paused = true)]
    async fn comes_only_after_a_rename() {
        let world = watched_on(&["buildbox"]).await;
        let renamed = rename_directory(&world, "renamed");
        fs::write(renamed.join("file"), "new").unwrap();

        let added = add_from(&world, "renamed", None).await;
        let hint = expect_error(added, "local-root-missing").hint.unwrap();
        assert!(
            hint.contains("--name my-project --server buildbox`"),
            "{hint}"
        );
        sleep(HOUR).await;
        assert_eq!(world.on("buildbox", "file").as_deref(), Some("content"));

        create_after_rename(&world, "renamed", true).await.unwrap();
        add_from(&world, "renamed", None).await.unwrap();
        sleep(SOON).await;
        for on in BOTH {
            assert_eq!(world.on(on, "file").as_deref(), Some("new"));
        }
    }

    /// The command that fails was given `--no-watch`, so the advice has to include it.
    #[tokio::test(start_paused = true)]
    async fn keeps_no_watch_in_the_advice_after_a_rename() {
        let world = watched_on(&["buildbox"]).await;
        let renamed = rename_directory(&world, "renamed");

        let servers = BOTH.map(server).into();
        let created = world
            .syncs
            .create(NewSync {
                name: name("my-project"),
                directory: renamed,
                servers,
                is_watched: false,
                keeps_remote: false,
                base: None,
                skipped: None,
            })
            .await;
        let hint = expect_error(created, "local-root-missing").hint.unwrap();
        assert!(hint.contains("--server buildbox --no-watch`"), "{hint}");
    }

    #[tokio::test(start_paused = true)]
    async fn takes_no_base() {
        let world = watched_on(&["buildbox"]).await;

        let added = add_from(&world, "my-project", Some("base")).await;
        let error = expect_error(added, "usage");
        assert!(error.message.contains("--base"), "{error:?}");
        assert_eq!(expect_settled(&world).await, ["buildbox"]);
    }

    #[tokio::test(start_paused = true)]
    async fn tells_how_to_remove_a_server_that_left_the_configuration() {
        for (servers, has_server) in [(&BOTH[..], true), (&["buildbox"], false)] {
            let world = watched_on(servers).await;
            world.network.configure(&["buildbox"]);

            let error = expect_error(change(&world, "add").await, "server-not-found");
            let hint = error.hint.unwrap();
            assert_eq!(hint.contains("--skip-unreachable"), has_server, "{hint}");
        }
    }

    /// Starting a watch on a large directory can be slow, here finishing while the new server creates its
    /// copy.
    #[tokio::test(start_paused = true)]
    async fn copies_to_the_new_server_when_the_watch_was_just_starting() {
        let network = network(&BOTH);
        fs::write(network.path("my-project/file"), "content").unwrap();

        let (start, held) = std::sync::mpsc::channel();
        let held = std::sync::Mutex::new(held);
        let start_watcher = network.watchers.start();
        let syncs = network.syncs_with(Box::new(move |root, on_notice| {
            let _ = held.lock().unwrap().recv_timeout(Duration::from_secs(10));
            start_watcher(root, on_notice)
        }));
        let world = World { network, syncs };

        start.send(()).unwrap();
        world.create(&BOTH, true).await.unwrap();
        change(&world, "devbox").await.unwrap();

        let is_meant = |request: &Request| matches!(request, Request::CreateSync(_));
        world.network.before("devbox", is_meant, move || {
            drop(start);
            // Give the blocking watch-startup thread time to finish while `CreateSync` is in progress.
            std::thread::sleep(Duration::from_millis(200));
        });

        change(&world, "add").await.unwrap();
        assert_eq!(expect_settled(&world).await, BOTH);
    }

    #[tokio::test(start_paused = true)]
    async fn keeps_a_sync_stopped_or_without_a_watch() {
        for state in [SyncState::Stopped, SyncState::StartedWithoutWatching] {
            let world = World::new(&BOTH);
            world.create(&["buildbox"], false).await.unwrap();
            if state == SyncState::Stopped {
                world.stop().await;
            }

            world.create(&BOTH, false).await.unwrap();
            sleep(HOUR).await;

            assert_eq!(world.registered().await.state, state);
            assert!(world.network.path("devbox/my-project").is_dir());
            assert_eq!(world.on("devbox", "file"), None);
        }
    }

    /// Reject adding a server if a directory already exists at that sync name, or if another configured name
    /// already points to the same server.
    #[tokio::test(start_paused = true)]
    async fn is_refused_when_the_server_has_the_name_already() {
        let mut world = watched_on(&["buildbox"]).await;

        let foreign = world.network.path("devbox/my-project");
        fs::create_dir(&foreign).unwrap();
        expect_error(change(&world, "add").await, "server-directory-exists");
        assert!(foreign.is_dir());
        assert_eq!(expect_settled(&world).await, ["buildbox"]);

        let config = fs::read_to_string(world.network.config_path())
            .unwrap()
            .replace("\"devbox\"", "\"buildbox\"");
        fs::write(world.network.config_path(), config).unwrap();
        world.restart().await;

        expect_error(change(&world, "add").await, "server-name-taken");
        assert_eq!(world.registered().await.servers.len(), 1);
    }

    /// `yonder sync list` shows only that the sync is stopped, and not that its copies are in use.
    #[tokio::test(start_paused = true)]
    async fn suggests_to_undo_a_swap_of_the_servers_of_a_stopped_sync() {
        let mut world = watched_on(&BOTH).await;
        world.stop().await;
        swap_servers(&mut world).await;

        let created = change(&world, "add").await;
        let name = name("my-project");
        let deleted = world
            .syncs
            .delete_orphan(name.clone(), server("devbox"), true);
        for error in [
            expect_error(created, "server-name-taken"),
            expect_error(deleted.await, "sync-in-use"),
        ] {
            let hint = error.hint.unwrap();
            assert!(hint.contains("change that back"), "{hint}");
        }

        swap_servers(&mut world).await;
        world.syncs.start(&name, true, None).await.unwrap();
        assert_eq!(expect_settled(&world).await, BOTH);
    }
}

mod rename {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn can_end_the_watch_while_the_server_is_unreachable() {
        let world = watched_on(&["buildbox"]).await;
        let renamed = rename_directory(&world, "renamed");
        fs::write(renamed.join("file"), "new").unwrap();

        // Renaming a local directory does not need to contact any server.
        world.network.set("buildbox", Condition::Down);
        world.network.cut("buildbox").await;
        create_after_rename(&world, "renamed", false).await.unwrap();

        world.network.set("buildbox", Condition::Up);
        world.syncs.list().await.unwrap();
        sleep(HOUR).await;
        assert_eq!(
            world.registered().await.state,
            SyncState::StartedWithoutWatching
        );
        assert_eq!(world.on("buildbox", "file").as_deref(), Some("content"));
    }

    #[tokio::test(start_paused = true)]
    async fn leaves_the_directory_to_a_sync_that_was_faster() {
        for count in 1.. {
            let world = watched_on(&["buildbox"]).await;
            let renamed = rename_directory(&world, "renamed");

            let mut command = pin!(create_after_rename(&world, "renamed", true));
            if !wait_times(command.as_mut(), count).await {
                return;
            }

            let servers = BTreeSet::from([server("buildbox")]);
            let other = world.syncs.create(NewSync {
                name: name("other"),
                directory: renamed,
                servers,
                is_watched: false,
                keeps_remote: false,
                base: None,
                skipped: None,
            });
            let (rename_result, other_result) = tokio::join!(command, other);
            assert_ne!(rename_result.is_ok(), other_result.is_ok(), "{count}");
        }
    }

    /// When something else occupies the old path, the hint explains why instead of suggesting
    /// `yonder sync create`.
    #[tokio::test(start_paused = true)]
    async fn names_the_reason_when_something_has_the_old_path() {
        let world = watched_on(&["buildbox"]).await;
        rename_directory(&world, "renamed");
        fs::create_dir(world.network.path("my-project")).unwrap();

        let result = create_after_rename(&world, "renamed", true).await;
        let hint = expect_error(result, "local-root-missing").hint.unwrap();
        assert!(hint.contains("Something else is at"), "{hint}");
        assert!(!hint.contains("yonder sync create"), "{hint}");
    }
}
