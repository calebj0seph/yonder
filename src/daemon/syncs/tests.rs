use std::{collections::BTreeSet, fs, path::Path, pin::pin, thread, time::Duration};

use futures_util::FutureExt;

use super::*;
use crate::{
    daemon::{
        fake::{Condition, Network},
        syncs::watch::LAST_RETRY,
    },
    ipc::sync::{Deletion, FlushedSyncs, NewSync, Reports, State, SyncReport},
    protocol::message::{Reply, Request},
};

/// A network with a directory called `my-project` on the client.
pub fn network(servers: &[&str]) -> Network {
    let network = Network::new(servers);
    fs::create_dir(network.path("my-project")).unwrap();
    network
}

pub fn name(name: &str) -> SyncName {
    name.to_owned().try_into().unwrap()
}

fn server(name: &str) -> ServerName {
    name.to_owned().try_into().unwrap()
}

/// Returns the current [`LocalKey`] registered under `sync`, if any.
pub async fn key(syncs: &Syncs, sync: &str) -> Option<LocalKey> {
    let registry = syncs.registry.lock().await;
    let name = name(sync);
    registry.syncs().get(&name).map(|sync| sync.key(&name))
}

/// Creates an unwatched sync named after `directory` on `servers`.
pub async fn create(
    network: &Network,
    syncs: &Arc<Syncs>,
    directory: &str,
    servers: &[&str],
) -> Result<SyncReport, CliError> {
    let servers: BTreeSet<_> = servers.iter().map(|name| server(name)).collect();
    let path = network.path(directory);

    syncs
        .create(NewSync {
            name: name(directory),
            directory: path,
            servers,
            is_watched: false,
            keeps_remote: false,
            base: None,
            skipped: None,
        })
        .await
        .map(|created| created.sync)
}

/// Returns each sync's name, server and state.
pub fn states(reports: &Reports) -> Vec<(&str, &str, State)> {
    reports
        .syncs
        .iter()
        .flat_map(|sync| {
            sync.servers
                .iter()
                .map(|server| (sync.name.as_str(), server.server.as_str(), server.state))
        })
        .collect()
}

#[track_caller]
pub fn expect_error<T>(result: Result<T, CliError>, code: &str) -> CliError {
    let error = result.err().expect("the command succeeded");
    assert_eq!(error.code, code, "{error:?}");
    error
}

mod create {
    use super::*;

    #[tokio::test]
    async fn makes_a_directory_on_every_server() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();
        let servers = ["buildbox", "devbox"];

        let report = create(&network, &syncs, "my-project", &servers)
            .await
            .unwrap();

        let reported: Vec<_> = report
            .servers
            .iter()
            .map(|on| (on.server.as_str(), on.state))
            .collect();
        assert_eq!(reported, servers.map(|server| (server, State::Connected)));

        for server in servers {
            assert!(network.path(server).join("my-project").is_dir());
        }
    }

    #[tokio::test]
    async fn changes_nothing_for_a_sync_that_exists() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();

        let first = create(&network, &syncs, "my-project", &["devbox"]).await;
        let second = create(&network, &syncs, "my-project", &["devbox"]).await;
        assert_eq!(first.unwrap().id, second.unwrap().id);
    }

    #[tokio::test]
    async fn says_whether_the_sync_is_new() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();

        for is_new in [true, false] {
            let servers = BTreeSet::from([server("devbox")]);
            let path = network.path("my-project");
            let created = syncs
                .create(NewSync {
                    name: name("my-project"),
                    directory: path,
                    servers,
                    is_watched: false,
                    keeps_remote: false,
                    base: None,
                    skipped: None,
                })
                .await;
            assert_eq!(created.unwrap().is_new, is_new);
        }
    }

    #[tokio::test]
    async fn copies_only_where_it_failed_when_it_is_repeated() {
        let servers = ["buildbox", "devbox"];
        let network = network(&servers);
        fs::create_dir(network.path("my-feature")).unwrap();
        let syncs = network.syncs();

        create(&network, &syncs, "my-project", &servers)
            .await
            .unwrap();

        for server in servers {
            fs::write(network.path(server).join("my-project/cache"), server).unwrap();
        }

        let create_with_copy = || {
            let servers = BTreeSet::from(servers.map(server));
            let base = name("my-project");
            syncs.create(NewSync {
                name: name("my-feature"),
                directory: network.path("my-feature"),
                servers,
                is_watched: false,
                keeps_remote: false,
                base: Some(base),
                skipped: Some(Vec::new()),
            })
        };

        network.set_room("devbox", Some(1));
        expect_error(create_with_copy().await, "server-disk-full");

        let [first, second] = servers.map(|server| network.path(server).join("my-feature/cache"));
        assert_eq!(fs::read_to_string(&first).unwrap(), "buildbox");
        fs::remove_file(&first).unwrap();

        network.set_room("devbox", None);
        create_with_copy().await.unwrap();
        assert!(!first.exists());
        assert_eq!(fs::read_to_string(second).unwrap(), "devbox");
    }

    /// The hint for a missing copy tells the user to re-run `create`, even after the directory's casing
    /// changes.
    #[cfg(windows)]
    #[tokio::test]
    async fn knows_a_directory_under_another_capitalisation() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        let create = async |directory: &str| {
            let servers = BTreeSet::from([server("devbox")]);
            let path = network.path(directory);
            syncs
                .create(NewSync {
                    name: name("my-project"),
                    directory: path,
                    servers,
                    is_watched: false,
                    keeps_remote: false,
                    base: None,
                    skipped: None,
                })
                .await
        };

        create("my-project").await.unwrap();
        fs::rename(network.path("my-project"), network.path("My-Project")).unwrap();
        create("My-Project").await.unwrap();
    }

    #[tokio::test]
    async fn makes_one_sync_for_two_commands_at_once() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();

        let (first, second) = tokio::join!(
            create(&network, &syncs, "my-project", &["devbox"]),
            create(&network, &syncs, "my-project", &["devbox"]),
        );
        assert_eq!(first.unwrap().id, second.unwrap().id);
    }

    #[tokio::test]
    async fn refuses_a_name_that_is_taken() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();

        let other = create(&network, &syncs, "my-project", &["buildbox"]).await;
        expect_error(other, "sync-exists");
    }

    /// Another name would not help, because the directory stays in the sync.
    #[tokio::test]
    async fn does_not_suggest_another_name_for_fewer_servers() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["buildbox", "devbox"])
            .await
            .unwrap();

        let fewer = create(&network, &syncs, "my-project", &["devbox"]).await;
        let error = expect_error(fewer, "sync-exists");
        assert!(!error.hint.unwrap().contains("--name"));
    }

    #[tokio::test]
    async fn refuses_a_directory_inside_another_sync() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();

        let inside = network.path("my-project/inside");
        fs::create_dir(&inside).unwrap();

        let servers = BTreeSet::from([server("devbox")]);
        let created = syncs
            .create(NewSync {
                name: name("inside"),
                directory: inside,
                servers,
                is_watched: false,
                keeps_remote: false,
                base: None,
                skipped: None,
            })
            .await;
        expect_error(created, "directory-taken");
    }

    /// Each scan updates Yonder's own state files, which would then be synced in an endless loop.
    #[tokio::test]
    async fn refuses_a_directory_with_files_of_yonder() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        fs::create_dir(network.path("client/inside")).unwrap();

        for directory in ["", "client", "client/inside"] {
            let servers = BTreeSet::from([server("devbox")]);
            let path = network.path(directory);
            let created = syncs
                .create(NewSync {
                    name: name("my-project"),
                    directory: path,
                    servers,
                    is_watched: true,
                    keeps_remote: false,
                    base: None,
                    skipped: None,
                })
                .await;
            let error = expect_error(created, "directory-reserved");
            assert!(error.message.contains("client"), "{error:?}");
        }

        assert_eq!(network.login_count("devbox"), 0);
    }

    #[tokio::test]
    async fn refuses_a_directory_that_does_not_exist() {
        let network = network(&["devbox"]);
        let missing = create(&network, &network.syncs(), "missing", &["devbox"]).await;
        expect_error(missing, "directory-unusable");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn does_not_call_a_directory_missing_that_it_may_not_read() {
        use std::os::unix::fs::PermissionsExt;

        if rustix::process::geteuid().is_root() {
            // `root` can read everything.
            return;
        }

        let network = network(&["devbox"]);
        let outer = network.path("outer");
        fs::create_dir_all(outer.join("inner")).unwrap();
        let set_mode = |mode| fs::set_permissions(&outer, fs::Permissions::from_mode(mode));
        set_mode(0o000).unwrap();

        let servers = BTreeSet::from([server("devbox")]);
        let created = network
            .syncs()
            .create(NewSync {
                name: name("inner"),
                directory: outer.join("inner"),
                servers,
                is_watched: false,
                keeps_remote: false,
                base: None,
                skipped: None,
            })
            .await;
        set_mode(0o700).unwrap();

        let error = expect_error(created, "directory-unusable");
        assert!(error.hint.unwrap().contains("permission"));
    }

    #[tokio::test]
    async fn changes_nothing_when_a_server_is_unreachable() {
        let network = network(&["buildbox", "devbox"]);
        network.set("devbox", Condition::Down);
        let syncs = network.syncs();

        let created = create(&network, &syncs, "my-project", &["buildbox", "devbox"]).await;
        let error = expect_error(created, "server-unreachable");
        assert!(error.message.starts_with("devbox: "), "{error:?}");

        assert!(!network.path("buildbox/my-project").exists());
        assert_eq!(states(&syncs.list().await.unwrap()), []);
    }

    #[tokio::test(start_paused = true)]
    async fn changes_nothing_when_a_server_has_just_gone_silent() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();
        syncs.list().await.unwrap();
        network.freeze("devbox");

        let created = create(&network, &syncs, "my-project", &["buildbox", "devbox"]).await;
        expect_error(created, "server-connection-lost");
        assert!(!network.path("buildbox/my-project").exists());
    }

    #[tokio::test]
    async fn leaves_nothing_when_every_server_refuses() {
        let network = network(&["devbox"]);
        fs::create_dir(network.path("devbox/my-project")).unwrap();
        let syncs = network.syncs();

        let created = create(&network, &syncs, "my-project", &["devbox"]).await;
        expect_error(created, "server-directory-exists");
        assert_eq!(states(&syncs.list().await.unwrap()), []);
    }

    #[tokio::test]
    async fn can_be_repeated_when_one_server_refused() {
        let network = network(&["buildbox", "devbox"]);
        let taken = network.path("devbox/my-project");
        fs::create_dir(&taken).unwrap();
        let syncs = network.syncs();
        let servers = ["buildbox", "devbox"];

        let created = create(&network, &syncs, "my-project", &servers).await;
        let error = expect_error(created, "server-directory-exists");
        assert!(error.message.contains("exists on buildbox"), "{error:?}");
        // The directory belongs to this sync now, so another name would not help.
        assert!(!error.hint.unwrap().contains("--name"));

        let expected = [
            ("my-project", "buildbox", State::Connected),
            ("my-project", "devbox", State::NotCreated),
        ];
        let reports = syncs.list().await.unwrap();
        assert_eq!(states(&reports), expected);
        // The directory on this server is someone else's.
        assert_eq!(reports.syncs[0].servers[1].path, None);

        fs::remove_dir(&taken).unwrap();
        create(&network, &syncs, "my-project", &servers)
            .await
            .unwrap();
        assert!(taken.is_dir());
    }

    /// In the first attempt, `devbox` refuses the sync and `testbox` fails. The second one adds only `devbox`
    /// again.
    #[tokio::test]
    async fn names_a_server_that_an_earlier_attempt_missed() {
        let servers = ["buildbox", "devbox", "testbox"];
        let network = network(&servers);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["buildbox"])
            .await
            .unwrap();
        syncs.list().await.unwrap();

        let taken = network.path("devbox/my-project");
        fs::create_dir(&taken).unwrap();
        let record = network.path("testbox/.yonder/syncs/my-project.json");
        fs::write(&record, "damaged").unwrap();
        let created = create(&network, &syncs, "my-project", &servers).await;
        assert!(created.is_err());

        fs::remove_dir(&taken).unwrap();
        fs::remove_file(&record).unwrap();
        let created = create(&network, &syncs, "my-project", &servers).await;
        let error = expect_error(created, "sync-not-created");
        let message =
            "the sync `my-project` still has to be created on testbox. It was created on devbox";
        assert_eq!(error.message, message);
        assert!(error.hint.unwrap().contains("Run the command again"));

        create(&network, &syncs, "my-project", &servers)
            .await
            .unwrap();
        for server in servers {
            assert!(network.path(server).join("my-project").is_dir());
        }
    }

    /// A damaged sync record stands in for any failure that leaves it uncertain whether the server created
    /// the sync.
    #[tokio::test]
    async fn continues_with_the_same_id_after_a_restart() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        syncs.delete(name("my-project"), false, true).await.unwrap();

        let record = network.path("devbox/.yonder/syncs/my-project.json");
        fs::write(&record, "{").unwrap();
        let created = create(&network, &syncs, "my-project", &["devbox"]).await;
        expect_error(created, "server-failed");

        let id = key(&syncs, "my-project").await.unwrap().id;

        drop(syncs);
        fs::remove_file(&record).unwrap();
        let repeated = create(&network, &network.syncs(), "my-project", &["devbox"]).await;
        assert_eq!(repeated.unwrap().id, id);
    }

    #[tokio::test]
    async fn refuses_a_server_of_another_client() {
        let network = network(&["devbox"]);
        create(&network, &network.syncs(), "my-project", &["devbox"])
            .await
            .unwrap();
        fs::remove_file(network.path("client/syncs.json")).unwrap();

        let syncs = network.syncs();
        let created = create(&network, &syncs, "my-project", &["devbox"]).await;
        let error = expect_error(created, "server-root-of-other-client");
        assert!(error.hint.unwrap().contains("`yonder server check devbox`"));

        // Without this file, the data root belongs to no client.
        fs::remove_file(network.path("devbox/.yonder/client.json")).unwrap();
        syncs
            .servers
            .forget_failure(&server("devbox"))
            .await
            .unwrap();

        let reports = syncs.list().await.unwrap();
        assert_eq!(reports.syncs[0].servers[0].state, State::Orphan);

        let created = create(&network, &syncs, "my-project", &["devbox"]).await;
        expect_error(created, "server-name-taken");
    }
}

mod list {
    use super::*;

    #[tokio::test]
    async fn answers_when_a_server_is_unreachable() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["buildbox", "devbox"])
            .await
            .unwrap();

        network.cut("devbox").await;
        network.set("devbox", Condition::Down);

        let mut reports = syncs.list().await.unwrap();
        // The first `list` can still see the previous connection before noticing it closed.
        if reports.unavailable_servers[0].error.code == "server-connection-lost" {
            reports = syncs.list().await.unwrap();
        }

        let expected = [
            ("my-project", "buildbox", State::Connected),
            ("my-project", "devbox", State::Disconnected),
        ];
        assert_eq!(states(&reports), expected);

        let [unavailable] = &reports.unavailable_servers[..] else {
            panic!("{reports:?}");
        };
        assert_eq!(unavailable.error.code, "server-unreachable");
    }

    #[tokio::test]
    async fn asks_all_servers_at_the_same_time() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();

        // Another client holds both server locks, so neither server responds until `other` is dropped.
        let other = network.syncs();
        other.list().await.unwrap();

        let mut list = std::pin::pin!(syncs.list());
        let wait = Duration::from_millis(200);
        assert!(tokio::time::timeout(wait, &mut list).await.is_err());
        for server in ["buildbox", "devbox"] {
            assert_eq!(network.login_count(server), 2);
        }

        drop(other);
        assert_eq!(states(&list.await.unwrap()), []);
    }

    #[tokio::test]
    async fn shows_a_sync_that_only_the_server_knows_as_an_orphan() {
        let network = network(&["devbox"]);
        make_orphan(&network).await;
        let reports = network.syncs().list().await.unwrap();
        assert_eq!(states(&reports), [("my-project", "devbox", State::Orphan)]);
    }

    #[tokio::test]
    async fn has_no_path_for_an_orphan_without_a_directory() {
        let network = network(&["devbox"]);
        make_orphan(&network).await;
        fs::remove_dir(network.path("devbox/my-project")).unwrap();

        let reports = network.syncs().list().await.unwrap();
        assert_eq!(states(&reports), [("my-project", "devbox", State::Orphan)]);
        assert_eq!(reports.syncs[0].servers[0].path, None);
    }

    #[tokio::test]
    async fn shows_a_directory_that_was_replaced() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        replace_directory(&network);

        let expected = [("my-project", "devbox", State::LocalRootMissing)];
        assert_eq!(states(&syncs.list().await.unwrap()), expected);
    }

    #[tokio::test]
    async fn applies_an_edit_of_the_configuration() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();

        network.configure(&[]);
        let reports = syncs.list().await.unwrap();
        assert_eq!(
            states(&reports),
            [("my-project", "devbox", State::Disconnected)]
        );

        let error = &reports.unavailable_servers[0].error;
        assert_eq!(error.code, "server-not-found");

        // The missing server is referenced by a sync, so the hint mentions `--skip-unreachable`.
        let hint = |error: &CliError| error.hint.clone().unwrap();
        assert!(hint(error).contains("--skip-unreachable"), "{error:?}");

        let deleted = syncs.delete(name("my-project"), false, true).await;
        let error = expect_error(deleted, "server-not-found");
        assert_eq!(hint(&error).matches("--skip-unreachable").count(), 1);

        let deleted = syncs
            .delete_orphan(name("my-project"), server("devbox"), true)
            .await;
        let error = expect_error(deleted, "server-not-found");
        assert!(!hint(&error).contains("--skip-unreachable"), "{error:?}");
    }
}

/// When the config file is missing, neither re-adding the server nor `--skip-unreachable` applies.
#[tokio::test]
async fn a_missing_configuration_file_is_the_only_thing_that_a_list_complains_about() {
    let network = network(&["devbox"]);
    let syncs = network.syncs();
    create(&network, &syncs, "my-project", &["devbox"])
        .await
        .unwrap();
    fs::remove_file(network.config_path()).unwrap();

    for reports in [syncs.list().await, syncs.status(name("my-project")).await] {
        let error = &reports.unwrap().unavailable_servers[0].error;
        assert!(error.message.contains("is missing"), "{error:?}");
        assert!(
            !format!("{error:?}").contains("--skip-unreachable"),
            "{error:?}"
        );
    }
}

mod status {
    use super::*;

    #[tokio::test]
    async fn shows_one_sync() {
        let network = network(&["devbox"]);
        fs::create_dir(network.path("other")).unwrap();
        let syncs = network.syncs();
        for directory in ["my-project", "other"] {
            create(&network, &syncs, directory, &["devbox"])
                .await
                .unwrap();
        }

        let reports = syncs.status(name("other")).await.unwrap();
        assert_eq!(states(&reports), [("other", "devbox", State::Connected)]);
    }

    /// Something else can take the directory's place, such as a symlink to another sync.
    #[tokio::test]
    async fn has_no_path_when_the_directory_is_gone() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        fs::remove_dir(network.path("devbox/my-project")).unwrap();

        let reports = syncs.status(name("my-project")).await.unwrap();
        assert_eq!(reports.syncs[0].servers[0].path, None);
    }

    #[tokio::test]
    async fn reports_an_unknown_name() {
        let status = network(&[]).syncs().status(name("my-project")).await;
        expect_error(status, "sync-not-found");
    }
}

mod stop {
    use super::*;

    #[tokio::test]
    async fn lasts_after_a_restart_until_the_sync_is_started() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        syncs.stop(&name("my-project")).await.unwrap();

        drop(syncs);
        let syncs = network.syncs();
        let stopped = [("my-project", "devbox", State::Stopped)];
        assert_eq!(states(&syncs.list().await.unwrap()), stopped);

        syncs.start(&name("my-project"), false, None).await.unwrap();
        let started = [("my-project", "devbox", State::Connected)];
        assert_eq!(states(&syncs.list().await.unwrap()), started);
    }

    /// The server can spend forever processing the last change of the deleted sync.
    #[tokio::test(start_paused = true)]
    async fn does_not_wait_for_the_changes_of_an_earlier_sync_with_the_same_name() {
        #[derive(Debug, PartialEq)]
        enum Connection {
            Open,
            Ended,
            Replaced,
        }

        for connection in [Connection::Open, Connection::Ended, Connection::Replaced] {
            let network = network(&["devbox"]);
            fs::write(network.path("my-project/file"), "content").unwrap();
            let syncs = network.syncs();
            create(&network, &syncs, "my-project", &["devbox"])
                .await
                .unwrap();

            let answer = |request: &Request| match request {
                Request::Apply { .. } => vec![Reply::Working],
                Request::DeleteSync(_) => vec![Reply::SyncDeleted {
                    had_directory: true,
                }],
                Request::CreateSync(_) => vec![Reply::SyncCreated(Vec::new())],
                Request::CompareIndex { .. } => vec![Reply::IndexEnd],
                _ => vec![Reply::Syncs(Vec::new())],
            };

            network.set("devbox", Condition::Answers(answer));
            network.cut("devbox").await;

            let flush = tokio::spawn({
                let syncs = Arc::clone(&syncs);
                async move {
                    let names = FlushedSyncs::Named([name("my-project")].into());
                    syncs.flush(names, BTreeSet::new(), None).await
                }
            });

            let devbox = server("devbox");
            let has_started = || {
                let primary = syncs.servers.current(&devbox);
                primary.is_some_and(|primary| !primary.requests.unfinished_changes().is_empty())
            };
            while !has_started() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            flush.abort();

            let sync = name("my-project");
            syncs.delete(sync.clone(), false, true).await.unwrap();
            create(&network, &syncs, "my-project", &["devbox"])
                .await
                .unwrap();

            if connection != Connection::Open {
                network.set("devbox", Condition::Down);
                network.cut("devbox").await;
            }

            if connection == Connection::Replaced {
                let connected = syncs.servers.primary(&devbox, Caller::Command).await;
                assert!(connected.is_err());
            }

            let stopped = timeout(Duration::from_secs(1), syncs.stop(&sync))
                .await
                .unwrap_or_else(|_| panic!("held up, {connection:?}"));
            assert_eq!(stopped.unwrap().unfinished_servers, [], "{connection:?}");
        }
    }
}

#[tokio::test]
async fn only_a_rename_moves_a_sync_to_another_directory() {
    let network = network(&["devbox"]);
    let syncs = network.syncs();
    for directory in ["copy", "other"] {
        fs::create_dir(network.path(directory)).unwrap();
    }
    for name in ["my-project", "other"] {
        create(&network, &syncs, name, &["devbox"]).await.unwrap();
    }

    let expect_refusal = async |directory, code| {
        let servers = BTreeSet::from([server("devbox")]);
        let path = network.path(directory);
        let created = syncs
            .create(NewSync {
                name: name("my-project"),
                directory: path,
                servers,
                is_watched: false,
                keeps_remote: false,
                base: None,
                skipped: None,
            })
            .await;
        expect_error(created, code);
    };

    fs::rename(network.path("my-project"), network.path("other/renamed")).unwrap();
    expect_refusal("copy", "local-root-missing").await;
    expect_refusal("other/renamed", "directory-taken").await;

    // Another entry now occupies the old path, so Yonder cannot treat the rename as a move.
    fs::rename(network.path("other/renamed"), network.path("renamed")).unwrap();
    fs::write(network.path("my-project"), "").unwrap();
    expect_refusal("renamed", "local-root-missing").await;
}

mod start {
    use super::*;

    #[tokio::test]
    async fn refuses_a_directory_that_was_replaced() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        replace_directory(&network);

        let started = syncs.start(&name("my-project"), false, None).await;
        expect_error(started, "local-root-missing");
    }

    /// While a sync is watched, deleting its directory deletes the copies, so the advice must not turn
    /// watching on.
    #[tokio::test]
    async fn keeps_no_watch_in_the_advice_after_a_rename() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        fs::rename(network.path("my-project"), network.path("renamed")).unwrap();

        let sync = name("my-project");
        let verified = syncs.verify(&sync, BTreeSet::new()).await;
        let by_state = expect_error(verified, "local-root-missing");
        syncs.stop(&sync).await.unwrap();
        let by_request = expect_error(syncs.start(&sync, false, None).await, "local-root-missing");

        for error in [by_state, by_request] {
            let hint = error.hint.unwrap();
            assert!(hint.contains("--server devbox --no-watch`"), "{hint}");
        }
    }

    /// If the directory were actually gone, an automatic flush would delete its copy on the server.
    #[cfg(unix)]
    #[tokio::test]
    async fn changes_nothing_when_it_may_not_look_for_the_directory() {
        use std::os::unix::fs::PermissionsExt;

        use crate::ipc::sync::Watching;

        if rustix::process::geteuid().is_root() {
            // `root` can read everything.
            return;
        }

        let network = network(&["devbox"]);
        let outer = network.path("outer");
        fs::create_dir_all(outer.join("inner")).unwrap();
        let syncs = network.syncs();

        let servers = BTreeSet::from([server("devbox")]);
        syncs
            .create(NewSync {
                name: name("inner"),
                directory: outer.join("inner"),
                servers,
                is_watched: false,
                keeps_remote: false,
                base: None,
                skipped: None,
            })
            .await
            .unwrap();

        let set_mode = |mode| fs::set_permissions(&outer, fs::Permissions::from_mode(mode));
        set_mode(0o000).unwrap();
        let started = syncs.start(&name("inner"), true, None).await;
        set_mode(0o700).unwrap();
        expect_error(started, "local-root-missing");

        let report = syncs.list().await.unwrap().syncs.remove(0);
        assert_eq!(report.watching, Some(Watching::Off));
    }
}

mod delete {
    use super::*;

    #[tokio::test]
    async fn removes_the_directory_on_the_server_only() {
        let network = network(&["devbox"]);
        fs::write(network.path("my-project/file"), "").unwrap();
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();

        let output = network.path("devbox/my-project/output");
        fs::write(output, "").unwrap();

        syncs.delete(name("my-project"), false, true).await.unwrap();
        assert!(!network.path("devbox/my-project").exists());
        assert!(network.path("my-project/file").exists());
        assert_eq!(states(&syncs.list().await.unwrap()), []);
    }

    #[tokio::test]
    async fn needs_confirmation() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();

        let deleted = syncs.delete(name("my-project"), false, false).await;
        let error = expect_error(deleted, "confirmation-required");
        let directory = "devbox: /srv/yonder/my-project";
        assert!(error.message.contains(directory), "{error:?}");

        assert!(network.path("devbox/my-project").is_dir());
    }

    #[tokio::test]
    async fn changes_nothing_when_a_server_is_unreachable() {
        let (network, syncs) = with_unreachable_devbox().await;

        let deleted = syncs.delete(name("my-project"), false, true).await;
        let error = expect_error(deleted, "server-unreachable");
        assert!(error.hint.unwrap().contains("--skip-unreachable"));
        assert!(network.path("buildbox/my-project").is_dir());
    }

    #[tokio::test(start_paused = true)]
    async fn changes_nothing_when_a_server_has_just_gone_silent() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();
        let servers = ["buildbox", "devbox"];
        create(&network, &syncs, "my-project", &servers)
            .await
            .unwrap();
        network.freeze("devbox");

        let deleted = syncs.delete(name("my-project"), false, true).await;
        expect_error(deleted, "server-connection-lost");
        assert!(network.path("buildbox/my-project").is_dir());
    }

    #[tokio::test]
    async fn lists_only_the_directories_that_were_there() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();
        fs::create_dir(network.path("devbox/my-project")).unwrap();
        let created = create(&network, &syncs, "my-project", &["buildbox", "devbox"]).await;
        expect_error(created, "server-directory-exists");

        let deletion = syncs.delete(name("my-project"), false, true).await.unwrap();
        let deleted: Vec<_> = deletion.deleted.iter().map(|d| d.server.as_str()).collect();
        assert_eq!(deleted, ["buildbox"]);
        assert!(network.path("devbox/my-project").is_dir());
    }

    #[tokio::test]
    async fn can_skip_an_unreachable_server() {
        let (network, syncs) = with_unreachable_devbox().await;

        let deletion = syncs.delete(name("my-project"), true, true).await.unwrap();
        assert_eq!(deletion.skipped, [server("devbox")]);
        assert!(!network.path("buildbox/my-project").exists());
        expect_error(syncs.status(name("my-project")).await, "sync-not-found");
    }

    #[tokio::test]
    async fn leaves_an_orphan_on_a_server_that_was_skipped() {
        let network = network(&["devbox"]);
        create(&network, &network.syncs(), "my-project", &["devbox"])
            .await
            .unwrap();

        network.set("devbox", Condition::Down);
        network
            .syncs()
            .delete(name("my-project"), true, true)
            .await
            .unwrap();

        network.set("devbox", Condition::Up);
        let reports = network.syncs().list().await.unwrap();
        assert_eq!(states(&reports), [("my-project", "devbox", State::Orphan)]);
    }

    /// The copies would otherwise stay on the servers as orphans.
    #[tokio::test]
    async fn deletes_nothing_without_a_configuration_file() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        let sync = "my-project";
        create(&network, &syncs, sync, &["devbox"]).await.unwrap();

        let config = network.config_path();
        let away = network.path("client/away");
        fs::rename(&config, &away).unwrap();

        for skips_unreachable in [false, true] {
            let deleted = syncs.delete(name(sync), skips_unreachable, true).await;
            expect_error(deleted, "config-missing");
        }

        fs::rename(&away, &config).unwrap();
        let reports = syncs.list().await.unwrap();
        assert_eq!(states(&reports), [(sync, "devbox", State::Connected)]);
        assert!(network.path("devbox/my-project").exists());
    }

    /// A server can take arbitrarily long to delete a sync, even on purpose.
    #[tokio::test(start_paused = true)]
    async fn frees_the_name_while_a_server_is_busy() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["buildbox", "devbox"])
            .await
            .unwrap();

        network.hold_deletions("devbox", true);
        let deleted = tokio::spawn({
            let syncs = Arc::clone(&syncs);
            async move { syncs.delete(name("my-project"), false, true).await }
        });

        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(!network.path("buildbox/my-project").exists());

        let creation = create(&network, &syncs, "my-project", &["buildbox"]);
        tokio::time::timeout(Duration::from_secs(10), creation)
            .await
            .expect("the name is still in use")
            .unwrap();

        assert!(!deleted.is_finished());
        network.hold_deletions("devbox", false);
        let deletion = deleted.await.unwrap().unwrap();
        assert_eq!(deletion.deleted.len(), 2);
        assert!(network.path("buildbox/my-project").exists());
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_hold_up_other_commands_before_a_server_has_answered() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        network.set_delay("devbox", Duration::from_secs(40));

        let delete = syncs.delete(name("my-project"), false, true);
        let others = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let started = Instant::now();
            syncs.stop(&name("my-project")).await.unwrap();
            assert!(started.elapsed() < Duration::from_secs(1));
        };

        let (deleted, ()) = tokio::join!(delete, others);
        deleted.unwrap();
        assert!(!network.path("devbox/my-project").exists());
    }

    /// The server keeps sending `Reply::Working` forever, which a misbehaving server could do on purpose.
    #[tokio::test(start_paused = true)]
    async fn treats_a_server_that_only_works_as_unreachable() {
        let network = network(&["buildbox", "devbox"]);
        let servers = ["buildbox", "devbox"];
        create(&network, &network.syncs(), "my-project", &servers)
            .await
            .unwrap();

        network.set("devbox", Condition::Answers(|_| vec![Reply::Working]));
        let syncs = network.syncs();

        let delete = async |skips_unreachable| {
            let deletion = syncs.delete(name("my-project"), skips_unreachable, true);
            tokio::time::timeout(Duration::from_secs(100), deletion)
                .await
                .expect("the command still waits")
        };

        let error = expect_error(delete(false).await, "server-not-responding");
        assert!(error.message.contains("Nothing has been deleted"));
        assert!(error.hint.unwrap().contains("--skip-unreachable"));
        assert!(network.path("buildbox/my-project").exists());

        assert_eq!(delete(true).await.unwrap().skipped, [server("devbox")]);
        assert!(!network.path("buildbox/my-project").exists());
    }

    /// The copy remains on the server, so the deletion must not report success.
    #[tokio::test(start_paused = true)]
    async fn fails_when_the_server_leaves_the_configuration_meanwhile() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        network.set_delay("devbox", Duration::from_secs(8));

        let change = async {
            // Wait until `delete` is waiting for the server to confirm it is reachable.
            tokio::time::sleep(Duration::from_secs(1)).await;
            network.configure(&[]);
        };

        let delete = syncs.delete(name("my-project"), false, true);
        let (deleted, ()) = tokio::join!(delete, change);

        let error = expect_error(deleted, "server-changed");
        assert!(error.message.contains("devbox"), "{error:?}");
        assert!(network.path("devbox/my-project").exists());
    }

    /// Otherwise `delete` could leave the copy behind without reporting an error.
    #[tokio::test(start_paused = true)]
    async fn fails_when_the_server_comes_back_into_the_configuration_meanwhile() {
        let network = network(&["devbox"]);
        create(&network, &network.syncs(), "my-project", &["devbox"])
            .await
            .unwrap();
        let syncs = network.syncs();
        network.set_delay("devbox", Duration::from_secs(8));

        // `delete` reads the configuration before waiting for this login to check whether the server
        // responds.
        let login = syncs.list();

        let delete = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            network.configure(&[]);
            syncs.delete(name("my-project"), false, true).await
        };

        let restore = async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            network.configure(&["devbox"]);
        };

        let (_, deleted, ()) = tokio::join!(login, delete, restore);
        let error = expect_error(deleted, "server-not-found");
        assert!(
            error.message.contains("Nothing has been deleted"),
            "{error:?}"
        );

        assert!(key(&syncs, "my-project").await.is_some());
        assert!(network.path("devbox/my-project").exists());
    }

    #[tokio::test]
    async fn leaves_an_orphan_on_a_skipped_server_while_another_one_fails() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["buildbox", "devbox"])
            .await
            .unwrap();

        network.set("devbox", Condition::Down);
        network.cut("devbox").await;
        let record = network.path("buildbox/.yonder/syncs/my-project.json");
        fs::write(&record, "{").unwrap();

        let deleted = syncs.delete(name("my-project"), true, true).await;
        let error = expect_error(deleted, "server-failed");
        assert!(
            error.message.contains("could not reach devbox"),
            "{error:?}"
        );

        network.set("devbox", Condition::Up);
        syncs.server_changed(&server("devbox")).await.unwrap();
        let expected = [
            ("my-project", "buildbox", State::Deleting),
            ("my-project", "devbox", State::Orphan),
        ];
        assert_eq!(states(&syncs.list().await.unwrap()), expected);

        let deletion = syncs
            .delete_orphan(name("my-project"), server("devbox"), true)
            .await
            .unwrap();
        assert_eq!(deletion.deleted.len(), 1);
    }

    /// A damaged sync record stands in for any failure partway through deletion.
    #[tokio::test(start_paused = true)]
    async fn is_finished_by_itself_after_a_failure() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["buildbox", "devbox"])
            .await
            .unwrap();

        let record = network.path("devbox/.yonder/syncs/my-project.json");
        let content = fs::read(&record).unwrap();
        fs::write(&record, "{").unwrap();

        let deleted = syncs.delete(name("my-project"), false, true).await;
        let error = expect_error(deleted, "server-failed");

        // Do not tell the user to re-run delete, because a new sync may already reuse the name by then.
        let error = format!("{error:?}");
        assert!(
            error.contains("retries the deletion automatically"),
            "{error}"
        );
        assert!(!error.contains("the same command"), "{error}");
        assert!(!error.contains("run the command again"), "{error}");

        let expected = [("my-project", "devbox", State::Deleting)];
        assert_eq!(states(&syncs.list().await.unwrap()), expected);

        fs::write(&record, content).unwrap();
        tokio::time::sleep(LAST_RETRY).await;
        assert!(!network.path("devbox/my-project").exists());
        assert_eq!(states(&syncs.list().await.unwrap()), []);
    }

    /// Creates a sync on `buildbox` and `devbox`, then starts a fresh `Syncs` with `devbox` unreachable.
    async fn with_unreachable_devbox() -> (Network, Arc<Syncs>) {
        let network = network(&["buildbox", "devbox"]);
        let servers = ["buildbox", "devbox"];
        create(&network, &network.syncs(), "my-project", &servers)
            .await
            .unwrap();

        network.set("devbox", Condition::Down);
        let syncs = network.syncs();
        (network, syncs)
    }
}

mod delete_orphan {
    use super::*;

    #[tokio::test]
    async fn removes_the_orphan() {
        let network = network(&["devbox"]);
        make_orphan(&network).await;
        let syncs = network.syncs();

        let unconfirmed = syncs
            .delete_orphan(name("my-project"), server("devbox"), false)
            .await;
        expect_error(unconfirmed, "confirmation-required");
        assert!(network.path("devbox/my-project").is_dir());

        syncs
            .delete_orphan(name("my-project"), server("devbox"), true)
            .await
            .unwrap();
        assert!(!network.path("devbox/my-project").exists());
    }

    /// The copy on the server can hold the only version of files created there.
    #[tokio::test]
    async fn refuses_a_sync_whose_server_has_another_name_now() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();

        let config = fs::read_to_string(network.config_path())
            .unwrap()
            .replace("[servers.devbox]", "[servers.renamed]");
        fs::write(network.config_path(), config).unwrap();

        let reports = syncs.list().await.unwrap();
        let on_renamed: Vec<_> = states(&reports)
            .into_iter()
            .filter(|(_, server, _)| *server == "renamed")
            .collect();
        assert_eq!(on_renamed.len(), 1, "{reports:?}");
        assert_ne!(on_renamed[0].2, State::Orphan);

        let deleted = syncs
            .delete_orphan(name("my-project"), server("renamed"), true)
            .await;
        let error = expect_error(deleted, "sync-in-use");
        assert!(error.message.contains("`my-project`"), "{error:?}");
        assert!(network.path("devbox/my-project").is_dir());
    }

    #[tokio::test]
    async fn refuses_a_sync_of_this_client() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();

        let deleted = syncs
            .delete_orphan(name("my-project"), server("devbox"), true)
            .await;
        expect_error(deleted, "sync-in-use");
        assert!(network.path("devbox/my-project").is_dir());
    }

    /// Both `devbox` and `backup` hold a copy of the same orphan sync.
    #[tokio::test]
    async fn deletes_only_where_it_has_found_the_orphan() {
        let network = network(&["devbox", "backup"]);
        make_orphan(&network).await;

        // Disconnect first because a running server holds files open in the data root.
        network.cut("devbox").await;
        fs::remove_dir(network.path("backup")).unwrap();
        copy_directory(&network.path("devbox"), &network.path("backup"));

        let config = network.config_path();
        let is_meant = |request: &Request| matches!(request, Request::ListSyncs);
        network.before("devbox", is_meant, move || {
            let content = fs::read_to_string(&config).unwrap();
            let to_backup = content.replace("destination = \"devbox\"", "destination = \"backup\"");
            assert_ne!(to_backup, content);
            fs::write(&config, to_backup).unwrap();
        });

        let syncs = network.syncs();
        syncs
            .delete_orphan(name("my-project"), server("devbox"), true)
            .await
            .unwrap();
        assert!(!network.path("devbox/my-project").exists());
        assert!(network.path("backup/my-project").is_dir());
    }

    /// Windows does not let anyone replace a data root that a server uses.
    #[cfg(unix)]
    #[tokio::test]
    async fn leaves_another_orphan_in_a_new_data_root_alone() {
        let network = network(&["devbox"]);
        let [root, old, new] = ["devbox", "old", "new"].map(|path| network.path(path));

        make_orphan(&network).await;
        network.cut("devbox").await;
        fs::rename(&root, &old).unwrap();
        fs::create_dir(&root).unwrap();

        make_orphan(&network).await;
        network.cut("devbox").await;
        fs::rename(&root, &new).unwrap();
        fs::rename(&old, &root).unwrap();

        let is_meant = |request: &Request| matches!(request, Request::DeleteSync(_));
        network.before("devbox", is_meant, move || {
            fs::rename(&root, &old).unwrap();
            fs::rename(&new, &root).unwrap();
        });

        let syncs = network.syncs();
        let deleted = syncs
            .delete_orphan(name("my-project"), server("devbox"), true)
            .await;
        expect_error(deleted, ROOT_REPLACED);
        assert!(network.path("devbox/my-project").is_dir());
    }
}

mod path {
    use super::*;

    #[tokio::test]
    async fn needs_a_server_only_when_there_are_several() {
        let network = network(&["buildbox", "devbox"]);
        fs::create_dir(network.path("other")).unwrap();
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        create(&network, &syncs, "other", &["buildbox", "devbox"])
            .await
            .unwrap();

        let path = syncs.path(&name("my-project"), None).await.unwrap();
        assert!(path.ends_with("devbox/my-project"), "{path}");

        expect_error(syncs.path(&name("other"), None).await, "usage");
        let path = syncs
            .path(&name("other"), Some(server("buildbox")))
            .await
            .unwrap();
        assert!(path.ends_with("buildbox/other"), "{path}");
    }

    #[tokio::test]
    async fn refuses_a_server_that_refused_the_creation() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();
        fs::create_dir(network.path("devbox/my-project")).unwrap();
        let created = create(&network, &syncs, "my-project", &["buildbox", "devbox"]).await;
        expect_error(created, "server-directory-exists");

        let path = syncs
            .path(&name("my-project"), Some(server("devbox")))
            .await;
        expect_error(path, "sync-not-created");
    }

    #[tokio::test]
    async fn refuses_a_server_that_the_sync_is_not_for() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();

        let path = syncs
            .path(&name("my-project"), Some(server("buildbox")))
            .await;
        expect_error(path, "usage");
    }
}

/// Scripts match the error code, so a mistyped server name must give the same code in every command.
#[tokio::test]
async fn an_unknown_server_has_the_same_error_in_every_command() {
    let network = network(&["buildbox", "devbox"]);
    let syncs = network.syncs();
    create(&network, &syncs, "my-project", &["devbox"])
        .await
        .unwrap();

    let sync = name("my-project");
    for (on, code) in [("unknown", "server-not-found"), ("buildbox", "usage")] {
        let servers = BTreeSet::from([server(on)]);
        expect_error(syncs.path(&sync, Some(server(on))).await, code);
        expect_error(syncs.verify(&sync, servers.clone()).await, code);
        let deleted = syncs.delete_on(sync.clone(), servers, false, true).await;
        expect_error(deleted, code);
    }
}

mod server_change {
    use super::*;
    use crate::daemon::registry::OwedDeletion;

    #[tokio::test]
    async fn returns_the_syncs_that_use_the_server() {
        let network = network(&["buildbox", "devbox"]);
        fs::create_dir(network.path("other")).unwrap();
        let syncs = network.syncs();
        for (directory, server) in [("my-project", "devbox"), ("other", "buildbox")] {
            create(&network, &syncs, directory, &[server])
                .await
                .unwrap();
        }

        network.configure(&["buildbox"]);
        let server = server("devbox");
        let answer = syncs.answer(SyncRequest::ServerChanged { server }).await;
        assert_eq!(answer, r#"{"Ok":["my-project"]}"#);
    }

    /// A retry could otherwise still delete a copy that the server does not owe any more.
    #[tokio::test]
    async fn hides_a_pending_deletion_until_it_is_cancelled() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        let key = syncs.find(&name("my-project")).await.unwrap();
        let sync = syncs.sync(&key).await.unwrap();
        let server = server("devbox");
        let owed = OwedDeletion {
            key: sync.copy(&key.name, &server),
            directory: sync.directory,
            route: syncs.config().await.unwrap().route(&server).unwrap(),
            server,
        };
        let add = |content: &mut registry::Content| content.owed_deletions.push(owed);
        syncs.change(add).await.unwrap();

        network.configure(&[]);
        let mut cancelling = pin!(syncs.config());
        // Another thread writes the registry.
        assert!(cancelling.as_mut().now_or_never().is_none());
        let is_hidden = match syncs.registry.try_lock() {
            Ok(registry) => registry.owed_deletions().is_empty(),
            Err(_) => true,
        };
        assert!(is_hidden);
        cancelling.await.unwrap();
    }
}

/// The system can refuse further threads, so a scan can have the only one while it waits for the registry.
mod with_one_thread_for_blocking_work {
    use super::*;

    /// Runs `command` while one scan after the other asks for the registry.
    fn run<T>(syncs: &Arc<Syncs>, command: impl Future<Output = T>) -> T {
        let scan = || {
            let registry = Arc::clone(&syncs.registry);
            move || {
                thread::sleep(Duration::from_millis(20));
                drop(registry.blocking_lock());
            }
        };
        let scans = async {
            loop {
                blocking(scan()).await;
            }
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let done = runtime.block_on(async {
            tokio::select! {
                done = command => Some(done),
                () = scans => unreachable!("the scans go on"),
                () = tokio::time::sleep(Duration::from_secs(10)) => None,
            }
        });
        // The thread can wait for ever.
        runtime.shutdown_background();
        done.expect("the command and a scan wait for each other")
    }

    #[test]
    fn a_sync_can_be_created() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        run(&syncs, create(&network, &syncs, "my-project", &["devbox"])).unwrap();
    }

    #[test]
    fn a_sync_can_be_stopped() {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        run(&syncs, async {
            create(&network, &syncs, "my-project", &["devbox"]).await?;
            syncs.stop(&name("my-project")).await
        })
        .unwrap();
    }
}

/// Tests where the data root is moved or deleted while the daemon is connected. Windows does not allow
/// replacing an in-use directory, and no server runs there.
#[cfg(unix)]
mod replaced_data_root {
    use super::*;

    /// Returns a network with a sync, whose data root is replaced by an empty one.
    async fn replaced() -> (Network, Arc<Syncs>) {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();

        fs::rename(network.path("devbox"), network.path("moved")).unwrap();
        fs::create_dir(network.path("devbox")).unwrap();

        (network, syncs)
    }

    #[tokio::test]
    async fn no_longer_has_the_syncs() {
        let (_network, syncs) = replaced().await;
        let expected = [("my-project", "devbox", State::NotCreated)];
        assert_eq!(states(&syncs.list().await.unwrap()), expected);
    }

    #[tokio::test]
    async fn has_no_path_for_a_sync() {
        let (_network, syncs) = replaced().await;
        let path = syncs.path(&name("my-project"), None).await;
        let hint = expect_error(path, "sync-not-created").hint.unwrap();
        // The user chose `--no-watch`, so the advice must not turn watching on.
        assert!(hint.contains("--server devbox --no-watch`"), "{hint}");
    }

    #[tokio::test]
    async fn gets_a_sync_that_is_created_again() {
        let (network, syncs) = replaced().await;
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();

        assert!(network.path("devbox/my-project").is_dir());
        assert_eq!(network.login_count("devbox"), 2);
    }
}

/// Creates `my-project` on `devbox` and removes it from the client's registry so it becomes an orphan.
async fn make_orphan(network: &Network) {
    let syncs = network.syncs();
    create(network, &syncs, "my-project", &["devbox"])
        .await
        .unwrap();

    let key = key(&syncs, "my-project").await.unwrap();
    let servers = [server("devbox")].into();
    syncs.forget(&key, &servers, Vec::new()).await.unwrap();
}

/// Moves `my-project` aside and creates an empty directory in its place.
pub fn replace_directory(network: &Network) {
    let directory = network.path("my-project");
    fs::rename(&directory, network.path("moved")).unwrap();
    fs::create_dir(&directory).unwrap();
}

impl Syncs {
    /// Deletes a sync on all its servers.
    pub async fn delete(
        self: &Arc<Self>,
        name: SyncName,
        skips_unreachable: bool,
        is_confirmed: bool,
    ) -> Result<Deletion, CliError> {
        self.delete_on(name, [].into(), skips_unreachable, is_confirmed)
            .await
    }
}

pub fn copy_directory(from: &Path, to: &Path) {
    fs::create_dir(to).unwrap();

    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());

        if entry.file_type().unwrap().is_dir() {
            copy_directory(&entry.path(), &to);
        } else {
            fs::copy(entry.path(), to).unwrap();
        }
    }
}
