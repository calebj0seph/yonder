use super::*;

/// Points the configured server `devbox` to `machine` and tells the daemon about the change.
async fn lead_to(world: &World, machine: &str) {
    let config = format!("[servers.devbox]\ndestination = \"{machine}\"\nroot = \"/srv/yonder\"\n");
    fs::write(world.network.config_path(), config).unwrap();
    world.syncs.server_changed(&server("devbox")).await.unwrap();
}

/// Logging in can require touching a security key, so automatic flushes wait until a command tries the
/// server.
#[tokio::test(start_paused = true)]
async fn opens_only_after_a_command_has_reached_the_server() {
    let mut world = World::watched(&["devbox"]).await;
    world.restart().await;

    world.edit("file", "new");
    sleep(HOUR).await;
    assert_eq!(world.network.login_count("devbox"), 1);
    assert_eq!(world.automatic().await, None);

    world.report().await;
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

#[tokio::test(start_paused = true)]
async fn opens_after_a_check_of_the_server() {
    let mut world = World::watched(&["devbox"]).await;
    world.restart().await;
    world.edit("file", "new");
    sleep(HOUR).await;

    world.syncs.server_changed(&server("devbox")).await.unwrap();
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

/// `server_changed` notifies automatic flushes even when the server's configured command changed.
#[tokio::test(start_paused = true)]
async fn opens_after_a_check_with_another_remote_command() {
    let world = World::watched(&["devbox"]).await;

    let mut config = fs::read_to_string(world.network.config_path()).unwrap();
    config.push_str("remote_command = \"other-yonder\"\n");
    fs::write(world.network.config_path(), config).unwrap();

    world.edit("file", "new");
    world.syncs.server_changed(&server("devbox")).await.unwrap();
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

/// Cancelling a command mid-login still marks the server as tried so automatic flushes can connect.
#[tokio::test(start_paused = true)]
async fn opens_after_a_command_was_cancelled() {
    let world = World::watched(&["devbox"]).await;

    world.network.set("devbox", Condition::Hangs);
    world.network.cut("devbox").await;
    let list = tokio::time::timeout(Duration::from_secs(1), world.syncs.list());
    assert!(list.await.is_err());

    world.network.set("devbox", Condition::Up);
    world.edit("file", "new");
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

/// A command started before a configuration edit must not revert the server state to the old configuration.
#[tokio::test(start_paused = true)]
async fn opens_after_a_command_that_started_before_the_configuration_changed() {
    let world = World::watched(&["buildbox", "devbox"]).await;

    world.network.set_delay("buildbox", Duration::from_secs(8));
    let status = tokio::spawn({
        let syncs = Arc::clone(&world.syncs);
        async move { syncs.status(name("my-project")).await }
    });
    sleep(Duration::from_secs(1)).await;

    let mut config = fs::read_to_string(world.network.config_path()).unwrap();
    // The last server in the file is `devbox`.
    config.push_str("remote_command = \"other-yonder\"\n");
    fs::write(world.network.config_path(), config).unwrap();
    world.syncs.server_changed(&server("devbox")).await.unwrap();
    status.await.unwrap().unwrap();

    world.edit("file", "new");
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

/// `verify` and `status` are read-only, so neither marks the server as used for automatic flushes.
#[tokio::test(start_paused = true)]
async fn is_not_used_after_a_command_that_only_looks_at_files() {
    for verifies in [true, false] {
        let mut world = World::watched(&["devbox"]).await;

        world.stop_watching().await;
        fs::write(world.network.path("my-project/file"), "ours").unwrap();
        fs::write(world.network.path("devbox/my-project/file"), "theirs").unwrap();
        world.restart().await;

        if verifies {
            let name = name("my-project");
            world.syncs.verify(&name, BTreeSet::new()).await.unwrap();
        } else {
            world.syncs.status(name("my-project")).await.unwrap();
        }

        sleep(HOUR).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("theirs"));

        world.report().await;
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("ours"));
    }
}

/// Reconfiguring a server name to point to another machine triggers a full copy there.
#[tokio::test(start_paused = true)]
async fn to_another_machine_starts_with_everything() {
    let world = World::new(&["devbox", "other"]);

    lead_to(&world, "devbox").await;
    world.create(&["devbox"], true).await.unwrap();
    sleep(SOON).await;
    assert!(world.on("devbox", "file").is_some());

    lead_to(&world, "other").await;
    world.create(&["devbox"], true).await.unwrap();
    sleep(SOON).await;
    assert_eq!(world.on("other", "file").as_deref(), Some("content"));

    world.edit("file", "new");
    sleep(SOON).await;
    lead_to(&world, "devbox").await;
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

/// Running `create` after the server copy was deleted wakes automatic flushes to copy files again.
#[tokio::test(start_paused = true)]
async fn to_a_server_that_lost_the_directory_brings_it_back() {
    let world = World::watched(&["devbox"]).await;
    fs::remove_dir_all(world.network.path("devbox/my-project")).unwrap();

    world.create(&["devbox"], true).await.unwrap();
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
}

/// Running `create` when the server already has the sync leaves server-side edits untouched.
#[tokio::test(start_paused = true)]
async fn to_a_server_that_has_the_sync_leaves_its_files_alone() {
    let world = World::watched(&["devbox"]).await;
    fs::write(world.network.path("devbox/my-project/file"), "theirs").unwrap();

    world.create(&["devbox"], true).await.unwrap();
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("theirs"));
}

/// Windows does not allow renaming an open data root (and no Yonder server runs on Windows).
#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn to_a_new_data_root_starts_with_everything() {
    let world = World::watched(&["devbox"]).await;
    fs::rename(world.network.path("devbox"), world.network.path("moved")).unwrap();
    fs::create_dir(world.network.path("devbox")).unwrap();

    world.create(&["devbox"], true).await.unwrap();
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
}

/// Flushing `buildbox` repeatedly must not trigger extra retry attempts on an unreachable `devbox`.
#[tokio::test(start_paused = true)]
async fn is_not_tried_after_every_command_for_another_server() {
    let world = World::watched(&["buildbox", "devbox"]).await;

    world.network.set("devbox", Condition::Down);
    world.network.cut("devbox").await;
    world.edit("file", "new");

    for _ in 0..120 {
        assert!(world.flush_to("buildbox").await.up_to_date);
        sleep(Duration::from_secs(1)).await;
    }

    let attempts = world.automatic().await.unwrap().flush_count - 1;
    assert!((3..=5).contains(&attempts), "{attempts} attempts");
}

#[tokio::test(start_paused = true)]
async fn opens_after_a_start_that_follows_a_restart() {
    for condition in [Condition::Up, Condition::Down] {
        let mut world = World::watched(&["devbox"]).await;
        world.stop().await;
        world.restart().await;
        fs::write(world.network.path("my-project/file"), "new").unwrap();
        world.network.set("devbox", condition);

        let started = world
            .syncs
            .start(&name("my-project"), true, None)
            .await
            .unwrap();
        assert_eq!(started.watching, Watching::On);

        if let Condition::Down = condition {
            let [unavailable] = &started.unavailable_servers[..] else {
                panic!("{started:?}");
            };
            assert_eq!(unavailable.error.code, "server-unreachable");
            world.network.set("devbox", Condition::Up);
            sleep(schedule::LAST_RETRY).await;
        }

        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
    }
}

/// After a configuration change, automatic flushes wait for a command because the server may now point to
/// another machine.
#[tokio::test(start_paused = true)]
async fn opens_after_a_change_of_the_configuration_only_for_a_command() {
    let world = World::watched(&["devbox"]).await;
    world.lead_to_another_root();

    world.edit("file", "new");
    sleep(HOUR).await;
    assert_eq!(world.network.login_count("devbox"), 1);
    assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
}

#[tokio::test(start_paused = true)]
async fn opens_again_after_it_was_lost() {
    let world = World::watched(&["devbox"]).await;
    world.network.cut("devbox").await;

    // Let the daemon notice the disconnect so a local change afterwards proves it does not wait for backoff.
    sleep(schedule::PAUSE).await;
    world.edit("file", "new");
    sleep(schedule::PAUSE * 2).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

#[tokio::test(start_paused = true)]
async fn is_tried_again_after_a_failure() {
    let world = World::watched(&["devbox"]).await;
    world.network.set("devbox", Condition::Down);
    world.network.cut("devbox").await;
    world.edit("file", "new");

    // After about 1, 16, 46 and 106 seconds.
    sleep(Duration::from_secs(120)).await;
    assert_eq!(world.network.login_count("devbox"), 1 + 4);
    let error = world.automatic().await.unwrap().error.unwrap();
    assert_eq!(error.code, "server-unreachable");

    world.network.set("devbox", Condition::Up);
    sleep(schedule::LAST_RETRY).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
    assert_eq!(world.automatic().await.unwrap().error, None);
}

/// Repeated local edits must not trigger rapid login attempts, because an SSH server can block the address.
#[tokio::test(start_paused = true)]
async fn is_not_tried_after_every_change() {
    let world = World::watched(&["devbox"]).await;
    world.network.set("devbox", Condition::Down);
    world.network.cut("devbox").await;

    for _ in 0..60 {
        world.edit("file", "new");
        sleep(Duration::from_secs(1)).await;
    }

    let login_count = world.network.login_count("devbox") - 1;
    assert!((3..=5).contains(&login_count), "{login_count} logins");
}

#[tokio::test(start_paused = true)]
async fn is_never_repeated_after_a_refused_login() {
    let world = World::watched(&["devbox"]).await;
    world.network.set("devbox", Condition::RefusesLogins);
    world.network.cut("devbox").await;

    for _ in 0..5 {
        world.edit("file", "new");
        sleep(HOUR).await;
    }

    assert_eq!(world.network.login_count("devbox"), 2);
    let error = world.automatic().await.unwrap().error.unwrap();
    assert_eq!(error.code, "server-auth-failed");
    let hint = error.hint.unwrap();
    assert!(!hint.contains("Yonder retries within"), "{hint}");
}

/// After a background connection failure other than a refused login, an explicit flush waits out the
/// connection retry delay so the user does not get an error from an unseen attempt.
#[tokio::test(start_paused = true)]
async fn is_tried_again_by_a_flush_of_the_user() {
    let world = World::watched(&["devbox"]).await;
    world.network.set("devbox", Condition::Down);
    world.network.cut("devbox").await;
    world.edit("file", "new");
    sleep(SOON).await;
    assert!(world.automatic().await.unwrap().error.is_some());

    world.network.set("devbox", Condition::Up);
    assert!(world.flush().await.up_to_date);
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

#[tokio::test(start_paused = true)]
async fn to_a_stuck_server_does_not_hold_up_another() {
    let world = World::watched(&["buildbox", "devbox"]).await;
    let stuck = Condition::Answers(|_| Vec::new());
    world.network.set("devbox", stuck);
    world.network.cut("devbox").await;

    for content in ["one", "two"] {
        world.edit("file", content);
        sleep(SOON).await;
        assert_eq!(world.on("buildbox", "file").as_deref(), Some(content));
    }
}

/// Reconfiguring a server to another machine still triggers a copy even while a command holds the old
/// connection.
#[tokio::test(start_paused = true)]
async fn to_another_machine_counts_while_a_command_uses_the_old_one() {
    let world = World::new(&["devbox", "other"]);

    for machine in ["devbox", "other"] {
        lead_to(&world, machine).await;
        world.create(&["devbox"], true).await.unwrap();
        sleep(SOON).await;
        assert!(world.on(machine, "file").is_some());
    }

    world.edit("file", "new");
    sleep(SOON).await;

    world.network.set_delay("other", Duration::from_secs(8));
    let list = tokio::spawn({
        let syncs = Arc::clone(&world.syncs);
        async move { syncs.list().await }
    });
    sleep(Duration::from_secs(1)).await;

    lead_to(&world, "devbox").await;
    let _ = list.await.unwrap();
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

/// If the server directory is deleted right before `CreateSync`, `create` recreates it and wakes automatic
/// flushes.
#[tokio::test(start_paused = true)]
async fn to_a_server_that_loses_the_directory_during_a_creation_brings_it_back() {
    let world = World::watched(&["devbox"]).await;

    let theirs = world.network.path("devbox/my-project");
    let is_meant = |request: &Request| matches!(request, Request::CreateSync(_));
    world.network.before("devbox", is_meant, move || {
        fs::remove_dir_all(theirs).unwrap();
    });

    world.create(&["devbox"], true).await.unwrap();
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
}

/// Even if the reply to `CreateSync` times out, the server creates the directory and automatic flushes bring
/// the files back.
#[tokio::test(start_paused = true)]
async fn to_a_server_whose_answer_to_a_creation_is_lost_brings_the_files_back() {
    let world = World::watched(&["devbox"]).await;
    fs::remove_dir_all(world.network.path("devbox/my-project")).unwrap();

    world.network.set_delay("devbox", Duration::from_secs(1));
    let slow_down = async {
        // Increase the delay while the reachability check is in flight so only `CreateSync` times out.
        sleep(Duration::from_millis(500)).await;
        world.network.set_delay("devbox", Duration::from_secs(70));
    };
    let (created, ()) = tokio::join!(world.create(&["devbox"], true), slow_down);
    assert!(created.is_err());

    world.network.set_delay("devbox", Duration::ZERO);
    sleep(HOUR).await;
    assert!(world.network.path("devbox/my-project").is_dir());
    assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
}

/// After backoff has grown, repairing the sync or server configuration wakes automatic flushes immediately.
#[tokio::test(start_paused = true)]
async fn is_used_at_once_after_a_repair() {
    let world = World::watched(&["devbox"]).await;
    fs::remove_dir_all(world.network.path("devbox/my-project")).unwrap();
    world.edit("file", "new");
    sleep(HOUR).await;

    world.create(&["devbox"], true).await.unwrap();
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));

    let config = fs::read_to_string(world.network.config_path()).unwrap();
    fs::write(world.network.config_path(), "").unwrap();
    world.edit("file", "newer");
    sleep(HOUR).await;

    fs::write(world.network.config_path(), config).unwrap();
    world.syncs.server_changed(&server("devbox")).await.unwrap();
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("newer"));
}

/// Behaviour when a connection drops while no local changes are pending.
mod lost_by_an_idle_sync {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn opens_again_without_a_command() {
        let world = World::watched(&["devbox"]).await;
        world.network.cut("devbox").await;
        world.edit_unnoticed();
        sleep(schedule::FIRST_RETRY - Duration::from_secs(1)).await;
        assert_eq!(world.network.login_count("devbox"), 1);

        sleep(Duration::from_secs(1) + SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));

        sleep(HOUR).await;
        assert_eq!(world.network.login_count("devbox"), 2);
    }

    /// A command that finished before the disconnect must not trigger an immediate reconnect afterwards.
    #[tokio::test(start_paused = true)]
    async fn does_not_open_at_once_because_of_a_command_before_the_end() {
        // Repeat because scheduling order could otherwise drain the notification first by chance.
        for _ in 0..20 {
            let world = World::watched(&["devbox"]).await;
            world.edit("file", "new");
            sleep(schedule::PAUSE / 2).await;
            assert!(world.flush().await.up_to_date);

            world.network.cut("devbox").await;
            sleep(schedule::FIRST_RETRY - Duration::from_secs(1)).await;
            assert_eq!(world.network.login_count("devbox"), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn opens_again_within_minutes_after_the_server_was_away_for_long() {
        let world = World::watched(&["devbox"]).await;
        world.network.set("devbox", Condition::Down);
        world.network.cut("devbox").await;
        sleep(HOUR).await;

        world.edit_unnoticed();
        world.network.set("devbox", Condition::Up);
        sleep(schedule::LAST_RETRY + SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
    }

    /// When the watch has failed (so `copied` is 0), a dropped connection must not spin the daemon in a tight
    /// loop.
    #[test]
    fn does_not_hang_the_daemon_when_the_watch_has_failed() {
        let (done, is_done) = std::sync::mpsc::channel();

        // Run on a dedicated thread so a busy loop cannot block the test timeout.
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .unwrap();
            runtime.block_on(async {
                let mut world = World::watched(&["devbox"]).await;
                world.stop_watching().await;
                let directory = world.network.path("my-project");
                fs::rename(&directory, world.network.path("moved")).unwrap();
                world.restart().await;
                world.report().await;

                world.network.cut("devbox").await;
                sleep(HOUR).await;
                assert_eq!(world.network.login_count("devbox"), 2);
            });

            done.send(()).unwrap();
        });

        is_done
            .recv_timeout(Duration::from_secs(30))
            .expect("the daemon hangs");
    }

    /// Removing a server from the configuration closes its connection so the data root lock is released.
    #[tokio::test(start_paused = true)]
    async fn closes_when_the_user_removes_the_server() {
        let world = World::watched(&["devbox"]).await;
        world.network.configure(&[]);
        world.syncs.config().await.unwrap();
        world.network.configure(&["devbox"]);

        // A second daemon can only connect if the first released the data root lock.
        let list = world.network.syncs().list().await.unwrap();
        assert_eq!(list.syncs[0].servers[0].state, State::Connected);
    }

    /// Repeated disconnects from the server must back off so an SSH server does not block the address.
    #[tokio::test(start_paused = true)]
    async fn is_not_opened_all_the_time_when_the_server_ends_each_one() {
        let world = World::watched(&["devbox"]).await;
        for _ in 0..600 {
            world.network.cut_if_connected("devbox").await;
            sleep(Duration::from_millis(100)).await;
        }

        let login_count = world.network.login_count("devbox") - 1;
        assert!((3..=4).contains(&login_count), "{login_count} logins");
    }

    /// Succeeding at login only to disconnect mid-flush must still back off instead of looping immediately.
    #[tokio::test(start_paused = true)]
    async fn is_not_opened_all_the_time_when_each_flush_breaks_it() {
        let world = World::watched(&["devbox"]).await;
        world.network.cut_after("devbox", &[150; 1000]);
        world.network.cut("devbox").await;

        // Two scheduled attempts, each making up to 2 extra reconnections.
        sleep(Duration::from_secs(60)).await;
        assert_eq!(world.network.login_count("devbox"), 1 + 6);
    }

    /// Once a command reconnects to the server, automatic flushes use it immediately instead of waiting for
    /// backoff.
    #[tokio::test(start_paused = true)]
    async fn is_used_at_once_when_a_command_opens_it_first() {
        let world = World::watched(&["devbox"]).await;
        world.network.cut("devbox").await;
        world.edit_unnoticed();
        sleep(SOON).await;

        world.report().await;
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));

        sleep(HOUR).await;
        assert_eq!(world.network.login_count("devbox"), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn is_opened_only_by_a_command_after_a_refused_login() {
        let world = World::watched(&["devbox"]).await;
        world.network.set("devbox", Condition::RefusesLogins);
        world.network.cut("devbox").await;
        sleep(HOUR).await;
        assert_eq!(world.network.login_count("devbox"), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn is_opened_only_by_a_command_after_a_change_of_the_configuration() {
        let world = World::watched(&["devbox"]).await;
        world.lead_to_another_root();
        world.network.cut("devbox").await;
        sleep(HOUR).await;
        assert_eq!(world.network.login_count("devbox"), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn is_not_opened_after_the_sync_was_stopped() {
        // Before the first attempt, and during it.
        for (wait, login_count) in [(5, 1), (20, 2)] {
            let world = World::watched(&["devbox"]).await;
            world.network.set("devbox", Condition::Hangs);
            world.network.cut("devbox").await;
            sleep(Duration::from_secs(wait)).await;

            world.stop().await;
            sleep(HOUR).await;
            assert_eq!(world.network.login_count("devbox"), login_count);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn is_tried_once_at_a_time_for_many_syncs() {
        let world = World::watched(&["devbox"]).await;
        for number in 1..20 {
            let sync = format!("sync-{number}");
            let directory = world.network.path(&sync);
            fs::create_dir(&directory).unwrap();
            let servers = [server("devbox")].into();
            world
                .syncs
                .create(NewSync {
                    name: name(&sync),
                    directory,
                    servers,
                    is_watched: true,
                    keeps_remote: false,
                    base: None,
                    skipped: None,
                })
                .await
                .unwrap();
        }

        sleep(SOON).await;
        world.network.set("devbox", Condition::Hangs);
        world.network.cut("devbox").await;

        // Each attempt takes 15 seconds. They begin after 15 and 60 seconds.
        for (wait, attempts) in [(20, 1), (45, 2), (55, 2)] {
            sleep(Duration::from_secs(wait)).await;
            assert_eq!(world.network.login_count("devbox"), 1 + attempts);
        }
    }
}
