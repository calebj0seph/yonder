use super::*;

/// A login can ask for a touch of a key.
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

/// The command would otherwise not start what waits for the server.
#[tokio::test(start_paused = true)]
async fn opens_after_a_check_with_another_remote_command() {
    let world = World::watched(&["devbox"]).await;
    let config = fs::read_to_string(world.network.config_path()).unwrap();
    let config = format!("{config}remote_command = \"other-yonder\"\n");
    fs::write(world.network.config_path(), config).unwrap();
    world.edit("file", "new");
    world.syncs.server_changed(&server("devbox")).await.unwrap();
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

/// The user can stop a command while it logs in.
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

/// The command would otherwise go back to the old configuration for everyone.
#[tokio::test(start_paused = true)]
async fn opens_after_a_command_that_started_before_the_configuration_changed() {
    let world = World::watched(&["buildbox", "devbox"]).await;
    world.network.set_delay("buildbox", Duration::from_secs(8));
    let status = tokio::spawn({
        let syncs = Arc::clone(&world.syncs);
        async move { syncs.status(name("my-project")).await }
    });
    sleep(Duration::from_secs(1)).await;
    let config = fs::read_to_string(world.network.config_path()).unwrap();
    // The last server in the file is `devbox`.
    let config = format!("{config}remote_command = \"other-yonder\"\n");
    fs::write(world.network.config_path(), config).unwrap();
    world.syncs.server_changed(&server("devbox")).await.unwrap();
    status.await.unwrap().unwrap();
    world.edit("file", "new");
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

/// Both promise that they change no file, and show what a flush would do.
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
            let verified = world.syncs.verify(&name, BTreeSet::new()).await;
            verified.unwrap();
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

/// The other machine has nothing of the sync yet.
#[tokio::test(start_paused = true)]
async fn to_another_machine_starts_with_everything() {
    let world = World::new(&["devbox", "other"]);
    let lead_to = async |machine: &str| {
        let config =
            format!("[servers.devbox]\ndestination = \"{machine}\"\nroot = \"/srv/yonder\"\n");
        fs::write(world.network.config_path(), config).unwrap();
        world.syncs.server_changed(&server("devbox")).await.unwrap();
    };
    lead_to("devbox").await;
    world.create(&["devbox"], true).await.unwrap();
    sleep(SOON).await;
    assert!(world.on("devbox", "file").is_some());
    lead_to("other").await;
    world.create(&["devbox"], true).await.unwrap();
    sleep(SOON).await;
    assert_eq!(world.on("other", "file").as_deref(), Some("content"));

    world.edit("file", "new");
    sleep(SOON).await;
    lead_to("devbox").await;
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

/// `create` says that the files are copied again.
#[tokio::test(start_paused = true)]
async fn to_a_server_that_lost_the_directory_brings_it_back() {
    let world = World::watched(&["devbox"]).await;
    fs::remove_dir_all(world.network.path("devbox/my-project")).unwrap();
    world.create(&["devbox"], true).await.unwrap();
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
}

/// A second `create` finds nothing to create.
#[tokio::test(start_paused = true)]
async fn to_a_server_that_has_the_sync_leaves_its_files_alone() {
    let world = World::watched(&["devbox"]).await;
    fs::write(world.network.path("devbox/my-project/file"), "theirs").unwrap();
    world.create(&["devbox"], true).await.unwrap();
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("theirs"));
}

/// Windows, where no server runs, does not allow a user to move the data root.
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

/// Someone uses one server all the time, and the other one is off.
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
        let started = world.syncs.start(&name("my-project"), true).await.unwrap();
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

/// The configuration can lead to another machine now.
#[tokio::test(start_paused = true)]
async fn opens_after_a_change_of_the_configuration_only_for_a_command() {
    let world = World::watched(&["devbox"]).await;
    let config = fs::read_to_string(world.network.config_path()).unwrap();
    let config = config.replace("/srv/yonder", "/srv/other");
    fs::write(world.network.config_path(), config).unwrap();
    world.edit("file", "new");
    sleep(HOUR).await;
    assert_eq!(world.network.login_count("devbox"), 1);
    assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
}

#[tokio::test(start_paused = true)]
async fn opens_again_after_it_was_lost() {
    let world = World::watched(&["devbox"]).await;
    world.network.cut("devbox").await;
    world.edit("file", "new");
    sleep(SOON).await;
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

/// An SSH server can block an address from which failures come quickly.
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
    assert!(!hint.contains("Yonder tries again"), "{hint}");
}

/// The error of an attempt that the user did not see would be a surprise.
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

/// A command that waits for a server keeps the connection to it.
#[tokio::test(start_paused = true)]
async fn to_another_machine_counts_while_a_command_uses_the_old_one() {
    let world = World::new(&["devbox", "other"]);
    let lead_to = async |machine: &str| {
        let config =
            format!("[servers.devbox]\ndestination = \"{machine}\"\nroot = \"/srv/yonder\"\n");
        fs::write(world.network.config_path(), config).unwrap();
        world.syncs.server_changed(&server("devbox")).await.unwrap();
    };
    for machine in ["devbox", "other"] {
        lead_to(machine).await;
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
    lead_to("devbox").await;
    let _ = list.await.unwrap();
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

/// The server makes the directory again, whatever it said a moment before.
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

/// The server still makes the directory when the request arrives.
#[tokio::test(start_paused = true)]
async fn to_a_server_whose_answer_to_a_creation_is_lost_brings_the_files_back() {
    let world = World::watched(&["devbox"]).await;
    fs::remove_dir_all(world.network.path("devbox/my-project")).unwrap();
    world.network.set_delay("devbox", Duration::from_secs(1));
    let slow_down = async {
        // Only the first question, whether the server is there, is on its way by then.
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

/// The waits between the attempts have grown until then.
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
