//! Without the file, a flush copies everything that it left out. That can be a mistake, for example after a
//! switch to an older version of the project.

use std::thread;

use tokio::runtime::Handle;

use super::*;
use crate::{ipc::flush::FlushReport, test_moments};

async fn world() -> World {
    let world = World::watched(&["devbox"]).await;
    world.edit(".yonderignore", "secret\n");
    world.edit("secret", "secret");
    sleep(SOON).await;
    assert!(world.on("devbox", ".yonderignore").is_some());
    fs::remove_file(world.network.path("my-project/.yonderignore")).unwrap();
    world
}

impl World {
    async fn go_on_without_ignore_file(&self) -> Result<FlushReport, CliError> {
        let wanted = FlushedSyncs::WithoutIgnoreFile(name("my-project"));
        self.syncs.flush(wanted, BTreeSet::new(), None).await
    }
}

#[track_caller]
fn expect_gone(copy: &FlushedCopy) {
    assert_eq!(copy.error.as_ref().unwrap().code, "ignore-file-gone");
}

fn report_removal(world: &World) {
    let watchers = &world.network.watchers;
    watchers.report_change(".yonderignore", ChangeKind::Removed);
}

#[tokio::test(start_paused = true)]
async fn ends_the_copying_until_it_is_back() {
    let world = world().await;
    report_removal(&world);
    world.edit("file", "new");
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "secret"), None);
    let error = world.automatic().await.unwrap().error.unwrap();
    assert_eq!(error.code, "ignore-file-gone");
    let hint = error.hint.unwrap();
    let command = "`yonder flush my-project --without-ignore-file`";
    assert!(hint.contains(command), "{hint}");

    world.edit(".yonderignore", "secret\n");
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
    assert_eq!(world.on("devbox", "secret"), None);
    assert_eq!(world.automatic().await.unwrap().error, None);
}

/// The daemon then gets the index from the server.
#[tokio::test(start_paused = true)]
async fn ends_the_copying_after_a_restart() {
    let mut world = world().await;
    world.restart().await;
    world.report().await;
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "secret"), None);
}

#[tokio::test(start_paused = true)]
async fn makes_every_command_say_so() {
    let mut world = world().await;
    let sync = name("my-project");
    for _ in 0..2 {
        expect_gone(&world.flush().await);
        expect_gone(&world.flush().await);
        let status = world.syncs.status(sync.clone()).await;
        assert_eq!(status.unwrap_err().code, "ignore-file-gone");
        let verification = world.syncs.verify(&sync, BTreeSet::new()).await;
        assert_eq!(verification.unwrap_err().code, "ignore-file-gone");
        assert_eq!(world.on("devbox", "secret"), None);
        world.restart().await;
    }
}

/// All servers get the same files, and the user has decided about the sync.
#[tokio::test(start_paused = true)]
async fn is_accepted_with_the_option_for_all_servers() {
    let world = World::watched(&["buildbox", "devbox"]).await;
    world.edit(".yonderignore", "secret\n");
    world.edit("secret", "secret");
    sleep(SOON).await;
    fs::remove_file(world.network.path("my-project/.yonderignore")).unwrap();
    report_removal(&world);
    sleep(SOON).await;
    let wanted = FlushedSyncs::WithoutIgnoreFile(name("my-project"));
    let servers = BTreeSet::from([server("buildbox")]);
    let flushed = world.syncs.flush(wanted, servers, None).await.unwrap();
    assert!(flushed.syncs[0].servers[0].up_to_date);
    assert!(world.on("buildbox", "secret").is_some());
    sleep(SOON).await;
    assert!(world.on("devbox", "secret").is_some());
}

#[tokio::test(start_paused = true)]
async fn is_missed_again_after_a_new_one() {
    let world = world().await;
    world.go_on_without_ignore_file().await.unwrap();
    world.edit(".yonderignore", "other\n");
    world.edit("other", "secret");
    sleep(SOON).await;
    fs::remove_file(world.network.path("my-project/.yonderignore")).unwrap();
    expect_gone(&world.flush().await);
    assert_eq!(world.on("devbox", "other"), None);
}

#[tokio::test(start_paused = true)]
async fn stays_accepted_when_the_flush_fails() {
    let world = world().await;
    world.network.set("devbox", Condition::Down);
    world.network.cut("devbox").await;
    let flushed = world.go_on_without_ignore_file().await.unwrap();
    assert!(!flushed.syncs[0].servers[0].up_to_date);
    world.network.set("devbox", Condition::Up);
    sleep(HOUR).await;
    assert!(world.on("devbox", "secret").is_some());
}

/// The task that stores the reports of the watcher can have something else to do first.
#[tokio::test(start_paused = true)]
async fn stays_accepted_when_its_last_report_is_stored_later() {
    let world = world().await;
    let key = key(&world.syncs, "my-project").await.unwrap();
    let sync = world.registered().await;
    let watchers = &world.network.watchers;
    watchers.report_change(".yonderignore", ChangeKind::Modified);
    let accept = world.syncs.accept_missing_ignore_file(&key, &sync);
    let runtime = Handle::current();
    // Meanwhile this thread cannot run that task.
    let accepted = thread::scope(|scope| scope.spawn(|| runtime.block_on(accept)).join().unwrap());
    accepted.unwrap();
    sleep(SOON).await;
    assert!(world.on("devbox", "secret").is_some());
}

/// On macOS, a report can come long after the change.
#[tokio::test(start_paused = true)]
async fn stays_accepted_when_its_removal_is_reported_later() {
    let world = world().await;
    world.go_on_without_ignore_file().await.unwrap();
    report_removal(&world);
    world.edit("file", "new");
    sleep(SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
}

/// The option would otherwise have an effect later, when nobody expects that.
#[tokio::test(start_paused = true)]
async fn cannot_be_accepted_while_something_has_its_name() {
    let world = world().await;
    let path = world.network.path("my-project/.yonderignore");
    fs::write(&path, "secret\n").unwrap();
    let refused = world.go_on_without_ignore_file().await;
    assert_eq!(refused.unwrap_err().code, "ignore-file-exists");
    fs::remove_file(&path).unwrap();
    expect_gone(&world.flush().await);
    fs::create_dir(&path).unwrap();
    let refused = world.go_on_without_ignore_file().await;
    assert_eq!(refused.unwrap_err().code, "ignore-file-exists");
}

/// The user named a server that does not have the sync, so nothing is accepted.
#[tokio::test(start_paused = true)]
async fn is_not_accepted_by_a_wrong_command() {
    let world = World::new(&["buildbox", "devbox"]);
    fs::write(world.network.path("my-project/.yonderignore"), "").unwrap();
    world.create(&["devbox"], true).await.unwrap();
    sleep(SOON).await;
    fs::remove_file(world.network.path("my-project/.yonderignore")).unwrap();
    let wanted = FlushedSyncs::WithoutIgnoreFile(name("my-project"));
    let servers = BTreeSet::from([server("buildbox")]);
    assert!(world.syncs.flush(wanted, servers, None).await.is_err());
    expect_gone(&world.flush().await);
}

/// The option would otherwise have an effect when the sync starts again.
#[tokio::test(start_paused = true)]
async fn is_not_accepted_for_a_stopped_sync() {
    let world = world().await;
    world.stop().await;
    let refused = world.go_on_without_ignore_file().await;
    assert_eq!(refused.unwrap_err().code, "sync-stopped");
    world.syncs.start(&name("my-project"), true).await.unwrap();
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "secret"), None);
    expect_gone(&world.flush().await);
}

/// This is what most syncs are like.
#[tokio::test(start_paused = true)]
async fn is_nothing_to_a_sync_that_never_had_it() {
    let mut world = World::watched(&["devbox"]).await;
    let sync = name("my-project");
    for content in ["one", "two"] {
        world.edit("file", content);
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some(content));
        assert_eq!(world.automatic().await.unwrap().error, None);
        assert!(world.flush().await.up_to_date);
        assert!(world.syncs.status(sync.clone()).await.is_ok());
        assert!(world.syncs.verify(&sync, BTreeSet::new()).await.is_ok());
        world.restart().await;
        world.report().await;
    }
}

#[tokio::test(start_paused = true)]
async fn is_forgotten_with_the_sync() {
    let world = world().await;
    let sync = name("my-project");
    world.syncs.delete(sync, false, true).await.unwrap();
    world.create(&["devbox"], true).await.unwrap();
    sleep(SOON).await;
    assert!(world.on("devbox", "secret").is_some());
}

/// Its index never had the file.
#[tokio::test(start_paused = true)]
async fn is_missed_for_a_server_that_was_off() {
    let world = World::watched(&["buildbox", "devbox"]).await;
    world.network.set("devbox", Condition::Down);
    world.network.cut("devbox").await;
    world.edit(".yonderignore", "secret\n");
    world.edit("secret", "secret");
    sleep(SOON).await;
    assert!(world.on("buildbox", ".yonderignore").is_some());
    fs::remove_file(world.network.path("my-project/.yonderignore")).unwrap();
    report_removal(&world);
    world.network.set("devbox", Condition::Up);
    sleep(HOUR).await;
    for on in ["buildbox", "devbox"] {
        assert_eq!(world.on(on, "secret"), None, "on {on}");
    }
}

/// The flush then removes the file from the server.
#[tokio::test(start_paused = true)]
async fn is_missed_when_it_went_away_during_a_flush() {
    let world = World::watched(&["devbox"]).await;
    world.edit(".yonderignore", "secret\n");
    world.edit("secret", "secret");
    sleep(SOON).await;
    // This comes before the file, and takes longer than a deletion.
    let mut noise = vec![0; 24 * 1024 * 1024];
    getrandom::fill(&mut noise).unwrap();
    fs::write(world.network.path("my-project/!large"), noise).unwrap();
    let before = world.network.change_count("devbox");
    world.edit(".yonderignore", "secret\nother\n");
    sleep(schedule::PAUSE).await;
    // The clock stands still while a thread reads files.
    while world.network.change_count("devbox") == before {
        tokio::task::yield_now().await;
    }
    fs::remove_file(world.network.path("my-project/.yonderignore")).unwrap();
    report_removal(&world);
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "secret"), None);
    assert_eq!(
        world.automatic().await.unwrap().error.unwrap().code,
        "ignore-file-gone"
    );
}

#[cfg(any(windows, target_os = "macos"))]
#[tokio::test(start_paused = true)]
async fn is_missed_under_another_capitalisation() {
    let world = World::watched(&["devbox"]).await;
    world.edit(".YonderIgnore", "secret\n");
    world.edit("secret", "secret");
    // No scan can find it, so only the report counts.
    fs::remove_file(world.network.path("my-project/.YonderIgnore")).unwrap();
    report_removal(&world);
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "secret"), None);
}

/// No server ever gets it.
#[tokio::test(start_paused = true)]
async fn is_missed_when_it_left_out_itself() {
    for restarts in [false, true] {
        let mut world = World::watched(&["devbox"]).await;
        world.edit(".yonderignore", "secret\n.yonderignore\n");
        world.edit("secret", "secret");
        sleep(SOON).await;
        fs::remove_file(world.network.path("my-project/.yonderignore")).unwrap();
        report_removal(&world);
        if restarts {
            world.restart().await;
            world.report().await;
        }
        sleep(HOUR).await;
        assert_eq!(world.on("devbox", "secret"), None);
        expect_gone(&world.flush().await);
        assert_eq!(world.on("devbox", "secret"), None);
    }
}

#[tokio::test(start_paused = true)]
async fn can_have_a_directory_in_its_place() {
    let world = world().await;
    fs::create_dir(world.network.path("my-project/.yonderignore")).unwrap();
    report_removal(&world);
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "secret"), None);
    let error = world.automatic().await.unwrap().error.unwrap();
    assert_eq!(error.code, "ignore-file-unusable");
}

/// It can be large, and nobody uses what a scan learns about it.
#[tokio::test(start_paused = true)]
async fn is_missed_without_a_look_at_other_files() {
    let world = world().await;
    report_removal(&world);
    sleep(SOON).await;
    // Each scan of the whole directory writes this.
    let cache = world.network.path("client/indexes");
    fs::remove_dir_all(&cache).unwrap();
    for _ in 0..3 {
        world.edit("file", "new");
        sleep(SOON).await;
    }
    assert!(!cache.exists());
    assert_eq!(
        world.automatic().await.unwrap().error.unwrap().code,
        "ignore-file-gone"
    );
}

/// The scan starts again without it.
#[tokio::test(start_paused = true)]
async fn is_missed_after_it_went_away_during_the_first_scan() {
    let world = World::new(&["devbox"]);
    let root = world.network.path("my-project");
    fs::write(root.join(".yonderignore"), "secret\n").unwrap();
    fs::write(root.join("secret"), "secret").unwrap();
    let known = LocalDirectory::find(&root).unwrap();
    let remove = move |_| {
        let _ = fs::remove_file(root.join(".yonderignore"));
    };
    test_moments::set(known.path(), Some(Arc::new(remove)));
    world.create(&["devbox"], true).await.unwrap();
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "secret"), None);
    let error = world.automatic().await.unwrap().error.unwrap();
    assert_eq!(error.code, "ignore-file-gone");
}

/// Nobody could use the file, so the scan has no patterns that could tell.
#[tokio::test(start_paused = true)]
async fn is_missed_after_it_was_unusable() {
    let world = World::new(&["devbox"]);
    world.create(&["devbox"], false).await.unwrap();
    fs::write(
        world.network.path("my-project/.yonderignore"),
        b"secret\n\xff",
    )
    .unwrap();
    fs::write(world.network.path("my-project/secret"), "secret").unwrap();
    let error = world.flush().await.error.unwrap();
    assert_eq!(error.code, "ignore-file-unusable");
    fs::remove_file(world.network.path("my-project/.yonderignore")).unwrap();
    world.syncs.start(&name("my-project"), true).await.unwrap();
    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "secret"), None);
}

/// The disk can be full. Without the note, nobody would miss the file later.
#[tokio::test(start_paused = true)]
async fn has_to_be_noted_before_anything_is_copied() {
    let world = World::watched(&["devbox"]).await;
    let registry = world.network.path("client/syncs.json");
    let stored = fs::read(&registry).unwrap();
    // Nothing can take the place of a directory with a file.
    fs::remove_file(&registry).unwrap();
    fs::create_dir_all(registry.join("in-the-way")).unwrap();
    world.edit(".yonderignore", "secret\n");
    world.edit("secret", "secret");
    sleep(SOON).await;
    assert!(world.automatic().await.unwrap().error.is_some());
    assert_eq!(world.on("devbox", ".yonderignore"), None);

    fs::remove_dir_all(&registry).unwrap();
    fs::write(&registry, stored).unwrap();
    assert!(world.flush().await.up_to_date);
    fs::remove_file(world.network.path("my-project/.yonderignore")).unwrap();
    expect_gone(&world.flush().await);
}

/// The next thing that changes the list of syncs stores it. No scan finds the file again.
#[tokio::test(start_paused = true)]
async fn is_missed_after_it_could_not_be_noted_at_first() {
    for stops in [false, true] {
        let mut world = World::watched(&["devbox"]).await;
        let registry = world.network.path("client/syncs.json");
        let stored = fs::read(&registry).unwrap();
        fs::remove_file(&registry).unwrap();
        fs::create_dir_all(registry.join("in-the-way")).unwrap();
        world.edit(".yonderignore", "secret\n");
        world.edit("secret", "secret");
        sleep(SOON).await;
        fs::remove_dir_all(&registry).unwrap();
        fs::write(&registry, stored).unwrap();
        if stops {
            world.stop().await;
            world.restart().await;
            fs::remove_file(world.network.path("my-project/.yonderignore")).unwrap();
            world.syncs.start(&name("my-project"), true).await.unwrap();
        } else {
            fs::remove_file(world.network.path("my-project/.yonderignore")).unwrap();
        }
        expect_gone(&world.flush().await);
        assert_eq!(world.on("devbox", "secret"), None);
    }
}

/// Whoever finds the file notes it, although no server answers and no scan comes to it.
mod is_missed_without_a_server {
    use super::*;

    async fn lose_server(world: &World) {
        world.network.set("devbox", Condition::Down);
        world.network.cut("devbox").await;
    }

    fn write_files(world: &World) {
        let root = world.network.path("my-project");
        fs::write(root.join(".yonderignore"), "secret\n").unwrap();
        fs::write(root.join("secret"), "secret").unwrap();
    }

    fn remove(world: &World) {
        fs::remove_file(world.network.path("my-project/.yonderignore")).unwrap();
    }

    async fn expect_missed(world: &World) {
        world.network.set("devbox", Condition::Up);
        sleep(HOUR).await;
        assert_eq!(world.on("devbox", "secret"), None);
        expect_gone(&world.flush().await);
    }

    /// The user switches to a branch and back before anybody can look at the disk.
    #[tokio::test(start_paused = true)]
    async fn after_a_report() {
        for restarts in [false, true] {
            let mut world = World::watched(&["devbox"]).await;
            lose_server(&world).await;
            write_files(&world);
            remove(&world);
            let watchers = &world.network.watchers;
            watchers.report_change(".yonderignore", ChangeKind::Appeared);
            watchers.report_change("secret", ChangeKind::Appeared);
            report_removal(&world);
            if restarts {
                sleep(SOON).await;
                world.restart().await;
                world.report().await;
            }
            expect_missed(&world).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn after_the_start_of_a_watch() {
        let world = World::watched(&["devbox"]).await;
        world.stop().await;
        lose_server(&world).await;
        write_files(&world);
        world.syncs.start(&name("my-project"), true).await.unwrap();
        remove(&world);
        report_removal(&world);
        expect_missed(&world).await;
    }

    #[tokio::test(start_paused = true)]
    async fn after_a_creation_without_a_watch() {
        let world = World::new(&["devbox"]);
        write_files(&world);
        world.create(&["devbox"], false).await.unwrap();
        remove(&world);
        expect_missed(&world).await;
    }

    #[tokio::test(start_paused = true)]
    async fn after_a_flush_without_a_watch() {
        let world = World::new(&["devbox"]);
        world.create(&["devbox"], false).await.unwrap();
        lose_server(&world).await;
        write_files(&world);
        assert!(!world.flush().await.up_to_date);
        remove(&world);
        expect_missed(&world).await;
    }

    #[tokio::test(start_paused = true)]
    async fn after_the_option_found_it() {
        let world = World::new(&["devbox"]);
        world.create(&["devbox"], false).await.unwrap();
        lose_server(&world).await;
        write_files(&world);
        let refused = world.go_on_without_ignore_file().await;
        assert_eq!(refused.unwrap_err().code, "ignore-file-exists");
        remove(&world);
        expect_missed(&world).await;
    }
}

/// The user has run `yonder flush` while the file was there.
#[tokio::test(start_paused = true)]
async fn is_missed_when_it_goes_away_while_a_flush_waits_for_its_turn() {
    let world = World::watched(&["buildbox", "devbox"]).await;
    world.edit(".yonderignore", "secret\n");
    world.edit("secret", "secret");
    sleep(SOON).await;
    let sync = name("my-project");
    let turn = world.syncs.turn(&world.id().await).await;
    let names = FlushedSyncs::Named(BTreeSet::from([sync.clone()]));
    let flush = tokio::spawn({
        let syncs = Arc::clone(&world.syncs);
        async move { syncs.flush(names, BTreeSet::new(), None).await }
    });
    sleep(SOON).await;
    fs::remove_file(world.network.path("my-project/.yonderignore")).unwrap();
    drop(turn);
    for copy in &flush.await.unwrap().unwrap().syncs[0].servers {
        expect_gone(copy);
        let on = copy.server.to_string();
        assert_eq!(world.on(&on, "secret"), None, "on {on}");
    }
}

/// Nobody waits for the first scan any more when it has found the file.
#[tokio::test(start_paused = true)]
async fn is_missed_after_a_stop_during_the_first_scan() {
    let mut world = World::new(&["buildbox", "devbox"]);
    let root = world.network.path("my-project");
    fs::write(root.join(".yonderignore"), "secret\n").unwrap();
    fs::write(root.join("secret"), "secret").unwrap();
    let known = LocalDirectory::find(&root).unwrap();
    let (has_started, started) = std::sync::mpsc::channel();
    let (goes_on, go_on) = std::sync::mpsc::channel::<()>();
    let go_on = std::sync::Mutex::new(go_on);
    let wait = move |moment| {
        if moment == test_moments::Moment::Between {
            let _ = has_started.send(());
            // This ends when the test drops the other end.
            let _ = go_on.lock().unwrap().recv();
        }
    };
    test_moments::set(known.path(), Some(Arc::new(wait)));
    world.create(&["buildbox", "devbox"], true).await.unwrap();
    // The clock moves on by itself only until the thread waits.
    while started.try_recv().is_err() {
        tokio::time::advance(Duration::from_millis(1)).await;
    }
    world.stop().await;
    test_moments::set(known.path(), None);
    drop(goes_on);

    world.restart().await;
    fs::remove_file(root.join(".yonderignore")).unwrap();
    world.syncs.start(&name("my-project"), true).await.unwrap();
    sleep(HOUR).await;
    for on in ["buildbox", "devbox"] {
        assert_eq!(world.on(on, "secret"), None, "on {on}");
    }
}
