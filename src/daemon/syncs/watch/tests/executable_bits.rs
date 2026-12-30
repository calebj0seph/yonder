//! Executable-bit handling during automatic flushes.

use super::*;

/// On Unix, executable bits come from the file system.
#[cfg(has_server)]
mod from_the_file_system {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    /// Sets the executable bit on a local file and reports the change through the fake watcher.
    fn make_executable(world: &World, path: &str) {
        let file = world.network.path("my-project").join(path);
        fs::set_permissions(file, fs::Permissions::from_mode(0o755)).unwrap();

        let watchers = &world.network.watchers;
        watchers.report_change(path, ChangeKind::Modified);
    }

    fn is_executable(world: &World, path: &str) -> bool {
        let copy = world.network.path("devbox/my-project").join(path);
        fs::metadata(copy).unwrap().permissions().mode() & 0o100 != 0
    }

    #[tokio::test(start_paused = true)]
    async fn arrive_without_the_content() {
        let world = World::watched(&["devbox"]).await;
        let before = world.automatic().await.unwrap();

        make_executable(&world, "file");
        sleep(SOON).await;
        assert!(is_executable(&world, "file"));

        let after = world.automatic().await.unwrap();
        assert_eq!(after.error, None);
        assert_eq!(after.flush_count, before.flush_count + 1);
        assert_eq!(after.sent_files, before.sent_files);
    }

    /// The server adopts the matching hard-linked file, and only an explicit command replaces it to set its
    /// executable bit.
    #[tokio::test(start_paused = true)]
    async fn wait_for_a_command_where_the_server_has_the_file_under_another_name_too() {
        let world = World::watched(&["devbox"]).await;
        let copy = world.network.path("devbox/my-project/script");
        fs::write(&copy, "content").unwrap();
        fs::hard_link(copy, world.network.path("elsewhere")).unwrap();

        world.edit("script", "content");
        make_executable(&world, "script");
        sleep(SOON).await;

        let error = world.automatic().await.unwrap().error.unwrap();
        assert_eq!(error.code, "executable-bit-not-set");
        assert!(!is_executable(&world, "script"));

        let status = world.syncs.status(name("my-project")).await.unwrap();
        let differences = status.syncs[0].servers[0].differences.as_ref();
        assert_eq!(differences.unwrap().change, ["script"]);

        let flushed = world.flush().await;
        assert!(flushed.up_to_date, "{flushed:?}");
        assert_eq!(flushed.changes.unwrap().restored.paths, [""; 0]);
        assert!(is_executable(&world, "script"));
    }

    /// The server cannot `chmod` a hard-linked file, so automatic flushes stop retrying on a failure schedule
    /// and wait for a command.
    #[tokio::test(start_paused = true)]
    async fn that_need_a_new_file_wait_for_a_command() {
        let mut world = World::new(&["devbox"]);
        world.syncs = world.network.syncs_with_check(schedule::CHECK_INTERVAL);
        world.create(&["devbox"], true).await.unwrap();
        sleep(SOON).await;

        let copy = world.network.path("devbox/my-project/file");
        fs::hard_link(copy, world.network.path("elsewhere")).unwrap();
        make_executable(&world, "file");
        sleep(SOON).await;

        let before = world.automatic().await.unwrap();
        sleep(HOUR).await;
        let after = world.automatic().await.unwrap();
        let checks = HOUR.as_secs() / schedule::CHECK_INTERVAL.as_secs();
        assert!((1..=checks).contains(&(after.flush_count - before.flush_count)));

        let error = after.error.unwrap();
        assert_eq!(error.code, "executable-bit-not-set");
        let hint = error.hint.unwrap();
        assert!(hint.contains("`yonder flush my-project"), "{hint}");
        assert!(!hint.contains("Yonder retries within"), "{hint}");
        assert!(!is_executable(&world, "file"));

        // Other files still copy, and a file that fails for another reason is retried normally.
        world.edit("other", "content");
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "other").as_deref(), Some("content"));

        world.network.set_room("devbox", Some(0));
        world.edit("other", "new");
        sleep(SOON).await;
        let error = world.automatic().await.unwrap().error.unwrap();
        assert_eq!(error.code, "server-disk-full");

        world.network.set_room("devbox", None);
        sleep(schedule::LAST_RETRY).await;
        assert_eq!(world.on("devbox", "other").as_deref(), Some("new"));

        assert!(world.flush().await.up_to_date);
        assert!(is_executable(&world, "file"));
        assert_eq!(world.automatic().await.unwrap().error, None);
    }

    /// Setting the executable bit on a hard-linked file requires replacing it, so only that file fails when
    /// the server disk is full.
    #[tokio::test(start_paused = true)]
    async fn that_need_space_fail_only_for_their_file() {
        let world = World::watched(&["devbox"]).await;
        world.edit("other", "content");
        sleep(SOON).await;

        let copy = world.network.path("devbox/my-project/file");
        fs::hard_link(copy, world.network.path("elsewhere")).unwrap();
        world.network.set_room("devbox", Some(0));
        make_executable(&world, "file");
        make_executable(&world, "other");
        sleep(SOON).await;

        assert!(is_executable(&world, "other"));
        assert!(!is_executable(&world, "file"));
        let error = world.automatic().await.unwrap().error.unwrap();
        assert_eq!(error.code, "executable-bit-not-set");

        let flushed = world.flush().await;
        assert_eq!(flushed.error.unwrap().code, "server-disk-full");
        let failed: Vec<_> = flushed.failed.iter().map(|one| &*one.path).collect();
        assert_eq!(failed, ["file"]);

        world.network.set_room("devbox", None);
        assert!(world.flush().await.up_to_date);
        assert!(is_executable(&world, "file"));
    }
}

/// On Windows, executable bits come from git.
#[cfg(windows)]
mod from_git {
    use super::*;
    use crate::{ipc::flush::VerificationResult, sync::index::Executable, test_git::run};

    /// Returns a world with periodic checks enabled where git marks `script` as executable.
    async fn world() -> World {
        let network = network(&["devbox"]);
        let root = network.path("");
        for file in ["file", "script"] {
            fs::write(root.join("my-project").join(file), "content").unwrap();
        }

        run(&root, &["init"]);
        run(&root, &["add", "my-project"]);
        run(&root, &["update-index", "--chmod=+x", "my-project/script"]);

        let syncs = network.syncs_with_check(schedule::CHECK_INTERVAL);
        let world = World { network, syncs };
        world.create(&["devbox"], true).await.unwrap();
        sleep(SOON).await;

        assert_eq!(bit_of_script(&world).await, Executable::Yes);
        world
    }

    fn break_index(world: &World) {
        fs::write(world.network.path(".git/index"), "broken").unwrap();
    }

    /// Returns the server index cached by the daemon for the next flush.
    async fn kept(world: &World) -> Arc<crate::sync::index::Index> {
        let copy = world.syncs.turns.of(&world.id().await);
        let copy = copy.copy(&server("devbox"));
        let known = copy.known.lock().await;
        Arc::clone(&known.as_ref().unwrap().index)
    }

    async fn bit_of_script(world: &World) -> Executable {
        let script = "script".to_owned().try_into().unwrap();
        kept(world).await[&script].executable()
    }

    #[tokio::test(start_paused = true)]
    async fn that_cannot_be_read_do_not_keep_files_from_being_copied() {
        let world = world().await;
        break_index(&world);

        world.edit("file", "new");
        sleep(SOON).await;
        assert_eq!(world.on("devbox", "file").as_deref(), Some("new"));
        assert_eq!(world.automatic().await.unwrap().error, None);
        assert_eq!(bit_of_script(&world).await, Executable::Yes);
    }

    /// Periodic checks still run without resending files or reallocating the cached index when nothing
    /// changed.
    #[tokio::test(start_paused = true)]
    async fn that_cannot_be_read_lead_to_nothing_while_nothing_changes() {
        let world = world().await;
        break_index(&world);

        world.edit("file", "new");
        sleep(SOON).await;
        let (before, index) = (world.automatic().await.unwrap(), kept(&world).await);
        let change_count = world.network.change_count("devbox");

        sleep(HOUR).await;
        let after = world.automatic().await.unwrap();
        assert_eq!(after.error, None);
        let checks = HOUR.as_secs() / schedule::CHECK_INTERVAL.as_secs();
        assert!((1..=checks).contains(&(after.flush_count - before.flush_count)));

        assert_eq!(world.network.change_count("devbox"), change_count);
        assert!(Arc::ptr_eq(&index, &kept(&world).await), "another copy");
    }

    #[tokio::test(start_paused = true)]
    async fn that_cannot_be_read_are_named_by_commands() {
        let world = world().await;
        break_index(&world);

        let sync = name("my-project");
        let status = world.syncs.status(sync.clone()).await.unwrap();
        let shown = &status.syncs[0];
        assert!(
            shown
                .local_files
                .as_ref()
                .unwrap()
                .executable_problem
                .is_some()
        );
        let differences = shown.servers[0].differences.as_ref().unwrap();
        assert_eq!(*differences, Default::default());

        let verified = world.syncs.verify(&sync, BTreeSet::new()).await.unwrap();
        assert_eq!(verified.servers[0].result, VerificationResult::Unclear);

        let flushed = world.flush().await;
        assert_eq!(flushed.error.unwrap().code, "executable-bits-unclear");
        assert_eq!(bit_of_script(&world).await, Executable::Yes);
        // The command's executable-bit error is not recorded as an automatic-flush error.
        assert_eq!(world.automatic().await.unwrap().error, None);
    }
}
