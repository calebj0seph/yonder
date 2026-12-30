//! Periodic comparisons for a watched sync when no local changes have been reported.

use super::{schedule::CHECK_INTERVAL, *};

/// Longer than the maximum jittered `CHECK_INTERVAL` (12 minutes).
const CHECKED: Duration = Duration::from_secs(12 * 60 + 5);

async fn world() -> World {
    let network = network(&["buildbox", "devbox"]);
    fs::write(network.path("my-project/file"), "content").unwrap();
    let syncs = network.syncs_with_check(CHECK_INTERVAL);
    let world = World { network, syncs };

    world.create(&["buildbox", "devbox"], true).await.unwrap();
    sleep(SOON).await;
    world
}

#[tokio::test(start_paused = true)]
async fn copies_what_nobody_reported() {
    let world = world().await;

    world.edit_unnoticed();
    sleep(CHECK_INTERVAL - SOON).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));

    sleep(CHECKED - CHECK_INTERVAL).await;
    for on in ["buildbox", "devbox"] {
        assert_eq!(world.on(on, "file").as_deref(), Some("new"));
    }
}

#[tokio::test(start_paused = true)]
async fn comes_at_another_moment_for_each_server() {
    let world = world().await;
    sleep(CHECKED).await;

    let turns = world.syncs.turns.of(&world.id().await);
    let compared = |on| turns.copy(&server(on)).compared_at().unwrap();
    let (first, second) = (compared("buildbox"), compared("devbox"));
    let apart = first.max(second) - first.min(second);
    assert!(apart > Duration::from_secs(1), "{apart:?}");
}

/// After a configuration change, periodic checks wait for a command because the server may now point to
/// another machine.
#[tokio::test(start_paused = true)]
async fn waits_for_a_command_after_a_change_of_the_configuration() {
    let world = world().await;

    world.lead_to_another_root();
    world.edit_unnoticed();
    sleep(HOUR).await;
    assert_eq!(world.network.login_count("devbox"), 1);
    assert_eq!(world.on("devbox", "file").as_deref(), Some("content"));
    assert_eq!(world.automatic().await.unwrap().error, None);
}

/// A failed periodic check switches to the failure retry schedule instead of waiting another full
/// `CHECK_INTERVAL`.
#[tokio::test(start_paused = true)]
async fn is_repeated_after_a_failure_as_a_flush_after_a_change() {
    let world = world().await;
    let theirs = world.network.path("devbox/my-project/other");
    fs::write(&theirs, "theirs").unwrap();
    fs::write(world.network.path("my-project/other"), "ours").unwrap();

    sleep(CHECKED).await;
    assert!(world.automatic().await.unwrap().error.is_some());

    fs::remove_file(theirs).unwrap();
    sleep(schedule::LAST_RETRY).await;
    assert_eq!(world.on("devbox", "other").as_deref(), Some("ours"));
}

/// Periodic checks do not run while watching has failed, matching the status hint that only commands copy.
#[tokio::test(start_paused = true)]
async fn needs_a_watch() {
    let network = network(&["devbox"]);
    let failure = WatchError::Failed("reason".to_owned());
    network.watchers.set_error(Some(failure));

    fs::write(network.path("my-project/file"), "content").unwrap();
    let syncs = network.syncs_with_check(CHECK_INTERVAL);
    let world = World { network, syncs };
    world.create(&["devbox"], true).await.unwrap();

    sleep(HOUR).await;
    assert_eq!(world.on("devbox", "file"), None);
}

/// A periodic check waits for an in-flight flush to finish, even when the flush takes longer than the check
/// interval.
#[tokio::test(start_paused = true)]
async fn waits_for_the_end_of_a_flush() {
    let network = network(&["devbox"]);
    fs::write(network.path("my-project/file"), "content").unwrap();
    let syncs = network.syncs_with_check(Duration::from_secs(10));
    let world = World { network, syncs };
    world.create(&["devbox"], true).await.unwrap();
    sleep(SOON).await;

    let before = world.automatic().await.unwrap().flush_count;
    world.network.set_delay("devbox", Duration::from_secs(30));

    let content = vec![7; 100_000];
    fs::write(world.network.path("my-project/large"), &content).unwrap();
    world
        .network
        .watchers
        .report_change("large", ChangeKind::Appeared);

    sleep(Duration::from_secs(29)).await;
    assert_eq!(world.automatic().await.unwrap().flush_count, before);

    sleep(Duration::from_secs(4)).await;
    let copy = world.network.path("devbox/my-project/large");
    assert!(fs::read(copy).unwrap() == content);
    // The next check interval starts from when the flush finished.
    assert_eq!(world.automatic().await.unwrap().flush_count, before + 1);
}
