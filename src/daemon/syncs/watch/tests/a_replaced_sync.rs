//! A command waiting on a sync must never operate on a new sync created with the same name meanwhile.

use std::{
    future::poll_fn,
    pin::{Pin, pin},
    task::Poll,
};

use tokio::time::timeout;

use super::*;

const SYNC: &str = "my-project";

/// Deletes the existing directory if present and creates a new sync at the same name and path containing a
/// `.yonderignore`.
async fn replace(world: &World, servers: &[&str], is_watched: bool) -> Result<(), CliError> {
    let directory = world.network.path(SYNC);
    if directory.exists() {
        fs::remove_dir_all(&directory).unwrap();
    }

    fs::create_dir(&directory).unwrap();
    fs::write(directory.join("other"), "other").unwrap();
    fs::write(directory.join(".yonderignore"), "").unwrap();

    let created = world.create(servers, is_watched).await?;
    assert!(created.is_new);
    Ok(())
}

/// Polls `command` until it returns `Poll::Pending` `count` times. Returns `true` if it is still pending
/// afterwards.
pub async fn wait_times<T>(mut command: Pin<&mut impl Future<Output = T>>, count: usize) -> bool {
    let mut waited = 0;

    poll_fn(|context| {
        if command.as_mut().poll(context).is_ready() {
            return Poll::Ready(false);
        }

        waited += 1;
        if waited == count {
            Poll::Ready(true)
        } else {
            Poll::Pending
        }
    })
    .await
}

/// Runs `run` repeatedly, replacing the sync after one more pending poll each time.
async fn replace_at_every_moment<T>(
    run: impl AsyncFn(&World) -> T,
    is_watched: bool,
    check: impl AsyncFn(&World),
) {
    for count in 1.. {
        let world = World::watched(&["devbox"]).await;
        let mut command = pin!(run(&world));
        if !wait_times(command.as_mut(), count).await {
            assert!(count > 1, "the command never waited");
            return;
        }

        let mut replacement = pin!(replace(&world, &["devbox"], is_watched));
        // If `command` holds a lock needed by `replace`, drive both concurrently.
        let replaced = match timeout(HOUR, &mut replacement).await {
            Ok(replaced) => {
                command.await;
                replaced
            }
            Err(_) => tokio::join!(command, replacement).1,
        };

        replaced.unwrap();
        check(&world).await;
    }
}

mod is_left_alone_by {
    use super::*;

    async fn expect_left_alone<T>(run: impl AsyncFn(&World) -> T) {
        let check = async |world: &World| {
            let sync = world.registered().await;
            assert_eq!(sync.state, SyncState::StartedWithoutWatching);
            assert!(sync.has_seen_ignore_file);
            assert!(world.network.path("devbox/my-project").is_dir());
            assert_eq!(world.on("devbox", "other"), None);
        };

        replace_at_every_moment(run, false, check).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_deletion() {
        let run = async |world: &World| {
            let deleted = world.syncs.delete(name(SYNC), true, true).await;
            // Creating the new sync can delete the old sync first, leaving `delete` with `sync-not-found`.
            if let Err(error) = deleted {
                assert_eq!(error.code, "sync-not-found");
            }
        };

        expect_left_alone(run).await;
    }

    async fn flush(world: &World, wanted: FlushedSyncs) {
        let _ = world.syncs.flush(wanted, BTreeSet::new(), None).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_flush_of_the_name() {
        let run = async |world: &World| {
            flush(world, FlushedSyncs::Named(BTreeSet::from([name(SYNC)]))).await;
        };
        expect_left_alone(run).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_flush_in_the_directory() {
        let run = async |world: &World| {
            flush(world, FlushedSyncs::Around(world.network.path(SYNC))).await;
        };
        expect_left_alone(run).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_flush_without_the_ignore_file() {
        let run = async |world: &World| {
            flush(world, FlushedSyncs::WithoutIgnoreFile(name(SYNC))).await;
        };
        expect_left_alone(run).await;
    }

    /// `list` detects that the old sync's directory is gone and notifies its watch, which must not disturb
    /// the new sync's watch.
    #[tokio::test(start_paused = true)]
    async fn a_list() {
        let run = async |world: &World| {
            fs::remove_dir_all(world.network.path(SYNC)).unwrap();
            world.syncs.list().await
        };

        let check = async |world: &World| {
            sleep(SOON).await;
            assert_eq!(world.report().await.watching, Some(Watching::On));
        };

        replace_at_every_moment(run, true, check).await;
    }
}

/// If a sync is replaced while `delete` checks an unreachable server, `delete` must fail with
/// `sync-not-found` instead of suggesting to rerun the command.
#[tokio::test(start_paused = true)]
async fn is_the_reason_that_a_deletion_fails() {
    let world = World::watched(&["buildbox", "devbox"]).await;
    world.network.set("devbox", Condition::Hangs);
    world.network.cut("devbox").await;

    let replacement = async {
        sleep(Duration::from_secs(1)).await;
        replace(&world, &["buildbox"], false).await.unwrap();
    };

    let deletion = world.syncs.delete(name(SYNC), false, true);
    let (deleted, ()) = tokio::join!(deletion, replacement);
    let error = expect_error(deleted, "sync-not-found");
    let error = format!("{error:?}");
    assert!(
        error.contains("replaced by another sync with the same name"),
        "{error}"
    );
    assert!(!error.contains("Run the command again"), "{error}");
}
