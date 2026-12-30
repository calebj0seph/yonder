//! A command never works on another sync that gets the name while the command waits.

use std::{
    future::poll_fn,
    pin::{Pin, pin},
    task::Poll,
};

use tokio::time::timeout;

use super::*;

const SYNC: &str = "my-project";

/// Deletes the directory if it is there, and creates another sync with the name and the path, which has a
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

/// Runs a command until it has waited `count` times. Returns whether it goes on after that.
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

/// Runs a command again and again, and replaces the sync at another moment each time.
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
        let mut replaced = pin!(replace(&world, &["devbox"], is_watched));
        // The command can hold up the new sync.
        let replaced = match timeout(HOUR, &mut replaced).await {
            Ok(replaced) => {
                command.await;
                replaced
            }
            Err(_) => tokio::join!(command, replaced).1,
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
            // The creation of the new sync can delete the old one on the server first.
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

    /// The list finds that the directory of the old sync is gone, and tells its watch.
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

/// The advice for an unreachable server would delete the new sync.
#[tokio::test(start_paused = true)]
async fn is_the_reason_that_a_deletion_fails() {
    let world = World::watched(&["buildbox", "devbox"]).await;
    world.network.set("devbox", Condition::Hangs);
    world.network.cut("devbox").await;
    let replace = async {
        sleep(Duration::from_secs(1)).await;
        replace(&world, &["buildbox"], false).await.unwrap();
    };
    let deleted = world.syncs.delete(name(SYNC), false, true);
    let (deleted, ()) = tokio::join!(deleted, replace);
    let error = expect_error(deleted, "sync-not-found");
    let error = format!("{error:?}");
    assert!(error.contains("another sync has its name"), "{error}");
    assert!(!error.contains("Run the command again"), "{error}");
}
