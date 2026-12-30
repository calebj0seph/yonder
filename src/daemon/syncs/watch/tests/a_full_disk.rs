//! Automatic-flush behaviour when the server's disk only has room for smaller files.

use super::*;
use crate::sync::chunks::tests::noise;

/// File size larger than the server's remaining disk space.
const LARGE: usize = 1_100_000;

/// Returns a world whose server has no room for a large file.
async fn world() -> World {
    let world = World::watched(&["devbox"]).await;
    world.network.set_room("devbox", Some(LARGE as u64 / 2));
    world
}

fn write_large(world: &World, path: &str) {
    fs::write(world.network.path("my-project").join(path), noise(1, LARGE)).unwrap();
}

async fn expect_full(world: &World) {
    let error = world.automatic().await.unwrap().error.unwrap();
    assert_eq!(error.code, "server-disk-full");
}

/// The reply for the small file is still in flight when the large file fails with disk full.
#[tokio::test(start_paused = true)]
async fn does_not_hide_what_was_overwritten() {
    let world = world().await;

    fs::write(world.network.path("devbox/my-project/file"), "theirs").unwrap();
    world.network.set_delay("devbox", Duration::from_secs(1));
    write_large(&world, "a");
    world.edit("file", "ours");

    sleep(SOON + Duration::from_secs(5)).await;
    expect_full(&world).await;
    assert_eq!(world.on("devbox", "file").as_deref(), Some("ours"));

    let restored = world.flush().await.changes.unwrap().restored.paths;
    assert_eq!(restored, ["file"]);
}

#[tokio::test(start_paused = true)]
async fn is_tried_once_for_each_file() {
    let world = world().await;
    for number in 0..10 {
        write_large(&world, &number.to_string());
    }

    let before = world.network.change_count("devbox");
    world.edit("small", "content");
    sleep(SOON).await;
    expect_full(&world).await;
    assert_eq!(world.on("devbox", "small").as_deref(), Some("content"));

    // Plus 1 request for the small file.
    let after_automatic = world.network.change_count("devbox");
    assert_eq!(after_automatic - before, 10 + 1);

    let failed = world.flush().await.failed;
    assert_eq!(failed.len(), 10);
    assert_eq!(world.network.change_count("devbox") - after_automatic, 10);
}

/// Small files share one `Apply` request, and another round must not resend the refused ones.
#[tokio::test(start_paused = true)]
async fn takes_the_small_files_that_still_fit() {
    let world = World::watched(&["devbox"]).await;
    world.network.set_room("devbox", Some(1000));

    for name in ["b", "d"] {
        let file = world.network.path("my-project").join(name);
        fs::write(file, "too large".repeat(1000)).unwrap();
    }
    fs::write(world.network.path("my-project/c"), "content").unwrap();

    let before = world.network.change_count("devbox");
    world.edit("a", "content");
    sleep(SOON).await;
    expect_full(&world).await;

    for name in ["a", "c"] {
        assert_eq!(world.on("devbox", name).as_deref(), Some("content"));
    }
    assert_eq!(world.network.change_count("devbox") - before, 1);

    let flushed = world.flush().await;
    let failed: Vec<_> = flushed.failed.iter().map(|one| &*one.path).collect();
    assert_eq!(failed, ["b", "d"]);
}

/// Subsequent edits must not resend the files already postponed for a full disk.
#[tokio::test(start_paused = true)]
async fn does_not_get_the_same_small_files_with_each_edit() {
    let world = World::watched(&["devbox"]).await;
    world.network.set_room("devbox", Some(1000));

    for number in 0..10 {
        let file = world.network.path("my-project").join(number.to_string());
        fs::write(file, "too large".repeat(1000)).unwrap();
    }

    let before = world.automatic().await.unwrap().sent_files;
    for number in 0..4 {
        world.edit("edited", &number.to_string());
        sleep(SOON).await;
        expect_full(&world).await;
        assert_eq!(world.on("devbox", "edited"), Some(number.to_string()));
    }

    assert_eq!(world.automatic().await.unwrap().sent_files - before, 10 + 4);

    world.network.set_room("devbox", None);
    sleep(HOUR).await;
    assert_eq!(world.automatic().await.unwrap().error, None);
    assert!(world.on("devbox", "9").is_some());
}

/// Postponement applies only while the failed file is unchanged, not after it is replaced.
#[tokio::test(start_paused = true)]
async fn does_not_hold_up_what_takes_the_place_of_a_file() {
    let world = world().await;
    for name in ["a", "b"] {
        write_large(&world, name);
    }

    world.edit("file", "new");
    sleep(SOON).await;
    expect_full(&world).await;

    fs::remove_file(world.network.path("my-project/b")).unwrap();
    fs::create_dir(world.network.path("my-project/b")).unwrap();
    world.edit("a", "small");
    world.edit("b/file", "content");
    sleep(SOON).await;

    assert_eq!(world.on("devbox", "a").as_deref(), Some("small"));
    assert_eq!(world.on("devbox", "b/file").as_deref(), Some("content"));
    assert_eq!(world.automatic().await.unwrap().error, None);
}
