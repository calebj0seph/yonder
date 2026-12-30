//! Tests of large files sent over bulk connections beside the primary connection.

use super::*;
use crate::{server::staging::ROOM, sync::chunks::tests::noise};

fn is_part(request: &Request) -> bool {
    matches!(request, Request::StorePart(_))
}

/// Creates the sync `my-project` on a server configured with three bulk connections, writes a large file
/// with repeated chunks to the local directory, and returns the path to that file.
async fn with_large_file() -> (Network, Arc<Syncs>, PathBuf) {
    let network = network(&["devbox"]);
    network.allow_connections(3);
    let syncs = network.syncs();
    create(&network, &syncs, "my-project", &["devbox"])
        .await
        .unwrap();

    let large = network.path("my-project/large");
    let content = noise(1, 1_500_000);
    fs::write(&large, [&*content, &content].concat()).unwrap();

    (network, syncs, large)
}

/// Checks that the server has the file, and nothing in the staging directory.
#[track_caller]
fn expect_copy(network: &Network, large: &Path) {
    let copy = network.path("devbox/my-project/large");
    assert!(fs::read(copy).unwrap() == fs::read(large).unwrap());

    let staging = network.path("devbox/.yonder/staging");
    let staged_count: usize = fs::read_dir(staging)
        .unwrap()
        .map(|sync| fs::read_dir(sync.unwrap().path()).unwrap().count())
        .sum();
    assert_eq!(staged_count, 0);
}

/// Records whether any part of a large file is sent over the primary connection.
fn watch_primary(network: &Network) -> Arc<AtomicBool> {
    let is_meant = |request: &Request| matches!(request, Request::FileData { .. });
    let is_primary_used = Arc::new(AtomicBool::new(false));
    let is_used = Arc::clone(&is_primary_used);

    network.before("devbox", is_meant, move || {
        is_used.store(true, Ordering::Relaxed);
    });

    is_primary_used
}

#[tokio::test]
async fn no_file_parts_go_over_the_primary_connection() {
    let (network, syncs, large) = with_large_file().await;
    let is_primary_used = watch_primary(&network);

    expect_success(&flush(&syncs).await);
    expect_copy(&network, &large);

    // The server already has all but two chunks of the next version, and those two are far apart.
    let before = network.transferred("devbox");
    let mut content = fs::read(&large).unwrap();
    content[1_000_000] ^= 1;
    content[2_000_000] ^= 1;
    fs::write(&large, content).unwrap();

    expect_success(&flush(&syncs).await);
    expect_copy(&network, &large);
    assert!(network.transferred("devbox") - before < 1_000_000);

    assert!(!is_primary_used.load(Ordering::Relaxed));
    assert_eq!(network.login_count("devbox"), 1 + 3);
}

/// Once the bulk connections close, no connection takes the next part, so the flush must not hang.
#[tokio::test]
async fn file_parts_go_over_the_primary_connection_when_bulk_connections_end() {
    for cuts in [&[400_000][..], &[400_000; 3]] {
        let (network, syncs, large) = with_large_file().await;
        network.cut_after("devbox", cuts);
        let is_primary_used = watch_primary(&network);

        let copy = timeout(TIME_LIMIT, flush(&syncs))
            .await
            .expect("the flush hangs");
        expect_success(&copy);
        expect_copy(&network, &large);
        assert!(is_primary_used.load(Ordering::Relaxed));
    }
}

#[tokio::test]
async fn a_refused_login_is_reported_until_the_user_checks_the_server() {
    let (network, syncs, large) = with_large_file().await;
    network.set("devbox", Condition::RefusesLogins);

    let copy = flush(&syncs).await;
    expect_success(&copy);
    expect_copy(&network, &large);

    let error = copy.connections_error.expect("the login failed");
    assert_eq!(error.code, "server-auth-failed");
    let login_count = network.login_count("devbox");

    fs::write(&large, noise(2, 200_000)).unwrap();
    expect_success(&flush(&syncs).await);
    assert_eq!(network.login_count("devbox"), login_count);

    network.set("devbox", Condition::Up);
    syncs
        .servers
        .forget_failure(&server("devbox"))
        .await
        .unwrap();

    fs::write(&large, noise(3, 200_000)).unwrap();
    assert!(flush(&syncs).await.connections_error.is_none());
    expect_copy(&network, &large);
    assert_eq!(network.login_count("devbox"), login_count + 3);
}

#[tokio::test]
async fn a_file_that_changes_meanwhile_arrives_as_it_is_then() {
    let (network, syncs, large) = with_large_file().await;

    let path = large.clone();
    let new = noise(4, 3_000_000);
    network.before("devbox", is_part, move || fs::write(path, new).unwrap());

    expect_success(&flush(&syncs).await);
    expect_copy(&network, &large);
}

/// The sender has already started sending the first file when the file's directory becomes unreadable.
#[cfg(unix)]
#[tokio::test]
async fn a_file_that_cannot_be_read_holds_up_no_other_one() {
    use std::os::unix::fs::PermissionsExt;

    if rustix::process::geteuid().is_root() {
        // `root` can read everything.
        return;
    }

    let (network, syncs, large) = with_large_file().await;
    let directory = network.path("my-project/a");
    fs::create_dir(&directory).unwrap();
    fs::rename(large, directory.join("large")).unwrap();
    // `b` is too small for bulk connections.
    fs::write(network.path("my-project/b"), noise(5, 80_000)).unwrap();

    let locked = directory.clone();
    let set_mode = |path, mode| fs::set_permissions(path, fs::Permissions::from_mode(mode));
    let is_start = |request: &Request| matches!(request, Request::StartFile { .. });
    network.before("devbox", is_start, move || set_mode(locked, 0).unwrap());

    let before = network.change_count("devbox");
    let copy = flush(&syncs).await;
    set_mode(directory, 0o755).unwrap();

    expect_failure(&copy, "file-unreadable", 6, "");
    // One `Apply` for the directory and one `StartFile` for each file.
    assert_eq!(network.change_count("devbox") - before, 3);
    let content = fs::read(network.path("devbox/my-project/b")).unwrap();
    assert!(content == noise(5, 80_000));
}

/// Each bulk connection is a login and a process on both sides.
#[tokio::test]
async fn connections_end_with_the_primary_connection() {
    let (network, syncs, _) = with_large_file().await;
    expect_success(&flush(&syncs).await);
    let primary = command_connection(&syncs).await;
    let bulk = primary.bulk.as_ref().unwrap();

    network.cut("devbox").await;
    let ended = async {
        // Each bulk connection holds a clone of `bulk` until it exits.
        while Arc::strong_count(bulk) > 1 {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(TIME_LIMIT, ended).await.expect("some stay open");
}

#[tokio::test]
async fn a_full_disk_is_reported() {
    let (network, syncs, _) = with_large_file().await;
    let room = network.path("devbox/.yonder").join(ROOM);
    network.before("devbox", is_part, move || fs::write(room, "1000").unwrap());

    expect_failure(&flush(&syncs).await, "server-disk-full", 6, "space");
    assert!(!network.path("devbox/my-project/large").exists());
}
