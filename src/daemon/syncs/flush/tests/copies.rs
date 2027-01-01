//! Tests of files that the server copies from another path so the client does not send them again.

use super::*;
use crate::{server::staging::ROOM, sync::chunks::tests::noise};

/// Sizes of a small and a large file.
const SIZES: [usize; 2] = [30_000, 100_000];
const LARGE: usize = SIZES[1];

/// Creates a synced `my-project` containing `old/a`, `old/b` and `other` with `size` bytes each, applies
/// `change`, and flushes again. Returns the test network and how many files of this size were transferred.
async fn flush_after(size: usize, change: impl FnOnce(&Network, &Path)) -> (Network, u64) {
    let (network, syncs) = with_sync(&["devbox"]).await;
    let ours = network.path("my-project");
    fs::create_dir(ours.join("old")).unwrap();
    for (seed, file) in ["old/a", "old/b", "other"].into_iter().enumerate() {
        fs::write(ours.join(file), noise(seed as u64, size)).unwrap();
    }
    expect_success(&flush(&syncs).await);
    // Without this, the client would know the server's index, and not ask for it after the scan.
    drop(syncs);
    let syncs = network.syncs();

    let before = network.transferred("devbox");
    change(&network, &ours);
    expect_success(&flush(&syncs).await);

    let theirs = interrupted_server::tree(&network.path("devbox/my-project"));
    assert!(theirs == interrupted_server::tree(&ours));

    let sent_bytes = network.transferred("devbox") - before;
    (network, sent_bytes / size as u64)
}

fn rename(root: &Path, from: &str, to: &str) {
    fs::rename(root.join(from), root.join(to)).unwrap();
}

#[tokio::test]
async fn sends_no_file_that_was_moved_or_copied() {
    for size in SIZES {
        let (network, sent) = flush_after(size, |network, ours| {
            fs::write(network.path("before"), "").unwrap();
            rename(ours, "old", "new");
            for copy in ["1", "other", "z"] {
                fs::copy(ours.join("new/a"), ours.join(copy)).unwrap();
            }
        })
        .await;
        assert_eq!(sent, 0);

        // A build has to notice that `other` is a different file now.
        let [before, copied] = ["before", "devbox/my-project/other"].map(|file| {
            fs::metadata(network.path(file))
                .unwrap()
                .modified()
                .unwrap()
        });
        assert!(copied >= before);
    }
}

/// The first copy replaces the source of the second one, unless they are small and share a message.
#[tokio::test]
async fn sends_at_most_one_of_two_files_that_change_places() {
    for (size, expected) in SIZES.into_iter().zip([0, 1]) {
        let (_, sent) = flush_after(size, |_, ours| {
            rename(ours, "other", "new");
            rename(ours, "old/a", "other");
            rename(ours, "new", "old/a");
        })
        .await;
        assert_eq!(sent, expected);
    }
}

/// The server would otherwise copy the content that the scan saw.
#[tokio::test]
async fn sends_a_small_file_that_changes_after_the_scan() {
    let (_, sent) = flush_after(SIZES[0], |network, ours| {
        rename(ours, "old/a", "new");

        let file = ours.join("new");
        let is_compare = |request: &Request| matches!(request, Request::CompareIndex { .. });
        network.before("devbox", is_compare, move || {
            fs::write(file, noise(9, SIZES[0])).unwrap()
        });
    })
    .await;
    assert_eq!(sent, 1);
}

#[tokio::test]
async fn sends_a_file_whose_source_changes_on_the_server_meanwhile() {
    for size in SIZES {
        let (_, sent) = flush_after(size, |network, ours| {
            rename(ours, "old/a", "new");

            let source = network.path("devbox/my-project/old/a");
            let is_copy = |request: &Request| matches!(request, Request::Apply { .. });
            network.before("devbox", is_copy, move || {
                fs::write(source, noise(9, size)).unwrap()
            });
        })
        .await;
        assert_eq!(sent, 1);
    }
}

/// Disk space is available again when the client starts sending the file.
#[tokio::test]
async fn sends_a_file_when_there_is_no_space_for_the_copy() {
    let (_, sent) = flush_after(LARGE, |network, ours| {
        fs::copy(ours.join("other"), ours.join("copy")).unwrap();

        network.set_room("devbox", Some(1000));
        let room = network.path("devbox/.yonder").join(ROOM);
        let is_start = |request: &Request| matches!(request, Request::StartFile { .. });
        network.before("devbox", is_start, move || fs::remove_file(room).unwrap());
    })
    .await;
    assert_eq!(sent, 1);
}
