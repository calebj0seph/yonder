use std::fs;

use super::*;
use crate::{
    daemon::{
        fake::{Condition, Network},
        syncs::tests::{create, name, network},
    },
    ipc::sync::FlushedSyncs,
};

/// A network with the sync `my-project` on `devbox`, which has been flushed. Its directory has the files
/// `a` and `b`.
async fn flushed() -> (Network, Arc<Syncs>) {
    let network = network(&["devbox"]);
    for file in ["a", "b"] {
        fs::write(network.path("my-project").join(file), "old").unwrap();
    }
    let syncs = network.syncs();
    create(&network, &syncs, "my-project", &["devbox"])
        .await
        .unwrap();
    let names = FlushedSyncs::Named([name("my-project")].into());
    syncs.flush(names, BTreeSet::new(), None).await.unwrap();
    (network, syncs)
}

async fn verify(syncs: &Syncs) -> VerifiedCopy {
    let verified = syncs.verify(&name("my-project"), BTreeSet::new()).await;
    verified.unwrap().servers.remove(0)
}

#[tokio::test]
async fn finds_equal_files_equal() {
    let (_network, syncs) = flushed().await;
    assert_eq!(verify(&syncs).await.result, VerificationResult::Equal);
}

#[tokio::test]
async fn names_the_side_on_which_a_file_changed() {
    let (network, syncs) = flushed().await;
    fs::write(network.path("my-project/a"), "new").unwrap();
    fs::write(network.path("devbox/my-project/b"), "new").unwrap();
    let copy = verify(&syncs).await;
    assert_eq!(copy.result, VerificationResult::Different);
    assert_eq!(copy.differences.unwrap().change, ["a"]);
    assert_eq!(copy.changed_on_server, ["b"]);
    assert_eq!(copy.changed_on_both, [""; 0]);
}

/// Both files are equal in the end. Yonder compares each side only with its own list, so it must not say
/// that they differ.
#[tokio::test]
async fn does_not_judge_what_changed_on_both_sides() {
    let (network, syncs) = flushed().await;
    for side in ["my-project", "devbox/my-project"] {
        fs::write(network.path(side).join("a"), "new").unwrap();
        fs::remove_file(network.path(side).join("b")).unwrap();
    }
    let copy = verify(&syncs).await;
    assert_eq!(copy.result, VerificationResult::Unclear);
    assert_eq!(copy.differences, Some(DifferentPaths::default()));
    assert_eq!(copy.changed_on_server, [""; 0]);
    assert_eq!(copy.changed_on_both, ["a", "b"]);
}

/// A path that the scan does not have can be the same as ever.
#[tokio::test]
async fn does_not_say_that_an_ignored_file_changed_here() {
    let (network, syncs) = flushed().await;
    fs::write(network.path("my-project/.yonderignore"), "a\n").unwrap();
    fs::write(network.path("devbox/my-project/a"), "new").unwrap();
    let copy = verify(&syncs).await;
    assert_eq!(copy.changed_on_both, [""; 0]);
    assert_eq!(copy.changed_on_server, ["a"]);
    assert_eq!(copy.differences.unwrap().keep, ["a"]);
    assert_eq!(copy.result, VerificationResult::Unclear);
}

#[tokio::test(start_paused = true)]
async fn does_not_hold_up_a_flush_to_a_server_that_has_answered() {
    let network = network(&["buildbox", "devbox"]);
    let syncs = network.syncs();
    create(&network, &syncs, "my-project", &["buildbox", "devbox"])
        .await
        .unwrap();
    drop(syncs);
    // This server never answers a comparison.
    network.set("devbox", Condition::Answers(|_| Vec::new()));
    let syncs = network.syncs();
    let verified = tokio::spawn({
        let syncs = Arc::clone(&syncs);
        async move { syncs.verify(&name("my-project"), BTreeSet::new()).await }
    });
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    let names = FlushedSyncs::Named([name("my-project")].into());
    let buildbox = BTreeSet::from(["buildbox".to_owned().try_into().unwrap()]);
    let flushed = syncs.flush(names, buildbox, None).await.unwrap();
    assert!(flushed.syncs[0].servers[0].up_to_date);
    assert!(
        !verified.is_finished(),
        "the flush waited for the other server"
    );
}
