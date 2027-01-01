use std::fs;

use super::*;
#[cfg(windows)]
use crate::test_directory::link_directory;
use crate::{
    daemon::{
        fake::{Condition, Network},
        syncs::{
            flush::tests::Locked,
            tests::{create, key, name, network},
        },
    },
    ipc::sync::FlushedSyncs,
    sync::index::{ContentId, Entry, Executable},
};

/// Creates a network with `my-project` flushed to `devbox`, containing files `a` and `b`.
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
    syncs
        .verify(&name("my-project"), BTreeSet::new())
        .await
        .unwrap()
        .servers
        .remove(0)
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

#[tokio::test]
async fn says_how_to_create_a_missing_copy_again() {
    let (network, syncs) = flushed().await;
    fs::remove_dir_all(network.path("devbox/my-project")).unwrap();

    let copy = verify(&syncs).await;
    assert_eq!(copy.result, VerificationResult::Failed);
    let error = copy.error.unwrap();
    assert_eq!(error.code, "sync-not-created");
    assert!(error.hint.unwrap().contains("`yonder sync create \""));
}

/// Each server has a scan of its own when one of them is busy.
#[tokio::test]
async fn does_not_hide_an_unread_file_behind_the_skipped_paths_of_another_scan() {
    let servers = ["buildbox", "devbox"];
    let network = network(&servers);
    let directory = network.path("my-project");
    fs::write(directory.join("file"), "content").unwrap();
    let syncs = network.syncs();
    create(&network, &syncs, "my-project", &servers)
        .await
        .unwrap();

    let Some(locked) = Locked::new(&directory, "file".as_ref()) else {
        // `root` can read everything.
        return;
    };
    let turns = syncs.turns.of(&key(&syncs, "my-project").await.unwrap().id);
    let devbox = turns.copy(&"devbox".to_owned().try_into().unwrap());
    let busy = devbox.known.lock().await;

    let scan_again = async {
        while turns.scan.lock().await.is_none() {
            tokio::task::yield_now().await;
        }

        drop(locked);
        let skipped = ["a", "b"].map(|name| directory.join(name));
        #[cfg(unix)]
        let _sockets = skipped.map(|path| std::os::unix::net::UnixListener::bind(path).unwrap());
        #[cfg(windows)]
        for path in skipped {
            link_directory(&network.path("devbox"), &path);
        }
        drop(busy);
    };

    let my_project = name("my-project");
    let verified = syncs.verify(&my_project, BTreeSet::new());
    let (verified, ()) = tokio::join!(verified, scan_again);
    let left_out = verified.unwrap().local_files.left_out;
    assert_eq!(left_out[0].path, "file");
}

/// Git is no longer tracking the file, so the client cannot tell which executable bit is intended.
#[test]
fn ignores_a_changed_bit_only_where_the_client_does_not_specify_it() {
    let path = WirePath::try_from("script".to_owned()).unwrap();
    let index = |executable| {
        let content = ContentId([0; 32]);
        let entry = Entry::File {
            content,
            executable,
        };
        Index::from([(path.clone(), entry)])
    };

    let server = index(Executable::Yes);
    let script = BTreeSet::from([path.clone()]);

    let judge = |ours, drifted: &_, other_modes: &_| {
        let scan = Scan {
            started: 0,
            index: index(ours).into(),
            size: 0,
            large: Arc::default(),
            link_targets: HashSet::default(),
            left_out: Vec::new(),
            patterns: None,
            ignore_file: None,
        };

        let judgement = Judgement::new(&scan, &server, drifted, other_modes);
        (judgement.result.unwrap(), judgement.changed_on_server)
    };

    let none = BTreeSet::new();
    let different = (VerificationResult::Different, vec!["script".to_owned()]);
    let equal = (VerificationResult::Equal, Vec::new());

    assert_eq!(judge(Executable::NotSpecified, &none, &script), equal);
    assert_eq!(judge(Executable::Yes, &none, &script), different);
    assert_eq!(judge(Executable::NotSpecified, &script, &none), different);
}

/// Both sides end up equal, and because Yonder compares each side only against the last synced index, it
/// must report them as unclear rather than different.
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

/// A newly ignored file was omitted from the scan, so it may still be unchanged locally.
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
