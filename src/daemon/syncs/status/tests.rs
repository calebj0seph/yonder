use std::fs;

use super::*;
use crate::{
    daemon::{
        fake::Network,
        syncs::tests::{create, expect_error, key, name, network, replace_directory, states},
    },
    ipc::sync::FlushedSyncs,
    server::index::tests::{many_files, write},
    sync::{index::Entry, source::tests::plain_file},
};

/// Builds an [`Index`] from `(path, content)` pairs.
fn index(files: &[(&str, &str)]) -> Index {
    files
        .iter()
        .map(|&(path, content)| {
            let path = path.to_owned().try_into().unwrap();
            (path, plain_file(content.as_bytes()))
        })
        .collect()
}

/// A network with the sync `my-project` on `devbox`, whose directory has the files `a` and `b`.
async fn with_sync() -> (Network, Arc<Syncs>) {
    let network = network(&["devbox"]);
    for file in ["a", "b"] {
        fs::write(network.path("my-project").join(file), file).unwrap();
    }

    let syncs = network.syncs();
    create(&network, &syncs, "my-project", &["devbox"])
        .await
        .unwrap();

    (network, syncs)
}

/// Writes `files` into the server's index for `my-project`, creating on disk any file whose content matches
/// its path.
async fn write_on_server(network: &Network, syncs: &Syncs, files: &Index) {
    let key = key(syncs, "my-project").await.unwrap();
    let sync = syncs.registered(&key).await.unwrap();
    let copy = sync.servers.values().next().unwrap();
    write(&network.path("devbox/.yonder"), copy, files);

    let theirs = network.path("devbox/my-project");
    for (path, entry) in files {
        if *entry == plain_file(path.as_str().as_bytes()) {
            fs::write(theirs.join(path.as_str()), path.as_str()).unwrap();
        }
    }
}

async fn status(syncs: &Syncs) -> Reports {
    syncs.status(name("my-project")).await.unwrap()
}

/// Returns the paths to create, change, remove and keep on the only server.
fn paths(reports: &Reports) -> [Vec<&str>; 4] {
    let differences = reports.syncs[0].servers[0].differences.as_ref().unwrap();
    let DifferentPaths {
        create,
        change,
        remove,
        keep,
    } = differences;

    [create, change, remove, keep]
        .map(|paths| paths.iter().map(|path| path.as_str()).collect::<Vec<_>>())
}

mod differences {
    use super::*;

    #[tokio::test]
    async fn are_all_files_of_a_new_sync() {
        let (_network, syncs) = with_sync().await;

        let reports = status(&syncs).await;
        assert_eq!(paths(&reports), [vec!["a", "b"], vec![], vec![], vec![]]);
        assert_eq!(reports.syncs[0].local_files.as_ref().unwrap().count, 2);
    }

    #[tokio::test]
    async fn come_from_the_index_of_the_server() {
        let (network, syncs) = with_sync().await;
        let files = index(&[("b", "old"), ("c", "c")]);
        write_on_server(&network, &syncs, &files).await;

        let reports = status(&syncs).await;
        assert_eq!(paths(&reports), [vec!["a"], vec!["b"], vec!["c"], vec![]]);
    }

    #[tokio::test]
    async fn mark_the_paths_of_directories() {
        let (network, syncs) = with_sync().await;
        fs::create_dir(network.path("my-project/new")).unwrap();
        let mut files = index(&[("a", "a"), ("b", "b")]);
        files.insert("old".to_owned().try_into().unwrap(), Entry::Directory);
        write_on_server(&network, &syncs, &files).await;

        let reports = status(&syncs).await;
        assert_eq!(
            paths(&reports),
            [vec!["new/"], vec![], vec!["old/"], vec![]]
        );
        assert_eq!(reports.syncs[0].local_files.as_ref().unwrap().count, 2);
    }

    /// Automatic flushes leave server-side edits alone, so status must show them to the user.
    #[tokio::test]
    async fn name_what_someone_else_did_on_the_server() {
        let (network, syncs) = with_sync().await;
        let ours = network.path("my-project");
        for directory in ["empty", "gone"] {
            fs::create_dir(ours.join(directory)).unwrap();
        }
        for file in ["gone/file", "removed", "untouched"] {
            fs::write(ours.join(file), "content").unwrap();
        }

        let names = FlushedSyncs::Named([name("my-project")].into());
        syncs.flush(names, Default::default(), None).await.unwrap();
        assert_eq!(
            paths(&status(&syncs).await),
            [const { Vec::<&str>::new() }; 4]
        );

        let theirs = network.path("devbox/my-project");
        fs::write(theirs.join("a"), "theirs").unwrap();
        fs::write(theirs.join("b"), "theirs").unwrap();
        fs::write(theirs.join("removed"), "theirs").unwrap();
        fs::remove_dir(theirs.join("empty")).unwrap();
        fs::remove_dir_all(theirs.join("gone")).unwrap();

        // Both sides changed `b`, and it should appear once.
        fs::write(ours.join("b"), "ours").unwrap();
        fs::remove_file(ours.join("removed")).unwrap();

        let change = vec!["a", "b", "empty/", "gone/", "gone/file"];
        let expected = [vec![], change, vec!["removed"], vec![]];
        for _ in 0..2 {
            assert_eq!(paths(&status(&syncs).await), expected);
        }

        assert_eq!(fs::read_to_string(theirs.join("a")).unwrap(), "theirs");
        assert!(!theirs.join("gone").exists());
    }

    /// The index spans more frames than the queues can hold, so the server's worker thread waits for room. The
    /// clock isn't paused, because it would stand still during that wait, and the stream needs its timer to
    /// acknowledge what has arrived and so make room.
    #[tokio::test]
    async fn can_come_from_an_index_with_many_parts() {
        let (network, syncs) = with_sync().await;
        write_on_server(&network, &syncs, &many_files(12_000)).await;
        assert_eq!(paths(&status(&syncs).await)[2].len(), 12_000);
    }

    #[tokio::test]
    async fn do_not_remove_a_file_that_is_ignored_now() {
        let (network, syncs) = with_sync().await;
        write_on_server(&network, &syncs, &index(&[("a", "a"), ("b", "b")])).await;
        fs::write(network.path("my-project/.yonderignore"), "/b\n").unwrap();

        let expected = [vec![".yonderignore"], vec![], vec![], vec!["b"]];
        assert_eq!(paths(&status(&syncs).await), expected);
    }

    /// Yonder cannot remove a directory while an ignored file inside it stays on the server.
    #[tokio::test]
    async fn keep_the_directory_of_a_file_that_is_ignored_now() {
        let (network, syncs) = with_sync().await;
        let mut files = index(&[("a", "a"), ("b", "b"), ("old/ignored", ""), ("old/x", "")]);
        for directory in ["empty", "old"] {
            files.insert(directory.to_owned().try_into().unwrap(), Entry::Directory);
        }
        write_on_server(&network, &syncs, &files).await;
        fs::write(network.path("my-project/.yonderignore"), "ignored\n").unwrap();

        let reports = status(&syncs).await;
        let [_, _, remove, keep] = paths(&reports);
        assert_eq!(remove, ["empty/", "old/x"]);
        assert_eq!(keep, ["old/", "old/ignored"]);
    }

    #[tokio::test]
    async fn are_known_for_a_stopped_sync() {
        let (_network, syncs) = with_sync().await;
        syncs.stop(&name("my-project")).await.unwrap();

        let reports = status(&syncs).await;
        assert_eq!(states(&reports)[0].2, State::Stopped);
        assert_eq!(paths(&reports)[0], ["a", "b"]);
    }

    /// Otherwise every file in the sync would look deleted.
    #[tokio::test]
    async fn are_unknown_when_the_local_directory_was_replaced() {
        let (network, syncs) = with_sync().await;
        write_on_server(&network, &syncs, &index(&[("a", "a")])).await;
        replace_directory(&network);

        let reports = status(&syncs).await;
        assert_eq!(states(&reports)[0].2, State::LocalRootMissing);
        assert_eq!(reports.syncs[0].servers[0].differences, None);
        assert!(reports.syncs[0].local_files.is_none());

        // Ensure the replacement directory was not scanned or indexed.
        assert!(!network.path("client/indexes").exists());
    }

    #[tokio::test]
    async fn are_unknown_when_the_ignore_file_has_a_mistake() {
        let (network, syncs) = with_sync().await;
        fs::write(network.path("my-project/.yonderignore"), "[b-a]\n").unwrap();

        let status = syncs.status(name("my-project")).await;
        let error = expect_error(status, "ignore-file-unusable");
        assert!(error.message.contains("line 1"), "{error:?}");
    }
}

mod index_on_the_server {
    use super::*;

    /// An empty index would make Yonder forget which files it copied.
    #[tokio::test]
    async fn stays_lost_until_the_sync_is_deleted() {
        let network = network(&["buildbox", "devbox"]);
        let syncs = network.syncs();
        let servers = ["buildbox", "devbox"];
        create(&network, &syncs, "my-project", &servers)
            .await
            .unwrap();

        fs::remove_dir_all(network.path("devbox/.yonder/indexes")).unwrap();
        create(&network, &syncs, "my-project", &servers)
            .await
            .unwrap();

        let reports = status(&syncs).await;
        let expected = [
            ("my-project", "buildbox", State::Connected),
            ("my-project", "devbox", State::IndexLost),
        ];
        assert_eq!(states(&reports), expected);

        let is_compared: Vec<_> = reports.syncs[0]
            .servers
            .iter()
            .map(|on| on.differences.is_some())
            .collect();
        assert_eq!(is_compared, [true, false]);

        let error = &reports.unavailable_servers[0].error;
        assert_eq!(error.code, "index-lost");
        assert!(!format!("{error:?}").contains("--yes"), "{error:?}");

        syncs.delete(name("my-project"), false, true).await.unwrap();
        create(&network, &syncs, "my-project", &servers)
            .await
            .unwrap();
        assert_eq!(states(&status(&syncs).await)[1].2, State::Connected);
    }
}

#[tokio::test]
async fn deleting_a_sync_leaves_no_index() {
    let (network, syncs) = with_sync().await;
    status(&syncs).await;

    let places = ["client/indexes", "devbox/.yonder/indexes"].map(|place| network.path(place));
    let count = |place| fs::read_dir(place).unwrap().count();
    assert_eq!(places.each_ref().map(count), [1, 1]);

    syncs.delete(name("my-project"), false, true).await.unwrap();
    assert_eq!(places.each_ref().map(count), [0, 0]);
}
