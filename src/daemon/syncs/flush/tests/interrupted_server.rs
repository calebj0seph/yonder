//! Tests of a server that stops at any point while applying changes, and of the automatic flush afterwards.
//!
//! A panic stops the server instead of a kill, and unwinding does not touch the staged files.

use std::sync::Mutex;

use super::*;

/// Expected content at specific paths on the server, or `None` if the path should be absent.
type Expected = Vec<(&'static str, Option<&'static str>)>;

/// Files moved into place by the changes in [`prepare`], in path order.
const NEW: [&str; 5] = ["changed", "directory", "new", "new-directory/file", "z"];

/// Large files that get a new version. The server moves them into place together.
const CHANGED_TOGETHER: [&str; 2] = ["batch-1", "batch-2"];

/// Creates and flushes a sync, then applies one of each kind of local change without flushing again. Each
/// test needs a distinct `name`, because [`test_moments`] keys hooks by sync name.
async fn prepare(name: &str) -> (Network, Arc<Syncs>) {
    let network = Network::new(&["devbox"]);
    let ours = network.path(name);

    for directory in ["directory", "removed"] {
        fs::create_dir_all(ours.join(directory)).unwrap();
    }
    for file in ["changed", "file", "kept", "removed/file", "script"] {
        fs::write(ours.join(file), "old").unwrap();
    }
    fs::write(ours.join("large"), "large".repeat(20_000)).unwrap();
    for file in CHANGED_TOGETHER {
        fs::write(ours.join(file), "old ".repeat(30_000)).unwrap();
    }

    let syncs = network.syncs();
    create(&network, &syncs, name, &["devbox"]).await.unwrap();
    expect_success(&flush_named(&syncs, name).await);
    drop(syncs);

    fs::remove_dir_all(ours.join("removed")).unwrap();
    fs::remove_dir(ours.join("directory")).unwrap();
    fs::remove_file(ours.join("file")).unwrap();

    // The server copies `moved` from `large` instead of receiving it again.
    fs::rename(ours.join("large"), ours.join("moved")).unwrap();

    for directory in ["file", "new-directory"] {
        fs::create_dir(ours.join(directory)).unwrap();
    }
    for file in NEW {
        fs::write(ours.join(file), "new").unwrap();
    }
    for file in CHANGED_TOGETHER {
        fs::write(ours.join(file), "new ".repeat(30_000)).unwrap();
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let executable = fs::Permissions::from_mode(0o755);
        fs::set_permissions(ours.join("script"), executable).unwrap();
        symlink("target", ours.join("link")).unwrap();
    }

    let syncs = network.syncs();
    // An automatic flush only connects to a server after a command has tried to.
    command_connection(&syncs).await;

    (network, syncs)
}

/// Runs an automatic flush during which the server panics at moment `end`, calling `act` for every moment up
/// to and including `end`. Returns `None` if the flush finishes before reaching `end`.
async fn flush_with_end(
    syncs: &Arc<Syncs>,
    name: &str,
    end: usize,
    act: impl Fn(Moment, usize) + Send + std::marker::Sync + 'static,
) -> Option<FlushedCopy> {
    let count = Arc::new(AtomicUsize::new(0));
    let action = {
        let count = Arc::clone(&count);
        move |moment| {
            let number = count.fetch_add(1, Ordering::Relaxed);
            if number <= end {
                act(moment, number);
            }
            assert!(number != end, "the server ends here on purpose");
        }
    };
    test_moments::set(Path::new(name), Some(Arc::new(action)));

    let key = key(syncs, name).await.unwrap();
    let server = server("devbox");
    let token = CancellationToken::new();
    let (copy, ..) = syncs
        .flush_copy(&key, &server, Caller::Watcher, &token)
        .await;
    test_moments::set(Path::new(name), None);

    (count.load(Ordering::Relaxed) > end).then_some(copy)
}

/// Returns everything in a directory, with the content of the files and whether they are executable.
pub fn tree(root: &Path) -> BTreeMap<PathBuf, String> {
    let mut tree = BTreeMap::new();
    let mut directories = vec![root.to_owned()];

    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let status = fs::symlink_metadata(&path).unwrap();

            let description = if status.is_dir() {
                directories.push(path.clone());
                "a directory".to_owned()
            } else if status.is_symlink() {
                format!("a link to {}", fs::read_link(&path).unwrap().display())
            } else {
                #[cfg(unix)]
                let is_executable = std::os::unix::fs::MetadataExt::mode(&status) & 0o100 != 0;
                #[cfg(not(unix))]
                let is_executable = false;

                let content = fs::read(&path).unwrap();
                format!("{}, {is_executable}", content.escape_ascii())
            };

            tree.insert(path.strip_prefix(root).unwrap().to_owned(), description);
        }
    }

    tree
}

/// Checks that paths in `expected` have the given state on the server, and all others match the client.
#[track_caller]
fn expect_on_server(network: &Network, name: &str, expected: &Expected, end: usize) {
    let mut ours = tree(&network.path(name));
    let mut theirs = tree(&network.path("devbox").join(name));

    for (path, content) in expected {
        ours.remove(Path::new(path));
        let description = theirs.remove(Path::new(path));
        let found = description
            .as_deref()
            .map(|description| description.split(',').next().unwrap());
        assert_eq!(found, *content, "{path} after an end at moment {end}");
    }

    assert_eq!(theirs, ours, "after an end at moment {end}");
}

/// Minimum number of moments reached when flushing [`prepare`], so a test cannot pass by ending early.
const LEAST_MOMENTS: usize = 15;

#[tokio::test]
async fn leaves_nothing_that_the_next_automatic_flush_does_not_complete() {
    let name = "interrupted";
    for end in 0.. {
        let (network, syncs) = prepare(name).await;

        let Some(copy) = flush_with_end(&syncs, name, end, |_, _| {}).await else {
            assert!(end >= LEAST_MOMENTS, "{end}");
            return;
        };

        expect_success(&copy);
        expect_on_server(&network, name, &Vec::new(), end);
    }
}

#[tokio::test]
async fn leaves_the_edits_of_someone_else_alone() {
    let name = "interrupted-and-edited";
    for end in 0.. {
        let (network, syncs) = prepare(name).await;

        let edited = Arc::new(Mutex::new(Expected::new()));
        let act = {
            let edited = Arc::clone(&edited);
            let theirs = network.path("devbox").join(name);
            move |_, number| {
                if number != end {
                    return;
                }

                let is_placed = |path| fs::read(theirs.join(path)).is_ok_and(|file| file == b"new");
                let placed = NEW.into_iter().filter(|path| is_placed(*path));
                for (index, path) in placed.chain(["kept"]).enumerate() {
                    let content = ((end + index) % 2 == 0).then_some("theirs");
                    match content {
                        Some(content) => fs::write(theirs.join(path), content).unwrap(),
                        None => fs::remove_file(theirs.join(path)).unwrap(),
                    }
                    edited.lock().unwrap().push((path, content));
                }
            }
        };

        let Some(copy) = flush_with_end(&syncs, name, end, act).await else {
            assert!(end >= LEAST_MOMENTS, "{end}");
            return;
        };

        expect_success(&copy);
        expect_on_server(&network, name, &edited.lock().unwrap(), end);
    }
}

/// A new path does not belong to Yonder until our file is in place.
#[tokio::test]
async fn never_replaces_a_file_that_someone_else_put_at_a_new_path() {
    let name = "interrupted-and-taken";
    let mut has_met_the_moment = false;

    for end in 0.. {
        let (network, syncs) = prepare(name).await;
        let theirs = network.path("devbox").join(name);

        let is_taken = Arc::new(AtomicBool::new(false));
        let act = {
            let is_taken = Arc::clone(&is_taken);
            let taken = theirs.join("z");
            move |_, _| {
                // Once the first file is in place, the index already records `z`, while our staged `z`
                // has not been moved there yet.
                let is_first_placed = fs::read(theirs.join(NEW[0])).unwrap() == b"new";
                if is_first_placed && !taken.exists() {
                    fs::write(&taken, "theirs").unwrap();
                    is_taken.store(true, Ordering::Relaxed);
                }
            }
        };

        let Some(copy) = flush_with_end(&syncs, name, end, act).await else {
            assert!(end >= LEAST_MOMENTS && has_met_the_moment, "{end}");
            return;
        };

        if is_taken.load(Ordering::Relaxed) {
            has_met_the_moment = true;
            assert_eq!(copy.failed.len(), 1, "{copy:?}");
            expect_on_server(&network, name, &vec![("z", Some("theirs"))], end);
        } else {
            // The server stopped before reaching that moment.
            expect_success(&copy);
        }
    }
}
