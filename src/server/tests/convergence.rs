//! Tests that a flush makes the server's copy equal to the client's directory, whatever happened to
//! either of them, and that nothing of someone else's gets lost on the way.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::SystemTime,
};

use cap_std::{ambient_authority, fs::Dir};
use proptest::{collection::vec, option, prelude::*, sample::select};

use super::{
    driver::{Driver, FlushError, Flushed, Wire, covers},
    *,
};
use crate::{
    protocol::{
        change::{FailedPath, FailureReason},
        message::{FileCheck, SyncKey},
    },
    server::index::ServerIndex,
    sync::{
        index::{ContentId, Entry, Index},
        path::WirePath,
    },
};

/// The names of all files, so few that both sides often use the same path.
const NAMES: [&str; 3] = ["a", "b", "c"];

/// Two contents have the same length. One is sent in parts.
fn contents() -> Vec<String> {
    let large = "large".repeat(60_000);
    vec![String::new(), "one".to_owned(), "two".to_owned(), large]
}

/// What a user, a build or another program does in a directory. Where it does not fit what is there,
/// nothing happens.
#[derive(Clone, Debug)]
enum Edit {
    /// Writes a content. The file can get a time long ago, after which both sides trust its size and
    /// time. Every such time is another one.
    Write(PathBuf, usize, bool),
    CreateDirectory(PathBuf),
    /// Deletes a file, or a directory with everything in it.
    Delete(PathBuf),
    Rename(PathBuf, PathBuf),
    /// Makes a link, also in the place of a file. It does nothing on Windows, from which Yonder does not
    /// sync links.
    #[cfg_attr(not(has_server), allow(dead_code))]
    Link(PathBuf, &'static str),
    /// Makes a socket, also in the place of a file. It does nothing on Windows, which has none.
    Socket(PathBuf),
}

#[derive(Clone, Debug)]
struct Phase {
    /// The new content of `.yonderignore`, if it changes.
    patterns: Option<&'static str>,
    client: Vec<Edit>,
    server: Vec<Edit>,
    /// Paths on the client that cannot be read during the flush.
    locked: Vec<PathBuf>,
    /// The number of requests after which the connection breaks.
    cut: Option<usize>,
}

fn path() -> impl Strategy<Value = PathBuf> {
    vec(select(&NAMES[..]), 1..4).prop_map(|names| names.iter().collect())
}

fn edit() -> impl Strategy<Value = Edit> {
    prop_oneof![
        5 => (path(), 0..contents().len(), any::<bool>())
            .prop_map(|(path, content, is_old)| Edit::Write(path, content, is_old)),
        3 => path().prop_map(Edit::CreateDirectory),
        3 => path().prop_map(Edit::Delete),
        2 => (path(), path()).prop_map(|(from, to)| Edit::Rename(from, to)),
        1 => (path(), select(vec!["a", "../b", "/tmp"])).prop_map(|(path, to)| Edit::Link(path, to)),
        1 => path().prop_map(Edit::Socket),
    ]
}

fn phase() -> impl Strategy<Value = Phase> {
    (
        option::weighted(0.2, select(vec!["", "b\n", "/a/b\n", "c/\n"])),
        vec(edit(), 0..12),
        vec(edit(), 0..6),
        vec(path(), 0..3),
        option::weighted(0.6, 0_usize..8),
    )
        .prop_map(|(patterns, client, server, locked, cut)| Phase {
            patterns,
            client,
            server,
            locked,
            cut,
        })
}

impl Edit {
    fn apply(&self, root: &Path) {
        let place = |path: &PathBuf| root.join(path);
        let paths = match self {
            Self::Rename(from, to) => vec![place(from), place(to)],
            Self::Write(path, ..)
            | Self::CreateDirectory(path)
            | Self::Delete(path)
            | Self::Link(path, _)
            | Self::Socket(path) => vec![place(path)],
        };
        // An edit through a link would leave the directory.
        if paths.iter().any(|path| has_link_above(root, path)) {
            return;
        }
        let path = &paths[0];
        let found = fs::symlink_metadata(path).ok();
        // Every edit can fail, because of what is there.
        let _ = match self {
            Self::Write(_, content, is_old) => {
                if found.is_some_and(|found| found.is_symlink()) {
                    return;
                }
                let written = fs::write(path, &contents()[*content]);
                if *is_old && written.is_ok() {
                    let file = File::options().write(true).open(path).unwrap();
                    file.set_modified(next_old_time()).unwrap();
                }
                written
            }
            Self::CreateDirectory(_) => fs::create_dir(path),
            Self::Delete(_) if found.is_some_and(|found| found.is_dir()) => {
                fs::remove_dir_all(path)
            }
            Self::Delete(_) => fs::remove_file(path),
            Self::Rename(..) => {
                if paths[1].symlink_metadata().is_ok() {
                    return;
                }
                fs::rename(path, &paths[1])
            }
            #[cfg(has_server)]
            Self::Link(_, target) => {
                let _ = fs::remove_file(path);
                std::os::unix::fs::symlink(target, path)
            }
            #[cfg(has_server)]
            Self::Socket(_) => {
                use rustix::fs::{CWD, FileType, Mode, mknodat};

                let _ = fs::remove_file(path);
                mknodat(CWD, path, FileType::Socket, Mode::RWXU, 0).map_err(io::Error::from)
            }
            #[cfg(not(has_server))]
            Self::Link(..) | Self::Socket(_) => Ok(()),
        };
    }
}

fn next_old_time() -> SystemTime {
    static COUNT: AtomicU64 = AtomicU64::new(1);
    SystemTime::UNIX_EPOCH + Duration::from_secs(COUNT.fetch_add(1, Ordering::Relaxed))
}

fn has_link_above(root: &Path, path: &Path) -> bool {
    let above = path.ancestors().skip(1);
    let mut above = above.take_while(|directory| *directory != root);
    above.any(|directory| fs::symlink_metadata(directory).is_ok_and(|found| found.is_symlink()))
}

/// Something in a directory that cannot be read until this is dropped.
struct Locked {
    path: WirePath,
    #[cfg(has_server)]
    place: (PathBuf, fs::Permissions),
    #[cfg(windows)]
    _file: File,
}

impl Locked {
    /// Locks a file or a directory. Returns `None` where nothing can be locked.
    #[cfg(has_server)]
    fn new(root: &Path, path: &Path) -> Option<Self> {
        use std::os::unix::fs::PermissionsExt;

        let place = root.join(path);
        // `root` can read everything.
        if rustix::process::geteuid().is_root() || has_link_above(root, &place) {
            return None;
        }
        let found = fs::symlink_metadata(&place).ok()?;
        if !found.is_file() && !found.is_dir() {
            return None;
        }
        fs::set_permissions(&place, fs::Permissions::from_mode(0o0)).ok()?;
        Some(Self {
            path: wire_path(path),
            place: (place, found.permissions()),
        })
    }

    /// Keeps a file for itself, as some programs do. A directory cannot be locked like this.
    #[cfg(windows)]
    fn new(root: &Path, path: &Path) -> Option<Self> {
        use std::os::windows::fs::OpenOptionsExt;

        let mut options = File::options();
        let file = options.read(true).share_mode(0).open(root.join(path));
        Some(Self {
            path: wire_path(path),
            _file: file.ok()?,
        })
    }

    #[cfg(not(any(has_server, windows)))]
    fn new(_root: &Path, _path: &Path) -> Option<Self> {
        None
    }
}

#[cfg(has_server)]
impl Drop for Locked {
    fn drop(&mut self) {
        fs::set_permissions(&self.place.0, self.place.1.clone()).unwrap();
    }
}

fn wire_path(path: &Path) -> WirePath {
    let text = path.to_str().unwrap().replace('\\', "/");
    text.try_into().unwrap()
}

/// What a test finds at a path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Node {
    File(ContentId),
    Link(ContentId),
    Directory,
    /// A socket.
    Special,
}

impl From<Entry> for Node {
    fn from(entry: Entry) -> Self {
        match entry {
            Entry::File { content, .. } => Self::File(content),
            Entry::Symlink(content) => Self::Link(content),
            Entry::Directory => Self::Directory,
        }
    }
}

type Tree = BTreeMap<WirePath, Node>;

/// Reads everything in a directory without `Scan`, which is part of what we test.
fn read_tree(root: &Path) -> Tree {
    let mut tree = Tree::new();
    let mut directories = vec![root.to_owned()];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let kind = entry.file_type().unwrap();
            let path = entry.path();
            let node = if kind.is_dir() {
                directories.push(path.clone());
                Node::Directory
            } else if kind.is_symlink() {
                let target = fs::read_link(&path).unwrap();
                Node::Link(ContentId::of(target.as_os_str().as_encoded_bytes()))
            } else if kind.is_file() {
                Node::File(ContentId::of(&fs::read(&path).unwrap()))
            } else {
                Node::Special
            };
            tree.insert(wire_path(path.strip_prefix(root).unwrap()), node);
        }
    }
    tree
}

/// Whether one of the patterns that the test uses leaves out a path, by rules of our own.
fn is_left_out(patterns: &str, path: &WirePath, is_directory: bool) -> bool {
    let mut names = path.as_str().split('/');
    match patterns {
        "" => false,
        "b\n" => names.any(|name| name == "b"),
        "/a/b\n" => covers(&"a/b".to_owned().try_into().unwrap(), path),
        "c/\n" => {
            let parent = path.parent();
            let mut above = parent.iter().flat_map(|parent| parent.as_str().split('/'));
            above.any(|name| name == "c") || (is_directory && path.name() == "c")
        }
        other => panic!("{other:?} is not one of the patterns"),
    }
}

/// A client's directory with a sync on a server.
struct World {
    root: Arc<TempDir>,
    client: Id,
    driver: Driver,
    _directory: TempDir,
}

impl World {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let world = Self {
            root: data_root(),
            client: Id::random(),
            driver: Driver {
                directory: directory.path().join("my-project"),
                cache: directory.path().join("cache"),
                key: SyncKey {
                    name: "my-project".to_owned().try_into().unwrap(),
                    id: Id::random(),
                },
            },
            _directory: directory,
        };
        fs::create_dir(&world.driver.directory).unwrap();
        let mut client = world.connect().await;
        let created = client.request(Request::CreateSync(world.driver.key.clone()));
        assert_eq!(created.await, Reply::SyncCreated);
        world.disconnect(client.link, client.served).await;
        world
    }

    async fn connect(&self) -> Client {
        let mut client = Client::connect_as(&self.root, self.client.clone()).await;
        assert_eq!(client.open_root().await, Reply::RootOpened);
        client
    }

    /// Closes the connection, and waits until the server has finished its last request.
    async fn disconnect<T>(&self, connection: T, served: JoinHandle<Result<(), ServeError>>) {
        drop(connection);
        served.await.unwrap().unwrap();
        let lock = File::open(self.root.path().join(".yonder/lock")).unwrap();
        while lock.try_lock().is_err() {
            sleep(Duration::from_millis(1)).await;
        }
    }

    /// Flushes over a new connection, which breaks after `cut` requests.
    async fn flush(&self, cut: Option<usize>, check: FileCheck) -> Result<Flushed, FlushError> {
        let client = self.connect().await;
        let mut wire = Wire::new(client.link).cut_after(cut.unwrap_or(usize::MAX));
        let flushed = self.driver.flush(&mut wire, check).await;
        self.disconnect(wire, client.served).await;
        flushed
    }

    fn copy(&self) -> PathBuf {
        self.root.path().join("my-project")
    }

    /// Reads the index from its file. No server may be running.
    fn index(&self) -> Index {
        let private = self.root.path().join(".yonder");
        let private = Dir::open_ambient_dir(private, ambient_authority()).unwrap();
        let index = ServerIndex::open(&private, &self.driver.key.id).unwrap();
        let mut entries = Index::new();
        index
            .send_parts(|part| {
                entries.extend(part);
                true
            })
            .unwrap();
        entries
    }

    fn patterns(&self) -> String {
        fs::read_to_string(self.driver.directory.join(".yonderignore")).unwrap_or_default()
    }

    /// Returns what the server has to have in the end.
    fn expected(&self, patterns: &str) -> Tree {
        let mut tree = read_tree(&self.driver.directory);
        tree.retain(|path, node| {
            *node != Node::Special && !is_left_out(patterns, path, *node == Node::Directory)
        });
        tree
    }

    /// Flushes while the paths in `locked` cannot be read, and checks what must be true whether that
    /// succeeds or not.
    async fn flush_and_check(
        &self,
        cut: Option<usize>,
        locked: &[PathBuf],
    ) -> Result<Flushed, FlushError> {
        let patterns = self.patterns();
        let expected = self.expected(&patterns);
        let ours_before = self.index();
        let before = read_tree(&self.copy());
        let is_forgotten = |path: &WirePath| {
            ours_before.get(path).is_some_and(|entry| {
                let is_left_out = is_left_out(&patterns, path, *entry == Entry::Directory);
                // The client can have a file there now, about which the pattern says nothing.
                is_left_out && !expected.contains_key(path)
            })
        };
        // Everything that nothing may change or delete.
        let mut others = before.clone();
        others.retain(|path, _| !ours_before.contains_key(path) || is_forgotten(path));

        let lock = |path: &PathBuf| Locked::new(&self.driver.directory, path);
        let mut locks: Vec<_> = locked.iter().filter_map(lock).collect();
        let flushed = self.flush(cut, FileCheck::Changed).await;
        let locked: Vec<_> = locks.iter().map(|lock| lock.path.clone()).collect();
        // What is in a locked directory was locked before it.
        while locks.pop().is_some() {}

        let ours = self.index();
        let copy = read_tree(&self.copy());
        for (path, node) in &others {
            let now = copy.get(path);
            assert_eq!(now, Some(node), "{path:?} is not ours, and changed");
        }
        for (path, node) in &copy {
            let holds_others = || others.keys().any(|other| covers(path, other));
            assert!(
                ours.contains_key(path)
                    || others.contains_key(path)
                    || (*node == Node::Directory && holds_others()),
                "{path:?} is left without a reason"
            );
        }
        for path in ours.keys() {
            let parent = path.parent();
            let has_parent =
                parent.is_none_or(|parent| ours.get(&parent) == Some(&Entry::Directory));
            assert!(
                has_parent,
                "{path:?} has a record, and its directory has none"
            );
        }
        for (path, node) in &others {
            // We may take over a path that has the right content already.
            let may_be_ours = ours_before.contains_key(path) || expected.get(path) == Some(node);
            assert!(
                !ours.contains_key(path) || may_be_ours,
                "{path:?} is not ours, and has a record"
            );
        }
        self.check_locked(&locked, &expected, &ours_before, [&before, &copy], &ours);
        self.check_result(&flushed, &others, &expected, &locked);
        if flushed.is_ok() {
            let ours: Tree = ours
                .into_iter()
                .map(|(path, entry)| (path, entry.into()))
                .collect();
            assert_eq!(ours, expected);
            for (path, node) in &expected {
                assert_eq!(copy.get(path), Some(node), "{path:?}");
            }
            // The client cannot know what is in such a directory.
            let is_expected = |path: &&WirePath| expected.get(path) == Some(&Node::Directory);
            assert_eq!(locked.iter().find(is_expected), None);
        }
        flushed
    }

    /// Checks that the server still has what it had where the client could not read.
    fn check_locked(
        &self,
        locked: &[WirePath],
        expected: &Tree,
        ours_before: &Index,
        [before, copy]: [&Tree; 2],
        ours: &Index,
    ) {
        let patterns = self.patterns();
        for (path, entry) in ours_before {
            // A directory that cannot be read is still known to be a directory.
            let is_known = |lock: &WirePath| {
                lock == path && self.driver.directory.join(path.as_str()).is_dir()
            };
            let is_locked = |lock: &&WirePath| covers(lock, path) && !is_known(lock);
            if locked.iter().find(is_locked).is_none()
                || (is_left_out(&patterns, path, *entry == Entry::Directory)
                    && !expected.contains_key(path))
            {
                continue;
            }
            assert!(
                ours.contains_key(path),
                "{path:?} was not read, and has no record now"
            );
            let now = copy.get(path);
            assert!(
                now == before.get(path) || now == expected.get(path),
                "{path:?} was not read, and changed"
            );
        }
    }

    /// Checks that a flush that failed says why, and that the reason is one that the test made.
    fn check_result(
        &self,
        flushed: &Result<Flushed, FlushError>,
        others: &Tree,
        expected: &Tree,
        locked: &[WirePath],
    ) {
        match flushed {
            Ok(_) | Err(FlushError::Lost) => {}
            Err(FlushError::Unread(paths)) => {
                assert!(!paths.is_empty(), "the flush failed without a reason");
                for path in paths {
                    let path = path.clone().try_into().unwrap();
                    let is_locked = locked.iter().any(|lock| covers(lock, &path));
                    assert!(is_locked, "{path:?} could be read");
                }
            }
            Err(FlushError::Paths(failed)) => {
                assert!(!failed.is_empty(), "the flush failed without a reason");
                for (index, FailedPath { path, reason }) in failed.iter().enumerate() {
                    let FailureReason::Blocked(_) = reason else {
                        panic!("{path:?}: {reason:?}");
                    };
                    // Someone else's things in a directory do not matter when we want a directory.
                    let wanted = expected.get(path);
                    let mut in_the_way = others.iter().filter(|(other, node)| {
                        covers(path, other) && *other != path && wanted != Some(&Node::Directory)
                            || *other == path && wanted != Some(node)
                    });
                    assert!(
                        in_the_way.next().is_some(),
                        "nothing is in the way of {path:?}"
                    );
                    let is_repeated = |first: &FailedPath| covers(&first.path, path);
                    assert!(!failed[..index].iter().any(is_repeated), "{failed:?}");
                }
            }
            Err(error) => panic!("{error:?}"),
        }
    }

    async fn run(&self, phases: &[Phase]) {
        for phase in phases {
            for edit in &phase.client {
                edit.apply(&self.driver.directory);
            }
            if let Some(patterns) = phase.patterns {
                fs::write(self.driver.directory.join(".yonderignore"), patterns).unwrap();
            }
            for edit in &phase.server {
                edit.apply(&self.copy());
            }
            let _ = self.flush_and_check(phase.cut, &phase.locked).await;
        }

        // The user moves away what the server names, until nothing is in the way.
        let mut moved = 0;
        while let Err(error) = self.flush_and_check(None, &[]).await {
            let FlushError::Paths(failed) = error else {
                panic!("{error:?}");
            };
            for FailedPath { path, .. } in failed {
                let away = self.root.path().join(format!("moved-{moved}"));
                fs::rename(self.copy().join(path.as_str()), away).unwrap();
                moved += 1;
            }
            assert!(moved < 50, "the flush never succeeds");
        }
        let again = self.flush(None, FileCheck::All).await.unwrap();
        assert_eq!(again.change_count, 0);
    }
}

/// `PROPTEST_CASES` sets another number of cases, for a long run.
fn config() -> ProptestConfig {
    let mut config = ProptestConfig::default();
    if std::env::var_os("PROPTEST_CASES").is_none() {
        config.cases = 12;
    }
    config
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn a_flush_makes_the_copy_equal_and_keeps_the_files_of_others(phases in vec(phase(), 1..6)) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async { World::new().await.run(&phases).await });
    }
}

/// The index still has every file, so only the check of the files shows that they are gone.
#[tokio::test]
async fn a_flush_restores_a_directory_that_someone_deleted() {
    let world = World::new().await;
    for edit in [
        Edit::CreateDirectory("a".into()),
        Edit::Write("a/b".into(), 1, false),
        Edit::Write("c".into(), 3, false),
    ] {
        edit.apply(&world.driver.directory);
    }
    world.flush_and_check(None, &[]).await.unwrap();
    fs::remove_dir_all(world.copy()).unwrap();
    let Err(FlushError::Server(Reply::Failed(failure))) =
        world.flush(None, FileCheck::Changed).await
    else {
        panic!("the server found the directory");
    };
    assert!(failure.to_string().contains("`yonder sync create`"));

    let mut client = world.connect().await;
    let create = Request::CreateSync(world.driver.key.clone());
    assert_eq!(client.request(create).await, Reply::SyncCreated);
    world.disconnect(client.link, client.served).await;
    let flushed = world.flush_and_check(None, &[]).await.unwrap();
    let drifted: Vec<_> = flushed.drifted.iter().map(WirePath::as_str).collect();
    assert_eq!(drifted, ["a", "a/b", "c"]);
}
