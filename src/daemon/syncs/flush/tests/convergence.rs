//! Tests that a flush makes the server's copy equal to the client's directory, whatever happened to
//! either of them, and that nothing of someone else's gets lost on the way.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{Duration, SystemTime},
};

use proptest::{collection::vec, option, prelude::*, sample::select};

use crate::{
    config::ServerName,
    daemon::{
        fake::Network,
        syncs::{
            Syncs,
            tests::{create, name, network},
        },
    },
    ipc::{
        flush::{FailedPath, FlushedCopy, VerificationResult},
        sync::FlushedSyncs,
    },
    protocol::message::{FileCheck, SyncKey},
    sync::{
        index::{ContentId, Digest, Entry, Index},
        path::WirePath,
        scan::Reads,
    },
    test_directory::TestDirectory,
};

/// The names of all files, so few that both sides often use the same path. Windows takes `a` and `A` for one
/// name, and Linux for two. No pattern of the test names them.
const NAMES: [&str; 7] = ["a", "a", "b", "b", "c", "c", "A"];

/// Whether a path is `directory` or something below it.
fn covers(directory: &WirePath, path: &WirePath) -> bool {
    path.as_str()
        .strip_prefix(directory.as_str())
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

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
    /// Changes only the capitalisation of an `a` at the end of the path.
    ChangeCase(PathBuf),
    /// Puts a directory with a file in the place of a file, or a file in the place of a directory.
    ChangeKind(PathBuf),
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
    /// Whether someone on the server has also written to every file that the user has just edited.
    has_conflicts: bool,
    flush: Flush,
    /// The number of bytes from the client after which each connection breaks.
    cuts: Vec<u64>,
    /// Whether the daemon starts again before the flush.
    restarts: bool,
}

/// What happens during a flush.
#[derive(Clone, Debug)]
enum Flush {
    /// Some paths on the client cannot be read.
    Locked {
        paths: Vec<PathBuf>,
        /// Whether this is also true for every path that the user has just edited.
        locks_edited: bool,
        /// Whether a scan has read the files before.
        is_known: bool,
    },
    /// Another command flushes at the same time.
    Twice,
    /// A user edits files on the client.
    Edited(Vec<Edit>),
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
        2 => path().prop_map(Edit::ChangeCase),
        1 => (path(), select(vec!["a", "../b", "/tmp"])).prop_map(|(path, to)| Edit::Link(path, to)),
        1 => path().prop_map(Edit::Socket),
    ]
}

/// Edits while no flush runs, which can go through states that a flush may not see.
fn quiet_edit() -> impl Strategy<Value = Edit> {
    prop_oneof![5 => edit(), 1 => path().prop_map(Edit::ChangeKind)]
}

fn phase() -> impl Strategy<Value = Phase> {
    (
        option::weighted(0.2, select(vec!["", "b\n", "/c/b\n", "c/\n"])),
        vec(quiet_edit(), 0..12),
        vec(quiet_edit(), 0..6),
        any::<bool>(),
        prop_oneof![
            (vec(path(), 0..3), any::<bool>(), any::<bool>()).prop_map(
                |(paths, locks_edited, is_known)| Flush::Locked {
                    paths,
                    locks_edited,
                    is_known,
                }
            ),
            Just(Flush::Twice),
            vec(edit(), 1..12).prop_map(Flush::Edited),
        ],
        // A flush connects again a few times, and gives up when that does not help.
        prop_oneof![Just(Vec::new()), vec(0_u64..3000, 1..5)],
        any::<bool>(),
    )
        .prop_map(
            |(patterns, client, server, has_conflicts, flush, cuts, restarts)| Phase {
                patterns,
                client,
                server,
                has_conflicts,
                flush,
                cuts,
                restarts,
            },
        )
}

impl Edit {
    fn apply(&self, root: &Path) {
        let place = |path: &PathBuf| root.join(path);
        let paths = match self {
            Self::Rename(from, to) => vec![place(from), place(to)],
            Self::Write(path, ..)
            | Self::CreateDirectory(path)
            | Self::ChangeKind(path)
            | Self::ChangeCase(path)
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
                // As most editors do, so that no part of a content is ever at the path.
                let mut new = tempfile::NamedTempFile::new_in(root.parent().unwrap()).unwrap();
                new.write_all(contents()[*content].as_bytes()).unwrap();
                if *is_old {
                    new.as_file().set_modified(next_old_time()).unwrap();
                }
                new.persist(path).map(drop).map_err(|error| error.error)
            }
            Self::CreateDirectory(_) => fs::create_dir(path),
            Self::Delete(_) if found.as_ref().is_some_and(fs::Metadata::is_dir) => {
                fs::remove_dir_all(path)
            }
            Self::Delete(_) => fs::remove_file(path),
            Self::ChangeCase(_) => {
                let Some(name) = spelling(path) else { return };
                let other = match name.as_str() {
                    "a" => "A",
                    "A" => "a",
                    _ => return,
                };
                let other = path.with_file_name(other);
                // On Linux, this can be another file.
                if spelling(&other).as_deref() == other.file_name().and_then(|name| name.to_str()) {
                    return;
                }
                fs::rename(path.with_file_name(name), other)
            }
            Self::ChangeKind(place) => match found {
                None => return,
                Some(found) if found.is_dir() => {
                    let _ = fs::remove_dir_all(path);
                    return Self::Write(place.clone(), 1, true).apply(root);
                }
                Some(_) => {
                    let _ = fs::remove_file(path);
                    let _ = fs::create_dir(path);
                    return Self::Write(place.join("a"), 2, true).apply(root);
                }
            },
            Self::Rename(..) => {
                if paths[1].symlink_metadata().is_ok() {
                    return;
                }
                fs::rename(path, &paths[1])
            }
            #[cfg(has_server)]
            Self::Link(_, target) => {
                let new = root.with_file_name("new-link");
                std::os::unix::fs::symlink(target, &new).unwrap();
                fs::rename(&new, path).or_else(|_| fs::remove_file(new))
            }
            #[cfg(has_server)]
            Self::Socket(_) => {
                use rustix::fs::{CWD, FileType, Mode, mknodat};

                let new = root.with_file_name("new-socket");
                mknodat(CWD, &new, FileType::Socket, Mode::RWXU, 0).unwrap();
                fs::rename(&new, path).or_else(|_| fs::remove_file(new))
            }
            #[cfg(not(has_server))]
            Self::Link(..) | Self::Socket(_) => Ok(()),
        };
    }
}

impl Edit {
    fn path(&self) -> &Path {
        match self {
            Self::Rename(_, path)
            | Self::Write(path, ..)
            | Self::CreateDirectory(path)
            | Self::ChangeKind(path)
            | Self::ChangeCase(path)
            | Self::Delete(path)
            | Self::Link(path, _)
            | Self::Socket(path) => path,
        }
    }
}

fn next_old_time() -> SystemTime {
    static COUNT: AtomicU64 = AtomicU64::new(1);
    SystemTime::UNIX_EPOCH + Duration::from_secs(COUNT.fetch_add(1, Ordering::Relaxed))
}

/// Returns the name of what is at a path as the directory has it, which can be spelled differently.
fn spelling(path: &Path) -> Option<String> {
    let wanted = path.file_name()?.to_str()?;
    let names = fs::read_dir(path.parent()?).ok()?;
    let mut names = names.filter_map(|entry| entry.ok()?.file_name().into_string().ok());
    names.find(|name| name == wanted || cfg!(windows) && name.eq_ignore_ascii_case(wanted))
}

/// Writes the paths of a tree in the way in which the system compares them. The server of these tests runs
/// on the same system, and there it can keep the old spelling of a directory.
fn folded<T>(tree: impl IntoIterator<Item = (WirePath, T)>) -> BTreeMap<WirePath, T> {
    let paths = tree.into_iter().map(|(path, found)| {
        let path = if cfg!(windows) {
            path.as_str().to_lowercase().try_into().unwrap()
        } else {
            path
        };
        (path, found)
    });
    paths.collect()
}

/// Returns the path as [`folded`] writes it.
fn on_disk(path: &WirePath) -> WirePath {
    let paths = folded([(path.clone(), ())]);
    paths.into_keys().next().unwrap()
}

fn has_link_above(root: &Path, path: &Path) -> bool {
    let above = path.ancestors().skip(1);
    let mut above = above.take_while(|directory| *directory != root);
    above.any(|directory| fs::symlink_metadata(directory).is_ok_and(|found| found.is_symlink()))
}

/// Something in a directory that cannot be read until this is dropped.
pub struct Locked {
    path: WirePath,
    #[cfg(has_server)]
    place: (PathBuf, fs::Permissions),
    #[cfg(windows)]
    _file: fs::File,
}

impl Locked {
    /// Locks a file or a directory. Returns `None` where nothing can be locked.
    #[cfg(has_server)]
    pub fn new(root: &Path, path: &Path) -> Option<Self> {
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
    pub fn new(root: &Path, path: &Path) -> Option<Self> {
        use std::os::windows::fs::OpenOptionsExt;

        let mut options = fs::File::options();
        let file = options.read(true).share_mode(0).open(root.join(path));
        let _file = file.ok()?;
        Some(Self {
            path: spelled(root, path),
            _file,
        })
    }

    #[cfg(not(any(has_server, windows)))]
    pub fn new(_root: &Path, _path: &Path) -> Option<Self> {
        None
    }
}

#[cfg(has_server)]
impl Drop for Locked {
    fn drop(&mut self) {
        fs::set_permissions(&self.place.0, self.place.1.clone()).unwrap();
    }
}

/// Returns a path with the names as the directories have them.
#[cfg(windows)]
fn spelled(root: &Path, path: &Path) -> WirePath {
    let mut place = root.to_owned();
    for name in path {
        let name = spelling(&place.join(name)).unwrap();
        place.push(name);
    }
    wire_path(place.strip_prefix(root).unwrap())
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
        "/c/b\n" => covers(&"c/b".to_owned().try_into().unwrap(), path),
        "c/\n" => {
            let parent = path.parent();
            let mut above = parent.iter().flat_map(|parent| parent.as_str().split('/'));
            above.any(|name| name == "c") || (is_directory && path.name() == "c")
        }
        other => panic!("{other:?} is not one of the patterns"),
    }
}

fn patterns(directory: &Path) -> String {
    fs::read_to_string(directory.join(".yonderignore")).unwrap_or_default()
}

/// Returns what a server has to have when the client's directory is like this.
fn expected(directory: &Path) -> Tree {
    let patterns = patterns(directory);
    let mut tree = read_tree(directory);
    tree.retain(|path, node| {
        *node != Node::Special && !is_left_out(&patterns, path, *node == Node::Directory)
    });
    tree
}

/// A client's directory with a sync on a server.
struct World {
    network: Network,
    syncs: Arc<Syncs>,
    key: SyncKey,
}

impl World {
    async fn new() -> Self {
        let network = network(&["devbox"]);
        let syncs = network.syncs();
        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        let name = name("my-project");
        let id = syncs.sync(&name).await.unwrap().id;
        Self {
            network,
            syncs,
            key: SyncKey { name, id },
        }
    }

    fn directory(&self) -> PathBuf {
        self.network.path("my-project")
    }

    fn copy(&self) -> PathBuf {
        self.network.path("devbox/my-project")
    }

    /// Flushes, and connects again at once even if that has just failed.
    async fn flush(&self) -> FlushedCopy {
        let server: ServerName = "devbox".to_owned().try_into().unwrap();
        self.syncs.servers.forget_failure(&server).await;
        let names = FlushedSyncs::Named([self.key.name.clone()].into());
        let flushed = self.syncs.flush(names, Default::default(), None).await;
        let mut flushed = flushed.unwrap();
        self.syncs.confirm(&flushed);
        flushed.syncs.remove(0).servers.remove(0)
    }

    /// Returns the server's index, over a connection that does not break.
    async fn index(&self) -> Index {
        self.network.cut_after("devbox", &[]);
        let server: ServerName = "devbox".to_owned().try_into().unwrap();
        for _ in 0..3 {
            self.syncs.servers.forget_failure(&server).await;
            let config = self.syncs.config().unwrap();
            let primary = self.syncs.primary(&config, &server).await.unwrap();
            // No index has the digest of this one, because a file cannot be a directory too.
            let nothing = Index::from([(wire_path("no/such".as_ref()), Entry::Directory)]);
            let compared = primary
                .compare_index(self.key.clone(), Digest::of(&nothing), FileCheck::None)
                .await;
            // A connection that is about to break can still look open.
            if let Ok(compared) = compared {
                return compared.index.unwrap();
            }
        }
        panic!("the server does not answer");
    }

    /// Flushes, and checks what must be true whether that succeeds or not. Returns the result.
    async fn flush_and_check(&self, flush: &Flush, cuts: &[u64]) -> FlushedCopy {
        let patterns = patterns(&self.directory());
        let exact_ours_before = self.index().await;
        let ours_before = folded(exact_ours_before.clone());
        let before = folded(read_tree(&self.copy()));
        if !cuts.is_empty() {
            // The next flush needs a new connection, which breaks.
            self.network.cut("devbox").await;
            self.network.cut_after("devbox", cuts);
        }

        // Every state of the client's directory since the flush started, and at least one.
        let mut states = vec![expected(&self.directory())];
        let mut locked = Vec::new();
        let results = match flush {
            Flush::Locked {
                paths, is_known, ..
            } => {
                if *is_known {
                    let sync = self.syncs.sync(&self.key.name).await.unwrap();
                    let scan = self.syncs.scan(&self.key.name, &sync, Reads::Changed);
                    scan.await.unwrap();
                }
                let lock = |path: &PathBuf| Locked::new(&self.directory(), path);
                let mut locks: Vec<_> = paths.iter().filter_map(lock).collect();
                let result = self.flush().await;
                locked.extend(locks.iter().map(|lock| lock.path.clone()));
                // What is in a locked directory was locked before it.
                while locks.pop().is_some() {}
                vec![result]
            }
            Flush::Twice => {
                let (first, second) = tokio::join!(self.flush(), self.flush());
                vec![first, second]
            }
            Flush::Edited(edits) => {
                let (edits, directory) = (edits.clone(), self.directory());
                let edited = tokio::task::spawn_blocking(move || {
                    let edited = edits.iter().map(|edit| {
                        edit.apply(&directory);
                        let state = expected(&directory);
                        thread::sleep(Duration::from_micros(300));
                        state
                    });
                    edited.collect::<Vec<_>>()
                });
                let (result, edited) = tokio::join!(self.flush(), edited);
                states.extend(edited.unwrap());
                vec![result]
            }
        };
        let exact_ours = self.index().await;
        if results.iter().any(|result| result.up_to_date) && states.len() == 1 {
            let ours = exact_ours.iter();
            let ours: Tree = ours
                .map(|(path, entry)| (path.clone(), (*entry).into()))
                .collect();
            assert_eq!(ours, states[0]);
        }
        let trees = [&before, &folded(read_tree(&self.copy()))];
        self.check_locked(&locked, &states[0], &exact_ours_before, trees, &exact_ours);
        if states.len() == 1 && cuts.is_empty() {
            check_restored(&results, &exact_ours_before, trees, &states[0], &patterns);
        }
        let old_spellings = find_old_spellings(&exact_ours, &states);
        let ours = folded(exact_ours);
        let copy = folded(read_tree(&self.copy()));
        let states: Vec<_> = states.into_iter().map(folded).collect();
        let locked = locked.into_iter().map(|path| (path, ()));
        let locked: Vec<_> = folded(locked).into_keys().collect();

        let is_expected = |path: &WirePath, node: Option<&Node>| {
            states.iter().any(|state| state.get(path) == node)
        };
        // A flush forgets what a pattern leaves out, unless the client has something there about which the
        // pattern says nothing. While the user edits, that depends on the moment.
        let can_be_forgotten = |path: &WirePath| {
            is_expected(path, None)
                && ours_before
                    .get(path)
                    .is_some_and(|entry| is_left_out(&patterns, path, *entry == Entry::Directory))
        };
        let is_forgotten = |path: &WirePath| {
            can_be_forgotten(path) && states.iter().all(|state| !state.contains_key(path))
        };
        // Everything that nothing may change or delete.
        let mut others = before.clone();
        others.retain(|path, _| !ours_before.contains_key(path) || is_forgotten(path));
        self.check_others(
            &others,
            &copy,
            &ours,
            &ours_before,
            &is_expected,
            &can_be_forgotten,
        );
        let mut in_the_way = others.clone();
        // The server knows only the old spelling, so it takes what someone put there for something that is
        // in the way of the new one.
        in_the_way.extend(old_spellings.into_iter().filter_map(|(path, ours)| {
            let found = *copy.get(&path)?;
            (found != ours).then_some((path, found))
        }));
        for result in &results {
            check_result(result, &in_the_way, &states, &locked, cuts);
        }
        if results.iter().any(|result| result.up_to_date) {
            let ours: Tree = ours
                .into_iter()
                .map(|(path, entry)| (path, entry.into()))
                .collect();
            let paths = states.iter().flat_map(Tree::keys).chain(ours.keys());
            for path in paths {
                let node = ours.get(path);
                assert!(is_expected(path, node), "{path:?} is {node:?} in the index");
                if let Some(node) = node {
                    assert_eq!(copy.get(path), Some(node), "{path:?}");
                }
            }
            // The client cannot know what is in such a directory.
            let is_directory = |path: &&WirePath| states[0].get(path) == Some(&Node::Directory);
            assert_eq!(locked.iter().find(is_directory), None);
        }
        results.into_iter().next().unwrap()
    }

    /// Checks that what is not ours is as before, and that everything has a reason to be there.
    fn check_others(
        &self,
        others: &Tree,
        copy: &Tree,
        ours: &Index,
        ours_before: &Index,
        is_expected: &impl Fn(&WirePath, Option<&Node>) -> bool,
        can_be_forgotten: &impl Fn(&WirePath) -> bool,
    ) {
        for (path, node) in others {
            let now = copy.get(path);
            // One round takes over what is the same on the client, and the next one can then follow an edit.
            let was_taken_over = is_expected(path, Some(node)) && is_expected(path, now);
            assert!(
                now == Some(node) || was_taken_over,
                "{path:?} is not ours, and changed from {node:?} to {now:?}"
            );
            // We may take over a path that has the right content already.
            let may_be_ours = ours_before.contains_key(path) || is_expected(path, Some(node));
            assert!(
                !ours.contains_key(path) || may_be_ours,
                "{path:?} is not ours, and has a record"
            );
        }
        for (path, node) in copy {
            let holds_others = || {
                let mut kept = copy.keys();
                kept.any(|other| {
                    covers(path, other) && (others.contains_key(other) || can_be_forgotten(other))
                })
            };
            assert!(
                ours.contains_key(path)
                    || others.contains_key(path)
                    || (*node == Node::Directory && holds_others())
                    || can_be_forgotten(path),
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
        let patterns = patterns(&self.directory());
        for (path, entry) in ours_before {
            // A directory that cannot be read is still known to be a directory.
            let is_known =
                |lock: &WirePath| lock == path && self.directory().join(path.as_str()).is_dir();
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
            let [before, now] = [before, copy].map(|tree| tree.get(&on_disk(path)));
            assert!(
                now == before || now == expected.get(path),
                "{path:?} was not read, and changed"
            );
        }
    }

    async fn run(&mut self, phases: &[Phase]) {
        for phase in phases {
            for edit in &phase.client {
                edit.apply(&self.directory());
            }
            if let Some(patterns) = phase.patterns {
                fs::write(self.directory().join(".yonderignore"), patterns).unwrap();
            }
            if phase.has_conflicts {
                for edit in &phase.client {
                    Edit::Write(edit.path().to_owned(), 1, false).apply(&self.copy());
                }
            }
            for edit in &phase.server {
                edit.apply(&self.copy());
            }
            if phase.restarts {
                self.syncs = self.network.syncs();
            }
            let mut flush = phase.flush.clone();
            if let Flush::Locked {
                paths,
                locks_edited: true,
                ..
            } = &mut flush
            {
                paths.extend(phase.client.iter().map(|edit| edit.path().to_owned()));
            }
            self.flush_and_check(&flush, &phase.cuts).await;
            if !phase.cuts.is_empty() {
                // The connection can still be one that breaks, and with it an answer that names what the
                // next flush overwrites.
                self.index().await;
                self.network.cut("devbox").await;
            }
        }

        // The user moves away what the server names, until nothing is in the way.
        let mut moved = 0;
        loop {
            let quiet = Flush::Locked {
                paths: Vec::new(),
                locks_edited: false,
                is_known: false,
            };
            let result = self.flush_and_check(&quiet, &[]).await;
            if result.up_to_date {
                break;
            }
            assert!(!result.failed.is_empty(), "{result:?}");
            for FailedPath { path, .. } in result.failed {
                let away = self.network.path(&format!("moved-{moved}"));
                fs::rename(self.copy().join(path), away).unwrap();
                moved += 1;
            }
            assert!(moved < 50, "the flush never succeeds");
        }
        // The connection can still be one that breaks.
        self.syncs = self.network.syncs();
        let verified = self.syncs.verify(&self.key.name, Default::default()).await;
        let verified = verified.unwrap();
        assert_eq!(verified.servers[0].result, VerificationResult::Equal);
        let change_count = self.network.change_count("devbox");
        let again = self.flush().await;
        assert!(again.up_to_date, "{again:?}");
        assert_eq!(again.changes, Some(Default::default()));
        assert_eq!(self.network.change_count("devbox"), change_count);
    }
}

/// Returns what the index still has under another capitalisation than the client. Nothing is like that on
/// Linux, where the other capitalisation is another path.
fn find_old_spellings(ours: &Index, states: &[Tree]) -> Tree {
    let has_other_spelling = |path: &WirePath| {
        states.iter().any(|state| {
            let mut paths = state.keys();
            !state.contains_key(path) && paths.any(|other| on_disk(other) == on_disk(path))
        })
    };
    let ours = ours.iter().filter(|(path, _)| has_other_spelling(path));
    folded(ours.map(|(path, entry)| (path.clone(), (*entry).into())))
}

/// Checks that the flushes name every edit on the server that they undid.
fn check_restored(
    results: &[FlushedCopy],
    ours_before: &Index,
    [before, copy]: [&Tree; 2],
    expected: &Tree,
    patterns: &str,
) {
    let changes = results.iter().filter_map(|result| result.changes.as_ref());
    let restored: BTreeSet<_> = changes
        .flat_map(|changes| &changes.restored.paths)
        .map(|path| path.trim_end_matches('/'))
        .collect();
    let is_up_to_date = results.iter().any(|result| result.up_to_date);
    for (path, entry) in ours_before {
        let theirs = before.get(&on_disk(path));
        let is_directory = *entry == Entry::Directory;
        let is_forgotten =
            is_left_out(patterns, path, is_directory) && !expected.contains_key(path);
        // A deletion on the server is undone only when the same kind of thing comes back.
        let wanted = expected.get(path);
        let is_same_kind =
            wanted.is_some_and(|wanted| (*wanted == Node::Directory) == is_directory);
        let is_gone = theirs.is_none() && !(is_same_kind && is_up_to_date);
        // A directory with files of others in it stays.
        let is_kept = theirs.is_some() && copy.get(&on_disk(path)) == theirs;
        let is_theirs = theirs != Some(&(*entry).into());
        if is_theirs && !is_gone && !is_kept && !is_forgotten {
            assert!(
                restored.contains(path.as_str()),
                "{path:?} was {theirs:?}, and nobody said that it was overwritten"
            );
        }
    }
}

/// Checks that a flush that failed says why, and that the reason is one that the test made.
fn check_result(
    result: &FlushedCopy,
    in_the_way: &Tree,
    states: &[Tree],
    locked: &[WirePath],
    cuts: &[u64],
) {
    let Some(error) = &result.error else {
        assert!(result.up_to_date);
        assert_eq!(result.failed, []);
        return;
    };
    assert!(!result.up_to_date);
    if result.failed.is_empty() {
        let is_cut = ["server-connection-lost", "server-unreachable"].contains(&&*error.code);
        assert!(is_cut && !cuts.is_empty(), "{error:?}");
    }
    for (index, failed) in result.failed.iter().enumerate() {
        // The root itself has no path that can cross the connection.
        let path = match failed.path.as_str() {
            "." => "root".to_owned(),
            path => path.to_owned(),
        };
        let path = on_disk(&path.try_into().unwrap());
        match &*failed.code {
            "file-unreadable" => {
                let is_locked = locked.iter().any(|lock| covers(lock, &path));
                assert!(is_locked, "{failed:?} could be read");
            }
            "path-blocked" => {
                // Someone else's things in a directory do not matter when we want a directory.
                let is_in_the_way = |wanted: Option<&Node>| {
                    in_the_way.iter().any(|(other, node)| {
                        covers(&path, other) && *other != path && wanted != Some(&Node::Directory)
                            || *other == path && wanted != Some(node)
                    })
                };
                assert!(
                    states.iter().any(|state| is_in_the_way(state.get(&path))),
                    "nothing is in the way of {path:?}"
                );
                let is_repeated = |first: &FailedPath| {
                    first.code == "path-blocked" && {
                        let first = first.path.clone().try_into().unwrap();
                        folded([(first, ())])
                            .keys()
                            .any(|first| covers(first, &path))
                    }
                };
                assert!(
                    !result.failed[..index].iter().any(is_repeated),
                    "{result:?}"
                );
            }
            "file-changing" => {
                // The root changes with everything in it.
                let is_near = |other: &WirePath| {
                    failed.path == "." || covers(&path, other) || covers(other, &path)
                };
                let has_changed = states.windows(2).any(|pair| {
                    let paths = pair[0].keys().chain(pair[1].keys());
                    let mut near = paths.filter(|other| is_near(other));
                    near.any(|other| pair[0].get(other) != pair[1].get(other))
                });
                assert!(has_changed, "{failed:?} did not change");
            }
            _ => panic!("{failed:?}"),
        }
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

/// The server keeps the directory `A`, because the file in it cannot be read. On its disk, a file that
/// someone put there is then in the way of the directory `a`.
#[cfg(windows)]
#[tokio::test(start_paused = true)]
async fn a_new_capitalisation_can_be_blocked_on_a_server_that_ignores_it() {
    let phase = |client, server, locked| Phase {
        patterns: None,
        client,
        server,
        has_conflicts: false,
        flush: Flush::Locked {
            paths: locked,
            locks_edited: false,
            is_known: false,
        },
        cuts: Vec::new(),
        restarts: false,
    };
    let change_kind = |path: &str| Edit::ChangeKind(path.into());
    let phases = [
        phase(vec![Edit::Write("A".into(), 0, false)], vec![], vec![]),
        phase(vec![change_kind("A")], vec![], vec![]),
        phase(
            vec![change_kind("a"), change_kind("a")],
            vec![change_kind("a")],
            vec!["a/a".into()],
        ),
    ];
    World::new().await.run(&phases).await;
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn a_flush_makes_the_copy_equal_and_keeps_the_files_of_others(phases in vec(phase(), 1..6)) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async { World::new().await.run(&phases).await });
        drop(runtime);
        TestDirectory::delete_all();
    }
}
