//! Tests that a flush makes the server's copy equal to the client's directory, whatever happened to
//! either of them, and that nothing of someone else's gets lost on the way. The daemon watches the directory
//! meanwhile, so automatic flushes run before, between and during those that a user asks for.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{Duration, SystemTime},
};

use proptest::{collection::vec, option, prelude::*, sample::select};
use tokio::time::sleep;

use crate::{
    config::ServerName,
    daemon::{
        fake::{FakeWatchers, Network},
        servers::Caller,
        syncs::{
            Syncs,
            tests::{create, key, name, network},
            watch::LAST_RETRY,
        },
        watcher::{ChangeKind, Notice},
    },
    error::CliError,
    ipc::{
        flush::{FailedPath, FlushedCopy, VerificationResult},
        sync::FlushedSyncs,
    },
    protocol::message::FileCheck,
    sync::{
        index::{ContentId, Digest, Entry, Executable, Index},
        path::WirePath,
        scan::Reads,
    },
    test_directory::TestDirectory,
};

mod bits;
mod disturbance;
use disturbance::{Disturbance, Disturbed, disturbance, is_removed, open};

/// The names of all files, so few that both sides often use the same path. Windows takes `a` and `A` for one
/// name, and Linux for two. No pattern of the test names them.
const NAMES: [&str; 7] = ["a", "a", "b", "b", "c", "c", "A"];

/// Whether a path is `directory` or something below it.
fn covers(directory: &WirePath, path: &WirePath) -> bool {
    path.as_str()
        .strip_prefix(directory.as_str())
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// Some contents have the same length. The large ones have most of their chunks in common, and the last one
/// has some of them twice.
static CONTENTS: LazyLock<Vec<Vec<u8>>> = LazyLock::new(|| {
    let lines = (0..20_000).map(|number| format!("line {number}\n"));
    let large = lines.collect::<String>().into_bytes();
    let mut changed = large.clone();
    changed[100_000] = b'x';
    let insertion = [b"new\n", &*large].concat();
    let repeated = [&*large, &large].concat();
    let small = ["", "one", "two"].map(|content| content.as_bytes().to_vec());
    let large = [large, changed, insertion, repeated];
    small.into_iter().chain(large).collect()
});

/// The size of a file that both sides compare chunk by chunk.
const LARGE: u64 = 100_000;

/// What a user, a build or another program does in a directory. Where it does not fit what is there,
/// nothing happens.
#[derive(Clone, Debug)]
enum Edit {
    /// Writes a content. The file can get a time long ago, after which both sides trust its size and
    /// time. Every such time is another one.
    Write(PathBuf, usize, bool),
    /// Writes a few bytes into the middle of every large file, as a database does.
    PatchLarge,
    CreateDirectory(PathBuf),
    /// Deletes a file, or a directory with everything in it.
    Delete(PathBuf),
    Rename(PathBuf, PathBuf),
    /// Copies a file, also over another one.
    Copy(PathBuf, PathBuf),
    /// Lets two files or directories change places.
    Exchange(PathBuf, PathBuf),
    /// Changes only the capitalisation of an `a` at the end of the path.
    ChangeCase(PathBuf),
    /// Puts a directory with a file in the place of a file, or a file in the place of a directory.
    ChangeKind(PathBuf),
    /// Makes a link, also in the place of a file. It does nothing on Windows, from which Yonder does not
    /// sync links.
    #[cfg_attr(not(has_server), allow(dead_code))]
    Link(PathBuf, &'static str),
    /// Sets the executable bit of the file with this number, counted from the start again after the last one. On
    /// Linux, it is in the file system. On Windows, only the client has it, in git's index.
    SetExecutable(usize, bool),
    /// Lets git on a Windows client forget the file with this number.
    Untrack(usize),
    /// Makes a socket, also in the place of a file. It does nothing on Windows, which has none.
    Socket(PathBuf),
}

#[derive(Clone, Debug)]
struct Phase {
    /// The new content of `.yonderignore`, if it changes.
    patterns: Option<&'static str>,
    client: Vec<Edit>,
    /// The time after each edit of the client. An automatic flush can run in it.
    pause: Duration,
    /// Whether the watcher does not know which paths the user has edited.
    loses_reports: bool,
    server: Vec<Edit>,
    /// Whether someone on the server has also written to every file that the user has just edited.
    has_conflicts: bool,
    /// The time before the flush. An automatic flush can start at the same moment.
    wait: Duration,
    flush: Flush,
    /// The number of bytes from the client after which each connection breaks.
    cuts: Vec<u64>,
    /// Whether the daemon starts again before the flush.
    restarts: bool,
    /// What someone does to the server's copy of the base, after the same edits as on the client.
    base: Vec<Edit>,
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
    /// A program on the server does these, one after the other, to each large file that Yonder put there.
    Disturbed(Vec<Disturbance>),
    /// A user edits files on the client, and only automatic flushes run. Another command can interrupt
    /// them.
    Automatic {
        edits: Vec<Edit>,
        /// The time after which the command comes. It is real time, because the flush needs that too.
        interruption: Option<Duration>,
    },
}

/// Finds the files that both sides compare chunk by chunk.
fn large_files(root: &Path) -> Vec<PathBuf> {
    let mut large = Vec::new();
    let mut directories = vec![root.to_owned()];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            // This does not follow a link.
            let found = entry.metadata().unwrap();
            if found.is_dir() {
                directories.push(entry.path());
            } else if found.is_file() && found.len() >= LARGE {
                large.push(entry.path());
            }
        }
    }
    large
}

/// Writes into the middle of a file.
fn patch(path: &Path, content: [u8; 8]) -> io::Result<()> {
    let mut file = open(path)?;
    file.seek(SeekFrom::Start(file.metadata()?.len() / 2))?;
    file.write_all(&content)
}

fn path() -> impl Strategy<Value = PathBuf> {
    vec(select(&NAMES[..]), 1..4).prop_map(|names| names.iter().collect())
}

fn edit() -> impl Strategy<Value = Edit> {
    prop_oneof![
        5 => (path(), 0..CONTENTS.len(), any::<bool>())
            .prop_map(|(path, content, is_old)| Edit::Write(path, content, is_old)),
        3 => Just(Edit::PatchLarge),
        3 => path().prop_map(Edit::CreateDirectory),
        3 => path().prop_map(Edit::Delete),
        2 => (path(), path()).prop_map(|(from, to)| Edit::Rename(from, to)),
        3 => (path(), path()).prop_map(|(from, to)| Edit::Copy(from, to)),
        2 => path().prop_map(Edit::ChangeCase),
        1 => (path(), select(vec!["a", "../b", "/tmp"])).prop_map(|(path, to)| Edit::Link(path, to)),
        1 => path().prop_map(Edit::Socket),
        5 => (any::<usize>(), any::<bool>())
            .prop_map(|(number, is_executable)| Edit::SetExecutable(number, is_executable)),
        2 => any::<usize>().prop_map(Edit::Untrack),
    ]
}

/// Edits while no flush runs, which can go through states that a flush may not see.
fn quiet_edit() -> impl Strategy<Value = Edit> {
    prop_oneof![
        10 => edit(),
        2 => path().prop_map(Edit::ChangeKind),
        1 => (path(), path()).prop_map(|(one, other)| Edit::Exchange(one, other)),
    ]
}

fn phase() -> impl Strategy<Value = Phase> {
    (
        option::weighted(0.3, select(vec!["", "b\n", "/c/b\n", "c/\n", "c/\n"])),
        (
            vec(quiet_edit(), 0..12),
            select(vec![0, 0, 0, 600]).prop_map(Duration::from_millis),
            any::<bool>(),
        ),
        vec(quiet_edit(), 0..6),
        any::<bool>(),
        // The first automatic flush starts 500 ms after the last edit.
        select(vec![0, 500, 501, 3000]).prop_map(Duration::from_millis),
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
            vec(Just(Edit::PatchLarge), 1..12).prop_map(Flush::Edited),
            vec(disturbance(), 1..12).prop_map(Flush::Disturbed),
            (
                prop_oneof![Just(Vec::new()), vec(edit(), 1..12)],
                option::of((0..8000_u64).prop_map(Duration::from_micros)),
            )
                .prop_map(|(edits, interruption)| Flush::Automatic {
                    edits,
                    interruption,
                }),
        ],
        // A flush connects again a few times, and gives up when that does not help.
        prop_oneof![
            2 => Just(Vec::new()),
            1 => vec(0_u64..3000, 1..5),
            1 => vec(0_u64..60_000, 1..5),
        ],
        any::<bool>(),
        vec(quiet_edit(), 0..12),
    )
        .prop_map(
            |(patterns, edits, server, has_conflicts, wait, flush, cuts, restarts, base)| Phase {
                patterns,
                client: edits.0,
                pause: edits.1,
                loses_reports: edits.2,
                server,
                has_conflicts,
                wait,
                flush,
                cuts,
                restarts,
                base,
            },
        )
}

impl Edit {
    fn apply(&self, root: &Path) {
        let place = |path: &PathBuf| root.join(path);
        let paths = match self {
            Self::Rename(from, to) | Self::Copy(from, to) | Self::Exchange(from, to) => {
                vec![place(from), place(to)]
            }
            Self::Write(path, ..)
            | Self::CreateDirectory(path)
            | Self::ChangeKind(path)
            | Self::ChangeCase(path)
            | Self::Delete(path)
            | Self::Link(path, _)
            | Self::Socket(path) => vec![place(path)],
            Self::PatchLarge => {
                for path in large_files(root) {
                    // Another program can use the file.
                    let _ = patch(&path, next_number().to_le_bytes());
                }
                return;
            }
            Self::SetExecutable(number, is_executable) => {
                return bits::set(root, *number, Some(*is_executable));
            }
            Self::Untrack(number) => return bits::set(root, *number, None),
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
                new.write_all(&CONTENTS[*content]).unwrap();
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
                    return Self::Write(place.clone(), 3, true).apply(root);
                }
                Some(_) => {
                    let _ = fs::remove_file(path);
                    let _ = fs::create_dir(path);
                    return Self::Write(place.join("a"), 3, true).apply(root);
                }
            },
            Self::Rename(..) => {
                if paths[1].symlink_metadata().is_ok() {
                    return;
                }
                fs::rename(path, &paths[1])
            }
            Self::Copy(..) => {
                if !found.is_some_and(|found| found.is_file()) {
                    return;
                }
                // No part of a content is ever at the path.
                let new = root.with_file_name("new-copy");
                fs::copy(path, &new).unwrap();
                fs::rename(&new, &paths[1]).or_else(|_| fs::remove_file(new))
            }
            Self::Exchange(..) => {
                let aside = root.with_file_name("aside");
                if fs::rename(path, &aside).is_err() {
                    return;
                }
                // One of them can be in the other one.
                let _ = fs::rename(&paths[1], path);
                fs::rename(&aside, &paths[1]).or_else(|_| fs::rename(&aside, path))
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
                // Only `root` can make a socket like this on macOS.
                let kind = if cfg!(target_os = "macos") {
                    FileType::Fifo
                } else {
                    FileType::Socket
                };
                mknodat(CWD, &new, kind, Mode::RWXU, 0).unwrap();
                fs::rename(&new, path).or_else(|_| fs::remove_file(new))
            }
            #[cfg(not(has_server))]
            Self::Link(..) | Self::Socket(_) => Ok(()),
            Self::PatchLarge | Self::SetExecutable(..) | Self::Untrack(_) => {
                unreachable!("it has returned")
            }
        };
    }
}

impl Edit {
    /// Returns the path that the edit changes, if it is one.
    fn path(&self) -> Option<&Path> {
        match self {
            Self::Rename(_, path)
            | Self::Copy(_, path)
            | Self::Exchange(_, path)
            | Self::Write(path, ..)
            | Self::CreateDirectory(path)
            | Self::ChangeKind(path)
            | Self::ChangeCase(path)
            | Self::Delete(path)
            | Self::Link(path, _)
            | Self::Socket(path) => Some(path),
            Self::PatchLarge | Self::SetExecutable(..) | Self::Untrack(_) => None,
        }
    }

    /// Returns every path at which the edit can change something.
    fn paths(&self, root: &Path) -> Vec<PathBuf> {
        match self {
            Self::Rename(from, to) | Self::Exchange(from, to) => vec![from.clone(), to.clone()],
            Self::ChangeCase(path) => vec![path.with_file_name("a"), path.with_file_name("A")],
            Self::ChangeKind(path) => vec![path.clone(), path.join("a")],
            Self::PatchLarge => {
                let large = large_files(root).into_iter();
                let paths = large.map(|place| place.strip_prefix(root).unwrap().to_owned());
                paths.collect()
            }
            // A watcher does not see a change of git's index, which has the bits on Windows.
            Self::SetExecutable(number, _) if cfg!(unix) => {
                let file = bits::find(root, *number);
                file.map(|file| file.as_str().into()).into_iter().collect()
            }
            edit => edit.path().map(Path::to_owned).into_iter().collect(),
        }
    }
}

/// A watcher that reports what the edits of a test change.
#[derive(Clone)]
struct Reports {
    watchers: FakeWatchers,
    root: PathBuf,
}

impl Reports {
    /// Makes an edit, and reports it as a watcher does.
    fn apply(&self, edit: &Edit) {
        let find = |path: &PathBuf| fs::symlink_metadata(self.root.join(path)).ok();
        let paths = edit.paths(&self.root);
        let had: Vec<_> = paths.iter().map(|path| find(path).is_some()).collect();
        edit.apply(&self.root);
        for (path, had) in paths.iter().zip(had) {
            if had && !matches!(edit, Edit::Write(..)) {
                self.watchers.report_change(path, ChangeKind::Removed);
            }
            if let Some(found) = find(path) {
                let kind = if found.is_dir() {
                    ChangeKind::NewDirectory
                } else {
                    ChangeKind::Appeared
                };
                self.watchers.report_change(path, kind);
            }
        }
    }
}

fn next_old_time() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(next_number())
}

/// Returns another number each time.
fn next_number() -> u64 {
    static COUNT: AtomicU64 = AtomicU64::new(1);
    COUNT.fetch_add(1, Ordering::Relaxed)
}

/// Whether the volume of the test directories finds a file under every capitalisation of its name.
static IGNORES_CASE: LazyLock<bool> = LazyLock::new(|| {
    let directory = TestDirectory::new();
    fs::write(directory.path().join("a"), "").unwrap();
    directory.path().join("A").exists()
});

/// Returns the name of what is at a path as the directory has it, which can be spelled differently.
fn spelling(path: &Path) -> Option<String> {
    let wanted = path.file_name()?.to_str()?;
    let names = fs::read_dir(path.parent()?).ok()?;
    let mut names = names.filter_map(|entry| entry.ok()?.file_name().into_string().ok());
    names.find(|name| name == wanted || *IGNORES_CASE && name.eq_ignore_ascii_case(wanted))
}

/// Writes the paths of a tree in the way in which the volume compares them. The server of these tests uses
/// the same volume, and there it can keep the old spelling of a directory.
fn folded<T>(tree: impl IntoIterator<Item = (WirePath, T)>) -> BTreeMap<WirePath, T> {
    let paths = tree.into_iter().map(|(path, found)| {
        let path = if *IGNORES_CASE {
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
    #[cfg(unix)]
    place: (PathBuf, fs::Permissions),
    #[cfg(windows)]
    _file: fs::File,
}

impl Locked {
    /// Locks a file or a directory. Returns `None` where nothing can be locked.
    #[cfg(unix)]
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
}

#[cfg(unix)]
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

fn nodes(index: &Index) -> Tree {
    let entries = index.iter();
    entries
        .map(|(path, entry)| (path.clone(), (*entry).into()))
        .collect()
}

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
    key: crate::daemon::registry::LocalKey,
    /// The paths that someone has edited on the server since a flush of the user restored them.
    edited_there: Vec<WirePath>,
    /// What Yonder has written, and the patterns left out when they last changed or before that.
    forgotten: Tree,
}

impl World {
    /// Creates the sync from a base that something has edited in the same way as the client's directory.
    async fn new(edits: &[Edit]) -> Self {
        let network = network(&["devbox"]);
        // Some cases send their large files over other connections.
        network.allow_connections(1 + edits.len() as u8 % 3);
        bits::prepare(&network.path("my-project"));
        let syncs = network.syncs();
        fs::create_dir(network.path("base")).unwrap();
        create(&network, &syncs, "base", &["devbox"]).await.unwrap();
        for edit in edits {
            edit.apply(&network.path("my-project"));
            edit.apply(&network.path("devbox/base"));
        }
        let created = syncs.create(
            name("my-project"),
            network.path("my-project"),
            ["devbox".to_owned().try_into().unwrap()].into(),
            true,
            Some(name("base")),
            None,
        );
        created.await.unwrap();
        let key = key(&syncs, "my-project").await.unwrap();
        Self {
            network,
            syncs,
            key,
            edited_there: Vec::new(),
            forgotten: Tree::new(),
        }
    }

    /// Starts the daemon again.
    async fn restart(&mut self) {
        let turn = self.syncs.turn(&self.key.id).await;
        self.syncs.watches.lock().unwrap().clear();
        drop(turn);
        // A thread can still write the registry.
        drop(self.syncs.registry.lock().await);
        self.syncs = self.network.syncs();
        self.syncs.watch_all().await;
        self.syncs.watching(&self.key.id).await;
    }

    fn reports(&self) -> Reports {
        Reports {
            watchers: self.network.watchers.clone(),
            root: self.directory(),
        }
    }

    /// Returns the paths that flushes have overwritten on the server, and that no command has named yet.
    async fn unseen(&self) -> Vec<String> {
        let server: ServerName = "devbox".to_owned().try_into().unwrap();
        let sync = self.syncs.registered(&self.key).await.unwrap();
        let unseen = sync.unseen.get(&server);
        unseen.map_or_else(Vec::new, |unseen| unseen.list().paths)
    }

    fn directory(&self) -> PathBuf {
        self.network.path("my-project")
    }

    fn copy(&self) -> PathBuf {
        self.network.path("devbox/my-project")
    }

    /// Returns the server's copy of the base.
    fn base(&self) -> PathBuf {
        self.network.path("devbox/base")
    }

    /// Returns when each file on the server was changed.
    fn times(&self, copy: &Tree) -> BTreeMap<WirePath, SystemTime> {
        let files = copy
            .iter()
            .filter(|(_, node)| matches!(node, Node::File(_)));
        let times = files.map(|(path, _)| {
            let found = fs::metadata(self.copy().join(path.as_str())).unwrap();
            (path.clone(), found.modified().unwrap())
        });
        times.collect()
    }

    /// Flushes, and connects again at once even if that has just failed.
    async fn flush(&self) -> FlushedCopy {
        let server: ServerName = "devbox".to_owned().try_into().unwrap();
        self.syncs.servers.forget_failure(&server).await.unwrap();
        let names = FlushedSyncs::Named([self.key.name.clone()].into());
        let flushed = self.syncs.flush(names, Default::default(), None).await;
        let mut flushed = flushed.unwrap();
        self.syncs.confirm(&flushed).await;
        flushed.syncs.remove(0).servers.remove(0)
    }

    /// Returns the server's index, over a connection that does not break.
    async fn index(&self) -> Index {
        self.network.cut_after("devbox", &[]);
        let server: ServerName = "devbox".to_owned().try_into().unwrap();
        for _ in 0..3 {
            self.syncs.servers.forget_failure(&server).await.unwrap();
            let primary = self.syncs.primary(&server, Caller::Command);
            let primary = primary.await.unwrap();
            let sync = self.syncs.registered(&self.key).await.unwrap();
            let copy = sync.copy(&self.key.name, &server);
            // No index has the digest of this one, because a file cannot be a directory too.
            let nothing = Index::from([(wire_path("no/such".as_ref()), Entry::Directory)]);
            let compared = primary
                .compare_index(copy, Digest::of(&nothing), FileCheck::None)
                .await;
            // A connection that is about to break can still look open.
            if let Ok(compared) = compared {
                return Index::clone(&compared.index.unwrap());
            }
        }
        panic!("the server does not answer");
    }

    /// Flushes, and checks what must be true whether that succeeds or not. Returns the result, or `None`
    /// when only automatic flushes ran.
    async fn flush_and_check(&mut self, flush: &Flush, cuts: &[u64]) -> Option<FlushedCopy> {
        // No automatic flush runs while we look.
        let turn = self.syncs.turn(&self.key.id).await;
        let patterns = patterns(&self.directory());
        let exact_ours_before = self.index().await;
        let ours_before = folded(exact_ours_before.clone());
        let before = folded(read_tree(&self.copy()));
        let bits_before = bits::on_server(&self.copy());
        let times_before = self.times(&before);
        if !cuts.is_empty() {
            // The next flush needs a new connection, which breaks.
            self.network.cut("devbox").await;
            self.network.cut_after("devbox", cuts);
        }

        // Every state of the client's directory since the flush started, and at least one.
        let mut states = vec![expected(&self.directory())];
        let mut locked = Vec::new();
        // The files on the server that a program changed during the flush.
        let mut disturbed = Vec::new();
        let mut locks = Vec::new();
        drop(turn);
        let results = match flush {
            Flush::Locked {
                paths, is_known, ..
            } => {
                if *is_known {
                    let sync = self.syncs.sync(&self.key).await.unwrap();
                    let scan = self.syncs.scan(&self.key.name, &sync, Reads::Changed);
                    scan.await.unwrap();
                }
                let lock = |path: &PathBuf| Locked::new(&self.directory(), path);
                locks.extend(paths.iter().filter_map(lock));
                let result = self.flush().await;
                locked.extend(locks.iter().map(|lock| lock.path.clone()));
                vec![result]
            }
            Flush::Twice => {
                let (first, second) = tokio::join!(self.flush(), self.flush());
                vec![first, second]
            }
            Flush::Edited(edits) => {
                let (result, edited) = tokio::join!(self.flush(), self.edit(edits));
                states.extend(edited);
                vec![result]
            }
            Flush::Disturbed(disturbances) => {
                let (disturbances, copy) = (disturbances.clone(), self.copy());
                let mut files = self.find_disturbed(&exact_ours_before, &states[0]);
                let done = tokio::task::spawn_blocking(move || {
                    for disturbance in disturbances {
                        for file in &mut files {
                            if disturbance.apply(&copy, &copy.join(file.path.as_str())) {
                                file.done.push(disturbance);
                            }
                        }
                        thread::sleep(Duration::from_micros(300));
                    }
                    files
                });
                let (result, done) = tokio::join!(self.flush(), done);
                disturbed = done.unwrap();
                disturbed.retain(|file| !file.done.is_empty());
                for file in &mut disturbed {
                    file.path = on_disk(&file.path);
                }
                vec![result]
            }
            Flush::Automatic {
                edits,
                interruption,
            } => {
                states.extend(self.edit(edits).await);
                if let Some(time) = *interruption {
                    let waited = tokio::task::spawn_blocking(move || thread::sleep(time));
                    waited.await.unwrap();
                } else {
                    sleep(Duration::from_secs(20)).await;
                }
                Vec::new()
            }
        };
        let _turn = self.syncs.turn(&self.key.id).await;
        // What is in a locked directory was locked before it.
        while locks.pop().is_some() {}
        let exact_ours = self.index().await;
        if results.iter().any(|result| result.up_to_date) && states.len() == 1 {
            assert_eq!(nodes(&exact_ours), states[0]);
            if locked.is_empty() && disturbed.is_empty() {
                let ours = [&exact_ours_before, &exact_ours];
                self.check_bits(ours, &bits_before, (&results, cuts.is_empty()));
            }
        }
        let is_quiet = matches!(
            flush,
            Flush::Automatic {
                interruption: None,
                ..
            }
        );
        // The connection can still be one that breaks.
        if is_quiet && cuts.is_empty() && self.last_error().is_none() {
            assert_eq!(nodes(&exact_ours), expected(&self.directory()));
        }
        let trees = [&before, &folded(read_tree(&self.copy()))];
        self.check_locked(&locked, &states[0], &exact_ours_before, trees, &exact_ours);
        if states.len() == 1 && cuts.is_empty() {
            let is_disturbed =
                |path: &WirePath| disturbed.iter().any(|file| file.path == on_disk(path));
            // What the server had there at the moment of the flush is not known.
            let undisturbed = exact_ours_before
                .iter()
                .filter(|(path, _)| !is_disturbed(path));
            let unseen = self.unseen().await;
            check_restored(&results, &unseen, undisturbed, trees, &states[0], &patterns);
        }
        if states.len() == 1 && disturbed.is_empty() {
            let times = self.times(trees[1]);
            // Another capitalisation is a new file for the server, and one from the base brings its old time.
            let renamed = find_old_spellings(&exact_ours_before, &states);
            for (path, before) in times_before {
                if !renamed.contains_key(&path)
                    && trees[0].get(&path) != trees[1].get(&path)
                    && let Some(now) = times.get(&path)
                {
                    assert!(*now >= before, "{path:?} is another file, and looks older");
                }
            }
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
        // What the client has there now can take the place of a file that is still as Yonder wrote it.
        let forgotten = folded(self.forgotten.clone());
        others.retain(|path, node| {
            let now = copy.get(path);
            let is_replaced = now.is_some_and(|now| now != node) && is_expected(path, now);
            !is_replaced || forgotten.get(path) != Some(node)
        });
        let is_up_to_date = results.iter().any(|result| result.up_to_date);
        for file in &disturbed {
            let path = &file.path;
            others.remove(path);
            let (found, client) = (copy.get(path), states[0].get(path));
            assert!(
                file.can_leave(found, client, is_up_to_date, is_forgotten(path)),
                "{path:?} is {found:?} after {:?}, and the client has {client:?}",
                file.done
            );
        }
        Self::check_others(
            &others,
            &copy,
            &ours,
            &ours_before,
            &is_expected,
            &can_be_forgotten,
            &disturbed,
        );
        let mut in_the_way = others.clone();
        // The server knows only the old spelling, so it takes what someone put there for something that is
        // in the way of the new one. A file of ours is in the way too, as long as nobody can read the new one.
        in_the_way.extend(old_spellings.into_iter().filter_map(|(path, ours)| {
            let found = *copy.get(&path)?;
            let is_locked = locked.iter().any(|lock| covers(lock, &path));
            (found != ours || is_locked).then_some((path, found))
        }));
        for result in &results {
            check_result(result, &in_the_way, &states, &locked, &disturbed, cuts);
        }
        if is_up_to_date {
            self.edited_there.clear();
            let ours = nodes(&ours);
            let paths = states.iter().flat_map(Tree::keys).chain(ours.keys());
            for path in paths {
                let node = ours.get(path);
                assert!(is_expected(path, node), "{path:?} is {node:?} in the index");
                if let Some(node) = node
                    && !disturbed.iter().any(|file| file.path == *path)
                {
                    assert_eq!(copy.get(path), Some(node), "{path:?}");
                }
            }
            // The client cannot know what is in such a directory.
            let is_directory = |path: &&WirePath| states[0].get(path) == Some(&Node::Directory);
            assert_eq!(locked.iter().find(is_directory), None);
        }
        let disturbed = disturbed.into_iter().map(|file| file.path);
        self.edited_there.extend(disturbed);
        results.into_iter().next()
    }

    /// Edits files on the client while other tasks run. Returns the state after each edit.
    async fn edit(&self, edits: &[Edit]) -> Vec<Tree> {
        let (edits, reports) = (edits.to_owned(), self.reports());
        let edited = tokio::task::spawn_blocking(move || {
            let edited = edits.iter().map(|edit| {
                reports.apply(edit);
                let state = expected(&reports.root);
                thread::sleep(Duration::from_micros(300));
                state
            });
            edited.collect::<Vec<_>>()
        });
        edited.await.unwrap()
    }

    /// Returns the error of the last automatic flush.
    fn last_error(&self) -> Option<CliError> {
        let server = "devbox".to_owned().try_into().unwrap();
        let copy = self.syncs.turns.of(&self.key.id).copy(&server);
        let report = copy.automatic.lock().unwrap().report();
        report?.error
    }

    /// Checks that the server becomes equal without a command, except where only a command can help.
    async fn check_automatic(&self) {
        // This reaches the server, which nothing has done since the daemon started again.
        self.index().await;
        sleep(2 * LAST_RETRY).await;
        if let Some(error) = self.last_error() {
            assert_eq!(error.code, "path-blocked", "{error:?}");
            return;
        }
        let ours = nodes(&self.index().await);
        assert_eq!(ours, expected(&self.directory()));
        let copy = folded(read_tree(&self.copy()));
        for (path, node) in folded(ours) {
            let mut edited = self.edited_there.iter();
            assert!(
                copy.get(&path) == Some(&node) || edited.any(|edited| covers(edited, &path)),
                "{path:?} is not {node:?}, and nobody has edited it on the server"
            );
        }
    }

    /// Returns Yonder's large files on the server, and what the client has at their paths.
    fn find_disturbed(&self, ours_before: &Index, expected: &Tree) -> Vec<Disturbed> {
        let (copy, directory) = (self.copy(), self.directory());
        let on_client = folded(expected.clone());
        let files = large_files(&copy).into_iter().filter_map(|place| {
            let found = on_disk(&wire_path(place.strip_prefix(&copy).unwrap()));
            let (path, entry) = ours_before
                .iter()
                .find(|(path, _)| on_disk(path) == found)?;
            let path = path.clone();
            let ours = directory.join(path.as_str());
            // When the flush makes this link on the server, the path leads to another file.
            if has_link_above(&directory, &ours) {
                return None;
            }
            let is_file = matches!(on_client.get(&found), Some(Node::File(_)));
            Some(Disturbed {
                before: fs::read(place).unwrap(),
                wanted: is_file.then(|| fs::read(ours).unwrap()),
                is_removed: is_removed(entry, expected.get(&path)),
                done: Vec::new(),
                path,
            })
        });
        files.collect()
    }

    /// Checks that what is not ours is as before, and that everything has a reason to be there.
    fn check_others(
        others: &Tree,
        copy: &Tree,
        ours: &Index,
        ours_before: &Index,
        is_expected: &impl Fn(&WirePath, Option<&Node>) -> bool,
        can_be_forgotten: &impl Fn(&WirePath) -> bool,
        disturbed: &[Disturbed],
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
                    || can_be_forgotten(path)
                    || has_come_back(disturbed, path),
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

    /// Checks the executable bits after a flush that made both sides equal. `is_named` says whether the
    /// results name everything that the flush undid.
    fn check_bits(
        &self,
        [ours_before, ours]: [&Index; 2],
        before: &BTreeMap<WirePath, bool>,
        (results, is_named): (&[FlushedCopy], bool),
    ) {
        let client = bits::on_client(&self.directory());
        for (path, entry) in ours {
            if let Entry::File { executable, .. } = entry {
                assert_eq!(*executable, client[path], "{path:?}");
            }
        }
        let changes = results.iter().filter_map(|result| result.changes.as_ref());
        let restored: BTreeSet<_> = changes.flat_map(|one| &one.restored.paths).collect();
        for (path, is_executable) in bits::on_server(&self.copy()) {
            // The file system of a server that has bits is also that of the client, which then knows them all.
            let Some(entry) = ours.get(&path) else {
                continue;
            };
            let wanted = entry.executable() == Executable::Yes;
            assert_eq!(is_executable, wanted, "{path:?}");
            // Yonder deletes a file that is in the place of one of its directories.
            let old = ours_before.get(&path);
            let kept = before.get(&path).filter(|_| old != Some(&Entry::Directory));
            let was_changed_there = kept.is_some_and(|kept| {
                old.is_some_and(|old| *kept != (old.executable() == Executable::Yes))
            });
            if is_named && was_changed_there && kept != Some(&wanted) {
                assert!(
                    restored.contains(&path.as_str().to_owned()),
                    "nobody said that the bit of {path:?} was restored"
                );
            }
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

    /// Writes the `.yonderignore`.
    async fn set_patterns(&mut self, patterns: &str) {
        // No automatic flush runs between the look at the index and the new patterns.
        let _turn = self.syncs.turn(&self.key.id).await;
        for (path, entry) in self.index().await {
            self.forgotten.remove(&path);
            if is_left_out(patterns, &path, entry == Entry::Directory) {
                self.forgotten.insert(path, entry.into());
            }
        }
        fs::write(self.directory().join(".yonderignore"), patterns).unwrap();
        let watchers = &self.network.watchers;
        watchers.report_change(".yonderignore", ChangeKind::Modified);
    }

    /// Edits a file on the server.
    fn edit_there(&mut self, edit: &Edit) {
        edit.apply(&self.copy());
        let paths = edit.paths(&self.copy());
        let paths = paths.iter().map(|path| on_disk(&wire_path(path)));
        self.edited_there.extend(paths);
    }

    async fn run(&mut self, phases: &[Phase]) {
        for phase in phases {
            let reports = self.reports();
            for edit in &phase.client {
                if phase.loses_reports {
                    edit.apply(&reports.root);
                    reports.watchers.report(|| Notice::Lost);
                } else {
                    reports.apply(edit);
                }
                sleep(phase.pause).await;
            }
            if let Some(patterns) = phase.patterns {
                self.set_patterns(patterns).await;
            }
            if phase.has_conflicts {
                for edit in &phase.client {
                    let Some(path) = edit.path() else { continue };
                    self.edit_there(&Edit::Write(path.to_owned(), 1, false));
                }
            }
            for edit in &phase.server {
                self.edit_there(edit);
            }
            if let Flush::Edited(_) | Flush::Disturbed(_) = &phase.flush {
                // The flush then compares the versions of both sides while they change.
                self.reports().apply(&Edit::PatchLarge);
            }
            if phase.restarts {
                self.restart().await;
            }
            // The base has much of what the client has now.
            for edit in phase.client.iter().chain(&phase.base) {
                edit.apply(&self.base());
            }
            let base = read_tree(&self.base());
            for (path, node) in &base {
                // Every file there is older than any that a flush sends.
                if let Node::File(_) = node {
                    let file = open(&self.base().join(path.as_str())).unwrap();
                    file.set_modified(next_old_time()).unwrap();
                }
            }
            sleep(phase.wait).await;
            let mut flush = phase.flush.clone();
            if let Flush::Locked {
                paths,
                locks_edited: true,
                ..
            } = &mut flush
            {
                let edited = phase.client.iter().filter_map(Edit::path);
                paths.extend(edited.map(Path::to_owned));
            }
            self.flush_and_check(&flush, &phase.cuts).await;
            assert_eq!(read_tree(&self.base()), base, "the base has changed");
            if !phase.cuts.is_empty() {
                // The connection can still be one that breaks, and with it an answer that names what the
                // next flush overwrites.
                self.index().await;
                self.network.cut("devbox").await;
            }
        }

        self.check_automatic().await;

        // The user moves away what the server names, until nothing is in the way.
        let mut moved = 0;
        loop {
            let quiet = Flush::Locked {
                paths: Vec::new(),
                locks_edited: false,
                is_known: false,
            };
            let result = self.flush_and_check(&quiet, &[]).await.unwrap();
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
        self.restart().await;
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

/// Whether the program can have put a file back at the path or below it, after the flush had deleted it.
fn has_come_back(disturbed: &[Disturbed], path: &WirePath) -> bool {
    let mut returned = disturbed.iter().filter(|file| file.can_come_back());
    returned.any(|file| covers(path, &file.path))
}

/// Checks that the flushes name every edit on the server that they undid. `unseen` has what the next one
/// names.
fn check_restored<'a>(
    results: &[FlushedCopy],
    unseen: &[String],
    ours_before: impl Iterator<Item = (&'a WirePath, &'a Entry)>,
    [before, copy]: [&Tree; 2],
    expected: &Tree,
    patterns: &str,
) {
    let changes = results.iter().filter_map(|result| result.changes.as_ref());
    let restored: BTreeSet<_> = changes
        .flat_map(|changes| &changes.restored.paths)
        .chain(unseen)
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
    disturbed: &[Disturbed],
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
            "path-blocked" if has_come_back(disturbed, &path) => {}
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
            "server-file-changing" => {
                // The flush restores the file twice before it gives up.
                let is_changing = |file: &Disturbed| file.path == path && file.done.len() >= 2;
                assert!(
                    disturbed.iter().any(is_changing),
                    "{failed:?} did not change"
                );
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
        pause: Duration::ZERO,
        loses_reports: false,
        wait: Duration::ZERO,
        flush: Flush::Locked {
            paths: locked,
            locks_edited: false,
            is_known: false,
        },
        cuts: Vec::new(),
        restarts: false,
        base: Vec::new(),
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
    World::new(&[]).await.run(&phases).await;
}

fn phase_with(client: Vec<Edit>, server: Vec<Edit>) -> Phase {
    Phase {
        patterns: None,
        client,
        server,
        has_conflicts: false,
        pause: Duration::ZERO,
        loses_reports: false,
        wait: Duration::ZERO,
        flush: Flush::Twice,
        cuts: Vec::new(),
        restarts: false,
        base: Vec::new(),
    }
}

/// The server keeps the file `A` as long as nobody can read what has its name now, and the file is in the way of the
/// directory. This shows something only on a volume that ignores capitalisation.
#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn an_unreadable_directory_can_be_blocked_by_a_file_with_another_capitalisation() {
    let edit = |edit| phase_with(vec![edit], Vec::new());
    let unreadable = Phase {
        flush: Flush::Locked {
            paths: vec!["a".into()],
            locks_edited: false,
            is_known: false,
        },
        ..edit(Edit::ChangeKind("a".into()))
    };
    let phases = [
        edit(Edit::Write("A".into(), 1, false)),
        unreadable,
        phase_with(Vec::new(), Vec::new()),
    ];
    World::new(&[]).await.run(&phases).await;
}

#[tokio::test(start_paused = true)]
async fn a_file_that_was_left_out_can_be_replaced_when_it_comes_back() {
    for replacement in [
        Edit::Write("b".into(), 1, false),
        Edit::ChangeKind("b".into()),
    ] {
        let left_out = Phase {
            patterns: Some("b\n"),
            ..phase_with(Vec::new(), Vec::new())
        };
        let back = Phase {
            patterns: Some(""),
            ..phase_with(vec![replacement], Vec::new())
        };
        let written = phase_with(vec![Edit::Write("b".into(), 0, false)], Vec::new());
        World::new(&[]).await.run(&[written, left_out, back]).await;
    }
}

mod disturbed {
    use super::*;

    /// Nothing can put a file into the place of a directory.
    #[test]
    fn a_file_cannot_come_back_after_a_flush_that_has_made_a_directory() {
        let file = Disturbed {
            path: "a".to_owned().try_into().unwrap(),
            before: CONTENTS[3].clone(),
            wanted: None,
            is_removed: true,
            done: vec![Disturbance::Replace],
        };
        let replacement = Node::File(ContentId::of(&CONTENTS[4]));
        let can_leave = |is_up_to_date| {
            let client = Some(&Node::Directory);
            file.can_leave(Some(&replacement), client, is_up_to_date, false)
        };
        assert!(!can_leave(true));
        // The flush can fail between the deletion and the directory.
        assert!(can_leave(false));
    }

    /// The flush moves the link into the place of the file, so there is always something.
    #[cfg(has_server)]
    #[tokio::test(start_paused = true)]
    async fn a_file_that_becomes_a_link_cannot_go_missing() {
        let mut world = World::new(&[]).await;
        world
            .run(&[phase_with(
                vec![Edit::Write("a".into(), 3, false)],
                Vec::new(),
            )])
            .await;
        Edit::Link("a".into(), "b").apply(&world.directory());
        let expected = expected(&world.directory());
        let mut found = world.find_disturbed(&world.index().await, &expected);
        let mut file = found.remove(0);
        file.done = vec![Disturbance::Patch];
        let link = expected.get(&file.path);
        assert!(!file.can_leave(None, link, false, false));
        assert!(file.can_leave(link, link, true, false));
    }

    /// The flush deletes the file on the server first, because the index has a directory there.
    #[tokio::test(start_paused = true)]
    async fn a_large_file_in_the_place_of_a_directory_can_be_gone_after_a_lost_connection() {
        let mut world = World::new(&[]).await;
        world
            .run(&[phase_with(
                vec![Edit::CreateDirectory("a".into())],
                Vec::new(),
            )])
            .await;
        for (root, content) in [(world.directory(), 3), (world.copy(), 4)] {
            Edit::Delete("a".into()).apply(&root);
            Edit::Write("a".into(), content, false).apply(&root);
        }
        let flush = Flush::Disturbed(vec![Disturbance::Patch]);
        let result = world.flush_and_check(&flush, &[8000; 10]).await;
        assert!(!result.unwrap().up_to_date);
        assert!(!world.copy().join("a").exists());
        world.run(&[]).await;
    }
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
        runtime.block_on(async { World::new(&phases[0].client).await.run(&phases).await });
        drop(runtime);
        TestDirectory::delete_all();
    }
}
