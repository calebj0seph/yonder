//! Tests that a flush makes the server's copy match the client's directory regardless of prior edits or
//! faults on either side, without losing anything that belongs to someone else. The daemon watches the
//! directory throughout, so automatic flushes run before, between and alongside manual flushes.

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

use super::server;
use crate::{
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
        sync::{FlushedSyncs, NewSync},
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

/// Path components used in tests, kept small so both sides often touch the same paths. Windows treats `a`
/// and `A` as the same name, whereas Linux treats them as two, and no `.yonderignore` pattern in this test
/// matches `a` or `A`.
const NAMES: [&str; 7] = ["a", "a", "b", "b", "c", "c", "A"];

/// Returns whether `path` is `directory` itself or a descendant of it.
fn covers(directory: &WirePath, path: &WirePath) -> bool {
    path.as_str()
        .strip_prefix(directory.as_str())
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// Test file contents. Some share the same length, the large ones share most of their blocks, and the last
/// one repeats its content.
static CONTENTS: LazyLock<Vec<Vec<u8>>> = LazyLock::new(|| {
    let large = (0..20_000)
        .map(|number| format!("line {number}\n"))
        .collect::<String>()
        .into_bytes();
    let mut changed = large.clone();
    changed[100_000] = b'x';
    let insertion = [b"new\n", &*large].concat();
    let repeated = [&*large, &large].concat();

    let small = ["", "one", "two"].map(|content| content.as_bytes().to_vec());
    small
        .into_iter()
        .chain([large, changed, insertion, repeated])
        .collect()
});

/// Minimum size of a test file that both sides compare block by block.
const LARGE: u64 = 100_000;

/// An action a user, build or other program can perform in a directory. Actions that do not match what is
/// currently at the path are ignored.
#[derive(Clone, Debug)]
enum Edit {
    /// Writes one of [`CONTENTS`]. When the flag is true, gives the file an old modification time (unique
    /// for each write) so both sides trust its cached size and modification time.
    Write(PathBuf, usize, bool),

    /// Writes a few bytes into the middle of every large file, as a database does.
    PatchLarge,

    CreateDirectory(PathBuf),

    /// Deletes a directory recursively, or removes whatever non-directory entry is at the path.
    Delete(PathBuf),

    Rename(PathBuf, PathBuf),

    /// Copies a file, including over an existing file.
    Copy(PathBuf, PathBuf),

    /// Swaps the entries at two paths.
    Exchange(PathBuf, PathBuf),

    /// Toggles the capitalisation of a trailing `a` or `A` component.
    ChangeCase(PathBuf),

    /// Replaces a file, link or socket with a directory containing a file, or replaces a directory with a
    /// file.
    ChangeKind(PathBuf),

    /// Creates a symlink, including over an existing file. Does nothing when this build has no server, such
    /// as on Windows, where the server of the tests cannot create symlinks.
    #[cfg_attr(not(has_server), allow(dead_code))]
    Link(PathBuf, &'static str),

    /// Sets the executable bit of the file at this index (wrapping around). Stored in the file system on
    /// Unix, and in git's index on the client only on Windows.
    SetExecutable(usize, bool),

    /// Removes the file at this index (wrapping around) from git's index on a Windows client.
    Untrack(usize),

    /// Creates a socket (or a FIFO on macOS), including over an existing file. Does nothing when this build
    /// has no server, such as on Windows.
    Socket(PathBuf),
}

/// A file of which several versions come from archives one after the other.
#[derive(Clone, Debug)]
struct Unpacked {
    path: PathBuf,
    /// For each version one of [`CONTENTS`], or `None` to delete the file, and whether a flush follows.
    versions: Vec<(Option<usize>, bool)>,
}

#[derive(Clone, Debug)]
struct Phase {
    /// Changes before the others, with a scan and a flush of their own.
    unpacked: Option<Unpacked>,

    /// The new content of `.yonderignore`, if it changes.
    patterns: Option<&'static str>,

    client: Vec<Edit>,

    /// Delay after each client edit, during which an automatic flush may run.
    pause: Duration,

    /// Whether the watcher reports lost events instead of naming the edited paths.
    loses_reports: bool,

    server: Vec<Edit>,

    /// Whether someone on the server also writes to the files the client just edited, as far as
    /// [`Edit::path`] names them.
    has_conflicts: bool,

    /// Delay before the phase's flush, allowing an automatic flush to start at the same moment.
    wait: Duration,

    flush: Flush,

    /// Byte counts sent by the client after which each successive connection breaks.
    cuts: Vec<u64>,

    /// Extra connections that carry the flush too, with the byte count after which each of them breaks.
    extra: Vec<u64>,

    /// Whether the daemon restarts before the flush.
    restarts: bool,

    /// Edits applied to the server's copy of the base after replaying the client's edits on it.
    base: Vec<Edit>,
}

/// What happens during a flush.
#[derive(Clone, Debug)]
enum Flush {
    /// Some paths on the client cannot be read.
    Locked {
        paths: Vec<PathBuf>,
        /// Whether to also lock the files the client just edited, as far as [`Edit::path`] names them.
        locks_edited: bool,
        /// Whether to run a scan before locking so the cache already knows the files.
        is_known: bool,
    },

    /// Two commands flush concurrently.
    Twice,

    /// The user edits files on the client while the flush runs.
    Edited(Vec<Edit>),

    /// Another program on the server applies these disturbances in order to each large file Yonder owns.
    Disturbed(Vec<Disturbance>),

    /// The user edits files on the client and only automatic flushes run, optionally interrupted by a
    /// command taking the sync's turn.
    Automatic {
        edits: Vec<Edit>,

        /// Real-time delay before interrupting the automatic flush, matching the real time the flush's
        /// blocking work takes.
        interruption: Option<Duration>,

        /// Whether a program keeps deleting files for a while, which can hold up other deletions.
        has_removals: bool,
    },
}

/// A flush during which nothing else happens.
const QUIET: Flush = Flush::Locked {
    paths: Vec::new(),
    locks_edited: false,
    is_known: false,
};

/// Returns all files under `root` at or above [`LARGE`], which both sides compare block by block.
fn large_files(root: &Path) -> Vec<PathBuf> {
    let mut large = Vec::new();
    let mut directories = vec![root.to_owned()];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            // `DirEntry::metadata` does not follow symlinks.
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

/// Edits run only when no flush is active, because their intermediate states must not be observed by a
/// concurrent flush.
fn quiet_edit() -> impl Strategy<Value = Edit> {
    prop_oneof![
        10 => edit(),
        2 => path().prop_map(Edit::ChangeKind),
        1 => (path(), path()).prop_map(|(one, other)| Edit::Exchange(one, other)),
    ]
}

fn unpacked() -> impl Strategy<Value = Unpacked> {
    // These two contents have the same length.
    let version = option::weighted(0.7, 1..3_usize);
    (path(), vec((version, any::<bool>()), 2..6))
        .prop_map(|(path, versions)| Unpacked { path, versions })
}

fn phase() -> impl Strategy<Value = Phase> {
    (
        (
            option::weighted(0.5, unpacked()),
            option::weighted(0.3, select(vec!["", "b\n", "/c/b\n", "c/\n", "c/\n"])),
        ),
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
                any::<bool>(),
            )
                .prop_map(|(edits, interruption, has_removals)| Flush::Automatic {
                    edits,
                    interruption,
                    has_removals,
                }),
        ],
        // A flush reconnects a few times before giving up when connections keep breaking.
        prop_oneof![
            2 => Just(Vec::new()),
            1 => vec(0_u64..3000, 1..5),
            1 => vec(0_u64..60_000, 1..5),
        ],
        vec(prop_oneof![Just(u64::MAX), 0_u64..3000], 0..4),
        any::<bool>(),
        vec(quiet_edit(), 0..12),
    )
        .prop_map(
            |(
                (unpacked, patterns),
                (client, pause, loses_reports),
                server,
                has_conflicts,
                wait,
                flush,
                cuts,
                extra,
                restarts,
                base,
            )| Phase {
                unpacked,
                patterns,
                client,
                pause,
                loses_reports,
                server,
                has_conflicts,
                wait,
                flush,
                cuts,
                extra,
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
                    // The file may be open elsewhere, for example in a concurrent flush.
                    let _ = patch(&path, next_number().to_le_bytes());
                }
                return;
            }
            Self::SetExecutable(number, is_executable) => {
                return bits::set(root, *number, Some(*is_executable));
            }
            Self::Untrack(number) => return bits::set(root, *number, None),
        };

        // Following a symlink in the path could edit outside the synced directory.
        if paths.iter().any(|path| has_link_above(root, path)) {
            return;
        }

        let path = &paths[0];
        let found = fs::symlink_metadata(path).ok();

        // Any edit can fail depending on what is currently at the path.
        let _ = match self {
            Self::Write(_, content, is_old) => {
                if found.is_some_and(|found| found.is_symlink()) {
                    return;
                }

                // Write to a temporary file and rename, as most editors do, so the path never holds
                // partial content.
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
                let other_name = match name.as_str() {
                    "a" => "A",
                    "A" => "a",
                    _ => return,
                };

                let other = path.with_file_name(other_name);
                // On a case-sensitive file system such as Linux, the other spelling may already be a
                // separate entry.
                if spelling(&other).as_deref() == other.file_name().and_then(|name| name.to_str()) {
                    return;
                }

                fs::rename(path.with_file_name(name), other)
            }

            Self::ChangeKind(relative) => match found {
                None => return,
                Some(found) if found.is_dir() => {
                    let _ = fs::remove_dir_all(path);
                    return Self::Write(relative.clone(), 3, true).apply(root);
                }
                Some(_) => {
                    let _ = fs::remove_file(path);
                    let _ = fs::create_dir(path);
                    return Self::Write(relative.join("a"), 3, true).apply(root);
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

                // Copy via a temporary file so the destination never holds partial content.
                let new = root.with_file_name("new-copy");
                fs::copy(path, &new).unwrap();
                fs::rename(&new, &paths[1]).or_else(|_| fs::remove_file(new))
            }

            Self::Exchange(..) => {
                let aside = root.with_file_name("aside");
                if fs::rename(path, &aside).is_err() {
                    return;
                }

                // One path may be inside the other, causing the second rename to fail.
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
                // Creating a socket with `mknodat` requires `root` on macOS, so use a FIFO instead.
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
    /// Returns the edit's target path when it names one directly.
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

    /// Returns every path this edit can affect.
    fn paths(&self, root: &Path) -> Vec<PathBuf> {
        match self {
            Self::Rename(from, to) | Self::Exchange(from, to) => vec![from.clone(), to.clone()],
            Self::ChangeCase(path) => vec![path.with_file_name("a"), path.with_file_name("A")],
            Self::ChangeKind(path) => vec![path.clone(), path.join("a")],
            Self::PatchLarge => large_files(root)
                .into_iter()
                .map(|place| place.strip_prefix(root).unwrap().to_owned())
                .collect(),
            // On Windows, executable bits live in git's index, which the directory watcher does not report.
            Self::SetExecutable(number, _) if cfg!(unix) => bits::find(root, *number)
                .map(|file| file.as_str().into())
                .into_iter()
                .collect(),
            edit => edit.path().map(Path::to_owned).into_iter().collect(),
        }
    }
}

/// Wraps [`FakeWatchers`] to apply test edits and report the resulting changes.
#[derive(Clone)]
struct Reports {
    watchers: FakeWatchers,
    root: PathBuf,
}

impl Reports {
    /// Applies `edit` and reports the resulting changes as a watcher would.
    fn apply(&self, edit: &Edit) {
        let find = |path: &PathBuf| fs::symlink_metadata(self.root.join(path)).ok();
        let paths = edit.paths(&self.root);
        let existed_before: Vec<_> = paths.iter().map(|path| find(path).is_some()).collect();

        edit.apply(&self.root);

        for (path, existed) in paths.iter().zip(existed_before) {
            if existed && !matches!(edit, Edit::Write(..)) {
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

/// Returns a distinct number on each call.
fn next_number() -> u64 {
    static COUNT: AtomicU64 = AtomicU64::new(1);
    COUNT.fetch_add(1, Ordering::Relaxed)
}

/// Whether the file system holding the test directories is case-insensitive.
static IGNORES_CASE: LazyLock<bool> = LazyLock::new(|| {
    let directory = TestDirectory::new();
    fs::write(directory.path().join("a"), "").unwrap();
    directory.path().join("A").exists()
});

/// Returns the file name stored in the parent directory for `path`, which may differ in capitalisation on a
/// case-insensitive volume.
fn spelling(path: &Path) -> Option<String> {
    let wanted = path.file_name()?.to_str()?;
    let mut names = fs::read_dir(path.parent()?)
        .ok()?
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok());
    names.find(|name| name == wanted || *IGNORES_CASE && name.eq_ignore_ascii_case(wanted))
}

/// Normalises the paths of `tree` to match how the volume compares them. Because the test server shares the
/// same volume, it can keep an older capitalisation of a directory name.
fn folded<T>(tree: impl IntoIterator<Item = (WirePath, T)>) -> BTreeMap<WirePath, T> {
    tree.into_iter()
        .map(|(path, found)| {
            let path = if *IGNORES_CASE {
                path.as_str().to_lowercase().try_into().unwrap()
            } else {
                path
            };
            (path, found)
        })
        .collect()
}

/// Returns `path` normalised the same way as [`folded`].
fn on_disk(path: &WirePath) -> WirePath {
    folded([(path.clone(), ())]).into_keys().next().unwrap()
}

fn has_link_above(root: &Path, path: &Path) -> bool {
    path.ancestors()
        .skip(1)
        .take_while(|directory| *directory != root)
        .any(|directory| fs::symlink_metadata(directory).is_ok_and(|found| found.is_symlink()))
}

/// A file or directory made unreadable until this guard is dropped.
pub struct Locked {
    path: WirePath,
    #[cfg(unix)]
    place: (PathBuf, fs::Permissions),
    #[cfg(windows)]
    _file: fs::File,
}

impl Locked {
    /// Makes a file or directory unreadable, returning `None` if it cannot be locked.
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

    /// Opens a file with exclusive access (`share_mode(0)`), as some Windows programs do. Directories
    /// cannot be locked this way.
    #[cfg(windows)]
    pub fn new(root: &Path, path: &Path) -> Option<Self> {
        use std::os::windows::fs::OpenOptionsExt;

        let _file = fs::File::options()
            .read(true)
            .share_mode(0)
            .open(root.join(path))
            .ok()?;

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

/// Returns `path` with each component spelled as stored in its parent directory.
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

/// Entry observed at a path on disk or in an index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Node {
    File(ContentId),
    Link(ContentId),
    Directory,
    /// A socket or FIFO.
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
    index
        .iter()
        .map(|(path, entry)| (path.clone(), (*entry).into()))
        .collect()
}

/// Walks `root` directly instead of using `Scan`, since `Scan` itself is under test.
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

/// Returns whether `patterns` excludes `path`, using a simple independent matcher for the test's patterns.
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

/// Returns the tree the server should hold for the current state of `directory`.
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
    /// Paths edited on the server since the last up-to-date flush of the user restored them.
    edited_there: Vec<WirePath>,
    /// Entries Yonder previously wrote that `.yonderignore` excluded at or before the last pattern change.
    forgotten: Tree,
}

impl World {
    /// Creates the sync from a base whose server copy received the same initial `edits` as the client.
    async fn new(edits: &[Edit]) -> Self {
        let network = network(&["devbox"]);
        bits::prepare(&network.path("my-project"));

        let syncs = network.syncs();
        fs::create_dir(network.path("base")).unwrap();
        create(&network, &syncs, "base", &["devbox"]).await.unwrap();

        for edit in edits {
            edit.apply(&network.path("my-project"));
            edit.apply(&network.path("devbox/base"));
        }

        syncs
            .create(NewSync {
                name: name("my-project"),
                directory: network.path("my-project"),
                servers: [server("devbox")].into(),
                is_watched: true,
                keeps_remote: false,
                base: Some(name("base")),
                skipped: None,
            })
            .await
            .unwrap();
        let key = key(&syncs, "my-project").await.unwrap();

        Self {
            network,
            syncs,
            key,
            edited_there: Vec::new(),
            forgotten: Tree::new(),
        }
    }

    async fn restart(&mut self) {
        let turn = self.syncs.turn(&self.key.id).await;
        self.syncs.watches.lock().unwrap().clear();
        drop(turn);

        // Wait for any background task still writing the registry.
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

    /// Returns paths overwritten on the server by flushes that no command has reported yet.
    async fn unseen(&self) -> Vec<String> {
        let sync = self.syncs.registered(&self.key).await.unwrap();
        sync.unseen
            .get(&server("devbox"))
            .map_or_else(Vec::new, |unseen| unseen.list().paths)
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

    /// Returns the modification time of each file in `copy` on the server.
    fn times(&self, copy: &Tree) -> BTreeMap<WirePath, SystemTime> {
        copy.iter()
            .filter(|(_, node)| matches!(node, Node::File(_)))
            .map(|(path, _)| {
                let found = fs::metadata(self.copy().join(path.as_str())).unwrap();
                (path.clone(), found.modified().unwrap())
            })
            .collect()
    }

    /// Runs a manual flush, clearing any prior server failure so it reconnects immediately.
    async fn flush(&self) -> FlushedCopy {
        let server = server("devbox");
        self.syncs.servers.forget_failure(&server).await.unwrap();

        let names = FlushedSyncs::Named([self.key.name.clone()].into());
        let mut flushed = self
            .syncs
            .flush(names, Default::default(), None)
            .await
            .unwrap();

        flushed.syncs.remove(0).servers.remove(0)
    }

    /// Fetches the server's index after clearing the cuts scheduled for new connections.
    async fn index(&self) -> Index {
        self.network.cut_after("devbox", &[]);

        let server = server("devbox");
        for _ in 0..3 {
            self.syncs.servers.forget_failure(&server).await.unwrap();
            let primary = self.syncs.primary(&server, Caller::Command).await.unwrap();

            let sync = self.syncs.registered(&self.key).await.unwrap();
            let copy = sync.copy(&self.key.name, &server);

            // No valid index has this digest, because `no/such` has no parent directory entry `no`.
            let impossible_index = Index::from([(wire_path("no/such".as_ref()), Entry::Directory)]);
            let compared = primary
                .compare_index(copy, Digest::of(&impossible_index), FileCheck::None)
                .await;

            // A connection that is about to break can still look open.
            if let Ok(compared) = compared {
                return Index::clone(&compared.index.unwrap());
            }
        }

        panic!("the server does not answer");
    }

    /// Runs `flush` and checks the invariants that must hold whether it succeeds or fails. Returns the first
    /// flush result, or `None` when only automatic flushes ran.
    async fn flush_and_check(
        &mut self,
        flush: &Flush,
        cuts: &[u64],
        extra: &[u64],
    ) -> Option<FlushedCopy> {
        // Hold the sync's turn so no automatic flush runs while we snapshot both sides.
        let turn = self.syncs.turn(&self.key.id).await;
        let patterns = patterns(&self.directory());
        let exact_ours_before = self.index().await;
        let ours_before = folded(exact_ours_before.clone());
        let before = folded(read_tree(&self.copy()));
        let bits_before = bits::on_server(&self.copy());
        let times_before = self.times(&before);

        if !cuts.is_empty() || !extra.is_empty() {
            // Drop the current connection so the next flush opens a fresh one that hits `cuts` and has the
            // `extra` ones.
            self.network.cut("devbox").await;
            self.network.cut_after("devbox", cuts);
            self.network.join_at_once("devbox", extra);
        }

        // Every expected state of the client's directory since the flush started (always at least one).
        let mut states = vec![expected(&self.directory())];
        let mut locked = Vec::new();
        // Large files on the server that another program modified during the flush.
        let mut disturbed = Vec::new();
        let mut locks = Vec::new();

        drop(turn);
        let results = match flush {
            Flush::Locked {
                paths, is_known, ..
            } => {
                if *is_known {
                    let sync = self.syncs.sync(&self.key).await.unwrap();
                    self.syncs
                        .scan(&self.key.name, &sync, Reads::Changed)
                        .await
                        .unwrap();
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
                let files = self.find_disturbed(&exact_ours_before, &states[0]);
                let disturbing = self.start_disturbing(disturbances.clone(), files);

                let (result, files) = tokio::join!(self.flush(), disturbing);
                disturbed = files.unwrap();
                disturbed.retain(|file| !file.done.is_empty());
                for file in &mut disturbed {
                    file.path = on_disk(&file.path);
                }

                vec![result]
            }

            Flush::Automatic {
                edits,
                interruption,
                has_removals,
            } => {
                states.extend(self.edit(edits).await);
                if *has_removals && interruption.is_none() {
                    let can_go = |(path, entry): &(&WirePath, &Entry)| {
                        path.as_str() != ".yonderignore"
                            && !is_left_out(&patterns, path, **entry == Entry::Directory)
                    };
                    if let Some((path, _)) = exact_ours_before.iter().find(can_go) {
                        states.extend(self.edit(&[Edit::Delete(path.as_str().into())]).await);
                    }
                    for _ in 0..15 {
                        let watchers = &self.network.watchers;
                        watchers.report_change("gone", ChangeKind::Removed);
                        sleep(Duration::from_millis(200)).await;
                    }
                    if cuts.is_empty() && self.last_error().is_none() {
                        self.check_excluded(&patterns).await;
                    }
                }

                if let Some(time) = *interruption {
                    tokio::task::spawn_blocking(move || thread::sleep(time))
                        .await
                        .unwrap();
                } else {
                    sleep(Duration::from_secs(20)).await;
                }

                Vec::new()
            }
        };

        let _turn = self.syncs.turn(&self.key.id).await;
        // Unlock in reverse order: anything inside a locked directory was locked before the directory
        // itself, so the directory must be unlocked first.
        while locks.pop().is_some() {}

        let exact_ours = self.index().await;
        let is_up_to_date = results.iter().any(|result| result.up_to_date);
        if is_up_to_date && states.len() == 1 {
            assert_eq!(nodes(&exact_ours), states[0]);
            if locked.is_empty() && disturbed.is_empty() {
                self.check_bits(
                    &exact_ours_before,
                    &exact_ours,
                    &bits_before,
                    &results,
                    cuts.is_empty(),
                );
            }
        }

        let is_quiet = matches!(
            flush,
            Flush::Automatic {
                interruption: None,
                ..
            }
        );
        // The current connection may still be set to break.
        if is_quiet && cuts.is_empty() && self.last_error().is_none() {
            assert_eq!(nodes(&exact_ours), expected(&self.directory()));
        }

        let trees = [&before, &folded(read_tree(&self.copy()))];
        self.check_locked(&locked, &states[0], &exact_ours_before, trees, &exact_ours);

        if states.len() == 1 && cuts.is_empty() {
            let is_disturbed =
                |path: &WirePath| disturbed.iter().any(|file| file.path == on_disk(path));

            // Skip disturbed paths, since we do not know what the server held when the flush checked them.
            let undisturbed = exact_ours_before
                .iter()
                .filter(|(path, _)| !is_disturbed(path));

            let unseen = self.unseen().await;
            check_restored(&results, &unseen, undisturbed, trees, &states[0], &patterns);
        }

        if states.len() == 1 && disturbed.is_empty() {
            self.check_times(times_before, trees, &exact_ours_before, &states);
        }

        let old_spellings = find_old_spellings(&exact_ours, &states);
        let ours = folded(exact_ours);
        let copy = folded(read_tree(&self.copy()));
        let states: Vec<_> = states.into_iter().map(folded).collect();
        let locked: Vec<_> = folded(locked.into_iter().map(|path| (path, ())))
            .into_keys()
            .collect();

        let is_expected = |path: &WirePath, node: Option<&Node>| {
            states.iter().any(|state| state.get(path) == node)
        };

        // A flush forgets an excluded entry unless the client has an entry at that path that the pattern
        // does not match. During concurrent edits, whether it is forgotten depends on when the scan ran.
        let can_be_forgotten = |path: &WirePath| {
            is_expected(path, None)
                && ours_before
                    .get(path)
                    .is_some_and(|entry| is_left_out(&patterns, path, *entry == Entry::Directory))
        };
        let is_forgotten = |path: &WirePath| {
            can_be_forgotten(path) && states.iter().all(|state| !state.contains_key(path))
        };

        // Entries on the server that the flush must neither modify nor delete.
        let mut others = before.clone();
        others.retain(|path, _| !ours_before.contains_key(path) || is_forgotten(path));

        // When an excluded path comes back into the sync, the flush may replace a forgotten entry that is
        // still unchanged from what Yonder wrote.
        let forgotten = folded(self.forgotten.clone());
        others.retain(|path, node| {
            let now = copy.get(path);
            let is_replaced = now.is_some_and(|now| now != node) && is_expected(path, now);
            !is_replaced || forgotten.get(path) != Some(node)
        });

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
        // The flush keeps a forgotten file that another program modified.
        in_the_way.extend(disturbed.iter().filter_map(|file| {
            let found = *copy.get(&file.path)?;
            is_forgotten(&file.path).then(|| (file.path.clone(), found))
        }));
        // Because the server's index still holds the old capitalisation, it treats an externally modified
        // entry at that path as blocking the new capitalisation.
        in_the_way.extend(old_spellings.into_iter().filter_map(|(path, our_node)| {
            let found = *copy.get(&path)?;
            (found != our_node).then_some((path, found))
        }));

        for result in &results {
            check_result(result, &in_the_way, &states, &locked, &disturbed, cuts);
        }

        if is_up_to_date {
            self.edited_there.clear();

            let our_nodes = nodes(&ours);
            let paths = states.iter().flat_map(Tree::keys).chain(our_nodes.keys());
            for path in paths {
                let node = our_nodes.get(path);
                assert!(is_expected(path, node), "{path:?} is {node:?} in the index");

                if let Some(node) = node
                    && !disturbed.iter().any(|file| file.path == *path)
                {
                    assert_eq!(copy.get(path), Some(node), "{path:?}");
                }
            }

            // A flush cannot be up to date if a directory of the sync was locked, because the client
            // cannot know what is inside it.
            let is_directory = |path: &&WirePath| states[0].get(path) == Some(&Node::Directory);
            assert_eq!(locked.iter().find(is_directory), None);
        }

        self.edited_there
            .extend(disturbed.into_iter().map(|file| file.path));

        results.into_iter().next()
    }

    /// Starts another program on the server that applies `disturbances` in order to each of `files`. Returns
    /// `files` with the disturbances that succeeded.
    fn start_disturbing(
        &self,
        disturbances: Vec<Disturbance>,
        mut files: Vec<Disturbed>,
    ) -> tokio::task::JoinHandle<Vec<Disturbed>> {
        let copy = self.copy();
        tokio::task::spawn_blocking(move || {
            for disturbance in disturbances {
                for file in &mut files {
                    if disturbance.apply(&copy, &copy.join(file.path.as_str())) {
                        file.done.push(disturbance);
                    }
                }
                thread::sleep(Duration::from_micros(300));
            }
            files
        })
    }

    /// Edits files on the client while other tasks run. Returns the state after each edit.
    async fn edit(&self, edits: &[Edit]) -> Vec<Tree> {
        let (edits, reports) = (edits.to_owned(), self.reports());

        let edited = tokio::task::spawn_blocking(move || {
            edits
                .iter()
                .map(|edit| {
                    reports.apply(edit);
                    let state = expected(&reports.root);
                    thread::sleep(Duration::from_micros(300));
                    state
                })
                .collect::<Vec<_>>()
        });
        edited.await.unwrap()
    }

    /// Returns the error of the last automatic flush.
    fn last_error(&self) -> Option<CliError> {
        let server = server("devbox");
        let copy = self.syncs.turns.of(&self.key.id).copy(&server);
        let report = copy.automatic.lock().unwrap().report();
        report?.error
    }

    /// Checks that the server has forgotten each entry that `patterns` exclude, unless it is a directory with
    /// an entry that still has to be deleted.
    async fn check_excluded(&self, patterns: &str) {
        let (ours, expected) = (self.index().await, expected(&self.directory()));
        // A file can take the place of an excluded directory.
        let is_excluded = |path: &WirePath, entry: &Entry| {
            is_left_out(patterns, path, *entry == Entry::Directory) && !expected.contains_key(path)
        };
        for (path, _) in ours.iter().filter(|(path, entry)| is_excluded(path, entry)) {
            let mut inside = ours.iter().filter(|(other, _)| covers(path, other));
            assert!(
                inside.any(|(other, entry)| !is_excluded(other, entry)),
                "{path:?} is excluded, and still belongs to Yonder"
            );
        }
    }

    /// Checks that automatic flushes bring the server up to date, except when a path is blocked and needs
    /// user intervention.
    async fn check_automatic(&self) {
        // Reach the server so automatic flushes are allowed to connect if the daemon just restarted.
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
            let is_edited_there = self.edited_there.iter().any(|edited| covers(edited, &path));
            assert!(
                copy.get(&path) == Some(&node) || is_edited_there,
                "{path:?} is not {node:?}, and nobody has edited it on the server"
            );
        }
    }

    /// Returns Yonder's large files on the server along with the client's expected content at each path.
    fn find_disturbed(&self, ours_before: &Index, expected: &Tree) -> Vec<Disturbed> {
        let (copy, directory) = (self.copy(), self.directory());
        let on_client = folded(expected.clone());

        large_files(&copy)
            .into_iter()
            .filter_map(|place| {
                let path_on_disk = on_disk(&wire_path(place.strip_prefix(&copy).unwrap()));
                let (path, entry) = ours_before
                    .iter()
                    .find(|(path, _)| on_disk(path) == path_on_disk)?;
                let path = path.clone();

                let client_place = directory.join(path.as_str());
                // Skip paths beneath a symlink on the client, since once the flush creates that symlink on
                // the server this path would lead to a different file.
                if has_link_above(&directory, &client_place) {
                    return None;
                }

                let is_file = matches!(on_client.get(&path_on_disk), Some(Node::File(_)));
                Some(Disturbed {
                    before: fs::read(place).unwrap(),
                    wanted: is_file.then(|| fs::read(client_place).unwrap()),
                    is_removed: is_removed(entry, expected.get(&path)),
                    done: Vec::new(),
                    path,
                })
            })
            .collect()
    }

    /// Checks that entries not owned by Yonder are unchanged, and that every entry on the server has a
    /// valid reason to exist.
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
            // One round can adopt an unowned entry that already matches the client, and a later round can
            // then apply a subsequent client edit to it.
            let was_taken_over = is_expected(path, Some(node)) && is_expected(path, now);
            assert!(
                now == Some(node) || was_taken_over,
                "{path:?} is not ours, and changed from {node:?} to {now:?}"
            );

            // Yonder may adopt an unowned path whose content already matches the client.
            let may_be_ours = ours_before.contains_key(path) || is_expected(path, Some(node));
            assert!(
                !ours.contains_key(path) || may_be_ours,
                "{path:?} is not ours, and has a record"
            );
        }

        for (path, node) in copy {
            let holds_others = || {
                copy.keys().any(|other| {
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

    /// Checks that no file that the flush replaced has an older modification time than before.
    fn check_times(
        &self,
        times_before: BTreeMap<WirePath, SystemTime>,
        [before, copy]: [&Tree; 2],
        ours_before: &Index,
        states: &[Tree],
    ) {
        let times = self.times(copy);

        // A change in capitalisation looks like a new file to the server, so copying it from the base can
        // give it the base file's older modification time.
        let renamed = find_old_spellings(ours_before, states);
        for (path, time_before) in times_before {
            if !renamed.contains_key(&path)
                && before.get(&path) != copy.get(&path)
                && let Some(now) = times.get(&path)
            {
                assert!(
                    *now >= time_before,
                    "{path:?} is another file, and looks older"
                );
            }
        }
    }

    /// Checks executable bits after an up-to-date flush. `is_named` is true when `results` must list every
    /// server-side bit change that the flush undid.
    fn check_bits(
        &self,
        ours_before: &Index,
        ours: &Index,
        bits_before: &BTreeMap<WirePath, bool>,
        results: &[FlushedCopy],
        is_named: bool,
    ) {
        let client = bits::on_client(&self.directory());
        for (path, entry) in ours {
            if let Entry::File { executable, .. } = entry {
                assert_eq!(*executable, client[path], "{path:?}");
            }
        }

        let restored: BTreeSet<_> = results
            .iter()
            .filter_map(|result| result.changes.as_ref())
            .flat_map(|changes| &changes.restored.paths)
            .collect();
        for (path, is_executable) in bits::on_server(&self.copy()) {
            // In these tests the server shares the host OS with the client, so whenever the server tracks
            // executable bits, the client knows every file's bit too.
            let Some(entry) = ours.get(&path) else {
                continue;
            };

            let wanted = entry.executable() == Executable::Yes;
            assert_eq!(is_executable, wanted, "{path:?}");

            // Ignore paths that were directories in the index before, because Yonder deletes a file put in
            // a directory's place rather than treating it as a mode change.
            let entry_before = ours_before.get(&path);
            let bit_before = bits_before
                .get(&path)
                .filter(|_| entry_before != Some(&Entry::Directory));
            let was_changed_there = bit_before.is_some_and(|bit| {
                entry_before.is_some_and(|entry| *bit != (entry.executable() == Executable::Yes))
            });

            if is_named && was_changed_there && bit_before != Some(&wanted) {
                assert!(
                    restored.contains(&path.as_str().to_owned()),
                    "nobody said that the bit of {path:?} was restored"
                );
            }
        }
    }

    /// Checks that paths the client could not read still have a record on the server, and that their
    /// content there is the old one or that of the client. A directory whose place such a file has taken
    /// can be gone, because Yonder deletes the directory before it sends the file.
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
            let is_unread = locked
                .iter()
                .any(|lock| covers(lock, path) && !is_known(lock));
            let is_forgotten = is_left_out(&patterns, path, *entry == Entry::Directory)
                && !expected.contains_key(path);
            if !is_unread || is_forgotten {
                continue;
            }

            let is_replaced = locked.iter().any(|lock| {
                covers(lock, path)
                    && ours_before.get(lock) == Some(&Entry::Directory)
                    && matches!(expected.get(lock), Some(Node::File(_)))
            });
            if is_replaced && !ours.contains_key(path) {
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

    /// Records entries that `patterns` will exclude as forgotten, then writes `.yonderignore`.
    async fn set_patterns(&mut self, patterns: &str) {
        // Hold the sync's turn so no automatic flush runs between reading the index and writing the new
        // `.yonderignore`.
        let _turn = self.syncs.turn(&self.key.id).await;

        for (path, entry) in self.index().await {
            self.forgotten.remove(&path);
            if is_left_out(patterns, &path, entry == Entry::Directory) {
                self.forgotten.insert(path, entry.into());
            }
        }

        fs::write(self.directory().join(".yonderignore"), patterns).unwrap();
        self.network
            .watchers
            .report_change(".yonderignore", ChangeKind::Modified);
    }

    /// Applies `edit` to the server's copy and records the affected paths.
    fn edit_there(&mut self, edit: &Edit) {
        edit.apply(&self.copy());
        let paths = edit.paths(&self.copy());
        self.edited_there
            .extend(paths.iter().map(|path| on_disk(&wire_path(path))));
    }

    async fn run(&mut self, phases: &[Phase]) {
        for phase in phases {
            self.run_phase(phase).await;
        }

        self.check_automatic().await;
        self.flush_until_up_to_date().await;

        // Restart to ensure a fresh connection rather than one that might still be set to break.
        self.restart().await;
        let verified = self
            .syncs
            .verify(&self.key.name, Default::default())
            .await
            .unwrap();
        assert_eq!(verified.servers[0].result, VerificationResult::Equal);

        let change_count = self.network.change_count("devbox");
        let again = self.flush().await;
        assert!(again.up_to_date, "{again:?}");
        assert_eq!(again.changes, Some(Default::default()));
        assert_eq!(self.network.change_count("devbox"), change_count);
    }

    /// Writes each version after a scan for a command such as `sync status` has seen the one before.
    async fn unpack(&mut self, Unpacked { path, versions }: &Unpacked) {
        let place = self.directory().join(path);
        let set_modified = |time| {
            // The file is gone after a deletion, and a directory can be in its place.
            if place.symlink_metadata().is_ok_and(|found| found.is_file()) {
                open(&place).unwrap().set_modified(time).unwrap();
            }
        };

        for (version, is_flushed) in versions {
            let sync = self.syncs.sync(&self.key).await.unwrap();
            let scan = self.syncs.scan(&self.key.name, &sync, Reads::Changed);
            scan.await.unwrap();

            if let Some(content) = *version {
                let before = fs::metadata(&place).and_then(|found| found.modified());
                let times =
                    [1, 2].map(|second| SystemTime::UNIX_EPOCH - Duration::from_secs(second));
                // Nobody can notice another content with the same size and time.
                let has_time = before.is_ok_and(|before| before == times[0]);

                let edit = Edit::Write(path.clone(), content, true);
                self.reports().apply(&edit);
                set_modified(times[usize::from(has_time)]);
            } else {
                self.reports().apply(&Edit::Delete(path.clone()));
            }

            if *is_flushed {
                self.flush().await;
            }
        }

        self.flush_and_check(&QUIET, &[], &[]).await;
        // A later phase can move the file to where another one with the same time was.
        set_modified(next_old_time());
    }

    async fn run_phase(&mut self, phase: &Phase) {
        if let Some(unpacked) = &phase.unpacked {
            self.unpack(unpacked).await;
        }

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
            // Patch large files so the flush compares blocks between both sides while they change.
            self.reports().apply(&Edit::PatchLarge);
        }

        if phase.restarts {
            self.restart().await;
        }

        // Replay the client's edits on the base so the base shares many files with the client.
        for edit in phase.client.iter().chain(&phase.base) {
            edit.apply(&self.base());
        }

        let base = read_tree(&self.base());
        for (path, node) in &base {
            // Give every file in the base an old modification time, older than any file a flush sends.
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

        self.flush_and_check(&flush, &phase.cuts, &phase.extra)
            .await;
        assert_eq!(read_tree(&self.base()), base, "the base has changed");

        if !phase.cuts.is_empty() {
            // Close any existing connection that still has a scheduled cut, so it cannot later drop a
            // reply reporting which paths the next flush overwrote.
            self.index().await;
            self.network.cut("devbox").await;
        }
    }

    async fn flush_until_up_to_date(&mut self) {
        // Simulate the user moving away each blocking path the server reports until the flush succeeds.
        let mut moved = 0;
        loop {
            let result = self.flush_and_check(&QUIET, &[], &[]).await.unwrap();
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
    }
}

/// Returns entries that `ours` still holds under a different capitalisation from `states`. Always empty on
/// case-sensitive file systems such as Linux, where a different capitalisation is a distinct path.
fn find_old_spellings(ours: &Index, states: &[Tree]) -> Tree {
    let has_other_spelling = |path: &WirePath| {
        states.iter().any(|state| {
            !state.contains_key(path) && state.keys().any(|other| on_disk(other) == on_disk(path))
        })
    };

    let old_spellings = ours
        .iter()
        .filter(|(path, _)| has_other_spelling(path))
        .map(|(path, entry)| (path.clone(), (*entry).into()));
    folded(old_spellings)
}

/// Returns whether the disturbing program could have recreated a file at or below `path` after the flush
/// deleted it.
fn has_come_back(disturbed: &[Disturbed], path: &WirePath) -> bool {
    disturbed
        .iter()
        .any(|file| file.can_come_back() && covers(path, &file.path))
}

/// Checks that `results` and `unseen` together report every server-side edit that the flushes undid.
/// `unseen` holds restored paths queued for the next flush to report.
fn check_restored<'a>(
    results: &[FlushedCopy],
    unseen: &[String],
    ours_before: impl Iterator<Item = (&'a WirePath, &'a Entry)>,
    [before, copy]: [&Tree; 2],
    expected: &Tree,
    patterns: &str,
) {
    let restored: BTreeSet<_> = results
        .iter()
        .filter_map(|result| result.changes.as_ref())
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

        // A server-side deletion counts as undone only when the flush restores the same kind of entry.
        let wanted = expected.get(path);
        let is_same_kind =
            wanted.is_some_and(|wanted| (*wanted == Node::Directory) == is_directory);
        let is_gone = theirs.is_none() && !(is_same_kind && is_up_to_date);

        // An entry that stayed unchanged, such as a directory holding someone else's files, was not
        // overwritten.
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

/// Checks that a failed flush reports a reason that matches a fault this test injected.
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
        // The root directory is reported as `.`, which is not a valid `WirePath`.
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
                // Someone else's entries inside a directory do not block creating or keeping that directory.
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
                    if first.code != "path-blocked" {
                        return false;
                    }
                    let first_path = first.path.clone().try_into().unwrap();
                    covers(&on_disk(&first_path), &path)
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
                    pair[0]
                        .keys()
                        .chain(pair[1].keys())
                        .filter(|other| is_near(other))
                        .any(|other| pair[0].get(other) != pair[1].get(other))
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

/// Builds the proptest configuration, defaulting to 12 cases unless `PROPTEST_CASES` overrides it.
fn config() -> ProptestConfig {
    let mut config = ProptestConfig::default();
    if std::env::var_os("PROPTEST_CASES").is_none() {
        config.cases = 12;
    }
    config
}

fn phase_with(client: Vec<Edit>, server: Vec<Edit>) -> Phase {
    Phase {
        unpacked: None,
        patterns: None,
        client,
        server,
        has_conflicts: false,
        pause: Duration::ZERO,
        loses_reports: false,
        wait: Duration::ZERO,
        flush: Flush::Twice,
        cuts: Vec::new(),
        extra: Vec::new(),
        restarts: false,
        base: Vec::new(),
    }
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

    /// None of the disturbances can replace a directory with a file.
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
        // The flush can fail after deleting the old file and before creating the directory.
        assert!(can_leave(false));
    }

    /// The flush renames the symlink over the file, so the path is never empty.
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
        let result = world.flush_and_check(&flush, &[8000; 10], &[]).await;
        assert!(!result.unwrap().up_to_date);
        assert!(!world.copy().join("a").exists());

        world.run(&[]).await;
    }
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn a_flush_makes_the_copy_equal_and_keeps_the_files_of_others(
        phases in vec(phase(), 1..6),
        keeps_remote in any::<bool>(),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();

        runtime.block_on(async {
            let mut world = World::new(&phases[0].client).await;
            let started = world.syncs.start(&world.key.name, true, Some(keeps_remote));
            started.await.unwrap();
            world.run(&phases).await;
        });

        drop(runtime);
        TestDirectory::delete_all();
    }
}
