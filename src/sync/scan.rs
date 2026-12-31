//! Scanning a synced directory on the client to build its index.
//!
//! A scan walks the entire directory and compares each file's size and modification time against the
//! [`cache`], reading only files that can have changed.

use std::{
    collections::{HashMap, HashSet},
    fs::{self, File},
    io::{self, Read, Seek},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, mpsc},
    thread,
    time::{Duration, SystemTime},
};

use cap_std::fs::Dir;
use rayon::ThreadPool;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::{
    compare::Absence,
    ignore::{IgnoreFile, IgnoreFileError, Patterns},
    index::{ContentId, Entry, Index},
    path::WirePath,
    source::{self, Link, Opened, Opener, Stat, nanoseconds},
};
pub use cache::forget_in_cache;
use cache::{Cache, Known};
use walk::{ListedEntry, start_threads, visit_all};

mod cache;
mod listing;
mod walk;

#[cfg(test)]
use crate::test_moments::{self, Moment};

#[cfg(test)]
pub mod tests;

/// Coarsest modification-time step among the file systems we expect (that of FAT).
const TIME_RESOLUTION: Duration = Duration::from_secs(2);

/// Reason to leave out a path that changed while the scan read it, and its description for the user.
const CHANGED: (Reason, &str) = (Reason::Changing, "changed while Yonder was reading it");

/// Maximum number of scan attempts before giving up on a changing `.yonderignore` or directory.
const MAX_ATTEMPTS: usize = 3;

/// Maximum length of a symlink's target on Linux, in bytes.
const MAX_TARGET_LENGTH: u64 = 4095;

/// File size threshold in bytes above which a flush sends a file on its own.
pub const MAX_SMALL_FILE: u64 = 64 * 1024;

/// Which files a scan reads from disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reads {
    /// Only files that can have changed since an earlier scan, based on their size and modification time.
    Changed,
    All,
}

/// Number of threads used to walk the directory and read files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Threads {
    /// A single thread, for background scans that nobody is waiting on.
    One,
    /// Several threads, or a single one if the system refuses more.
    Many,
}

/// Snapshot of the files and directories in a synced directory at one moment.
#[derive(Clone)]
pub struct Scan {
    /// Shared because a flush can reuse it as the cached server index when both sides match.
    pub index: Arc<Index>,
    /// Total size of all files in `index`, in bytes.
    pub size: u64,
    /// Metadata of files larger than [`MAX_SMALL_FILE`] at the time they were read.
    pub large: Arc<HashMap<WirePath, Stat>>,
    /// Hashes of the files that contain only a symlink's target. Git on Windows can check out a symlink as such
    /// a file. Empty on other systems.
    pub link_targets: HashSet<ContentId>,
    /// Sorted by path so individual paths can be looked up with binary search.
    pub left_out: Vec<LeftOut>,
    /// `None` when there is no `.yonderignore`.
    pub patterns: Option<Arc<Patterns>>,
    /// The `.yonderignore` snapshot that `patterns` was parsed from.
    pub ignore_file: Option<IgnoreFile>,
}

/// Path that Yonder does not sync even though no `.yonderignore` pattern excludes it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LeftOut {
    /// Invalid Unicode characters are replaced.
    pub path: String,
    pub reason: Reason,
    /// Human-readable description of the reason.
    pub message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Reason {
    /// The file or directory changed while being read.
    Changing,

    /// A socket, a named pipe or a device.
    SpecialFile,

    /// A junction on Windows, or a symlink there whose target means nothing on a server.
    Symlink,

    /// A file or directory that could not be read.
    Unreadable,

    /// Something is mounted at this path. Only a server reports this, `TooDeep` and `TooMany`, about its own
    /// files.
    Mounted,

    TooDeep,

    /// The list of left-out paths was truncated and is incomplete.
    TooMany,

    /// A name that cannot be sent to a server or stored there.
    UnsupportedName,
}

impl Reason {
    /// Returns whether this path can hold a syncable entry that we failed to read.
    pub fn is_unread(self) -> bool {
        match self {
            Self::Changing | Self::Unreadable => true,
            Self::SpecialFile | Self::Symlink | Self::UnsupportedName => false,
            Self::Mounted | Self::TooDeep | Self::TooMany => false,
        }
    }
}

/// Local directory to scan.
#[derive(Clone, Copy)]
pub struct Root<'a> {
    pub handle: &'a Arc<Dir>,
    /// Path used to open `handle`.
    pub path: &'a Path,
}

impl Root<'_> {
    /// Returns a path that refers directly to the open directory handle regardless of what now sits at
    /// `self.path`, because the walk lists directories by path.
    #[cfg(target_os = "linux")]
    fn place(&self) -> PathBuf {
        use std::os::fd::AsRawFd;

        // The trailing `.` resolves the `/proc/self/fd` symlink so the walk sees a directory.
        format!("/proc/self/fd/{}/.", self.handle.as_raw_fd()).into()
    }

    /// Returns `self.path`, because this platform has no path addressing an open directory handle. If
    /// something else replaces `self.path` during the walk, the scan can miss entries or discover unrelated
    /// ones. To stay safe, we read every file through `self.handle`, and a flush re-checks `self.handle`
    /// before deleting an entry or sending a directory.
    #[cfg(not(target_os = "linux"))]
    fn place(&self) -> PathBuf {
        self.path.to_owned()
    }
}

/// Reason a scan failed without producing a result.
#[derive(Debug, thiserror::Error)]
pub enum ScanError {
    #[error(transparent)]
    IgnoreFile(#[from] IgnoreFileError),
    #[error(transparent)]
    Root(io::Error),
    /// `.yonderignore` previously existed and is now missing, without confirmation to continue without it.
    #[error("`.yonderignore` is gone")]
    IgnoreFileGone,
    /// Failed to record that `.yonderignore` exists.
    #[error(transparent)]
    NotNoted(io::Error),
    /// The scan was cancelled because no caller is waiting for it any more.
    #[error("the scan was stopped")]
    Stopped,
}

/// Result sent by the walk for a single path.
enum Found {
    File {
        path: WirePath,
        known: Known,
    },

    /// Contents are reported separately. If listing the directory fails, a [`LeftOut`](Self::LeftOut)
    /// follows.
    Directory(WirePath),

    LeftOut(LeftOut),

    /// The root directory itself could not be read.
    Failed(io::Error),
}

impl Scan {
    /// Scans `root`, using and updating the scan cache at `cache`. Stops early if `stop` is cancelled.
    /// `read_ignore_file` reads the current `.yonderignore` or aborts the scan with an error. Through
    /// `openers`, the caller can close the directories of idle threads while the scan runs.
    pub fn run(
        root: Root<'_>,
        cache: &Path,
        reads: Reads,
        threads: Threads,
        stop: &CancellationToken,
        openers: &Openers,
        read_ignore_file: impl Fn() -> Result<Option<IgnoreFile>, ScanError>,
    ) -> Result<Self, ScanError> {
        Self::with_stable_patterns(read_ignore_file, |ignore_file| {
            let scan =
                Self::with_patterns(root, cache, ignore_file, reads, threads, stop, openers)?;
            #[cfg(test)]
            test_moments::reach(root.path, Moment::Between);
            Ok(scan)
        })
    }

    fn with_patterns(
        root: Root<'_>,
        cache: &Path,
        ignore_file: Option<IgnoreFile>,
        reads: Reads,
        threads: Threads,
        stop: &CancellationToken,
        openers: &Openers,
    ) -> Result<Self, ScanError> {
        let patterns = ignore_file
            .as_ref()
            .map(|file| Patterns::parse(&file.content))
            .transpose()?;

        let walk = Walk {
            root: &root.place(),
            directory: root,
            patterns: patterns.as_ref(),
            reads,
            threads,
            stop,
            openers,
        };
        let files = walk.repeat_until_complete(cache)?;

        Ok(Self {
            index: Arc::new(files.index),
            size: files.size,
            large: Arc::new(files.large),
            link_targets: files.link_targets,
            left_out: files.left_out,
            patterns: patterns.map(Arc::new),
            ignore_file,
        })
    }

    /// Repeats `scan` until `.yonderignore` compares equal before and after it. Otherwise the resulting index
    /// could include a file that no version of `.yonderignore` allowed while that file existed.
    fn with_stable_patterns(
        read_ignore_file: impl Fn() -> Result<Option<IgnoreFile>, ScanError>,
        mut scan: impl FnMut(Option<IgnoreFile>) -> Result<Self, ScanError>,
    ) -> Result<Self, ScanError> {
        let mut before = read_ignore_file()?;
        for _ in 0..MAX_ATTEMPTS {
            let scan = scan(before.clone())?;
            let after = read_ignore_file()?;
            if after == before {
                return Ok(scan);
            }

            before = after;
        }

        Err(IgnoreFileError::Changing.into())
    }

    /// Returns whether the scan left out `path` or `.yonderignore` excludes it, assuming its parent
    /// directories are included.
    pub fn leaves_out(&self, path: &WirePath, is_directory: bool) -> bool {
        let is_left_out = self
            .left_out
            .binary_search_by(|one| one.path.as_str().cmp(path.as_str()))
            .is_ok();
        is_left_out
            || self.patterns.as_ref().is_some_and(|patterns| {
                patterns.leaves_out_entry(path.as_str().as_ref(), is_directory)
            })
    }

    /// Returns why `path` is missing from this scan's index, given the `entry` the server has at `path`.
    pub fn absence(&self, path: &WirePath, entry: &Entry) -> Absence {
        let is_directory = *entry == Entry::Directory;
        for part in path.with_parents() {
            let found = self
                .left_out
                .binary_search_by(|one| one.path.as_str().cmp(part));
            // Check unread paths before patterns: a path only enters `left_out` when no pattern excludes
            // what the client has there now, whereas a directory-only pattern can still match when the
            // server has a directory and the client has a file or symlink.
            if found.is_ok_and(|index| self.left_out[index].reason.is_unread()) {
                return Absence::Unread;
            }

            let is_part_directory = is_directory || part.len() < path.as_str().len();
            let is_excluded = self.patterns.as_ref().is_some_and(|patterns| {
                patterns.leaves_out_entry(part.as_ref(), is_part_directory)
            });
            if is_excluded {
                return Absence::LeftOut;
            }
        }

        Absence::Gone
    }
}

/// Results of a single pass over the directory.
struct Files {
    index: Index,
    size: u64,
    large: HashMap<WirePath, Stat>,
    link_targets: HashSet<ContentId>,
    left_out: Vec<LeftOut>,
    /// Directories that can contain entries missed by the pass, with an empty string for the root.
    incomplete: Vec<String>,
}

struct Walk<'a> {
    directory: Root<'a>,
    /// Path returned by [`Root::place`].
    root: &'a Path,
    patterns: Option<&'a Patterns>,
    reads: Reads,
    threads: Threads,
    stop: &'a CancellationToken,
    openers: &'a Openers,
}

impl Walk<'_> {
    fn repeat_until_complete(&self, cache: &Path) -> Result<Files, ScanError> {
        let mut attempt = 1;
        loop {
            let mut files = self.find_all(cache)?;
            if files.incomplete.is_empty() {
                return Ok(files);
            }

            if attempt == MAX_ATTEMPTS {
                let left_out = files.incomplete.drain(..).map(|path| LeftOut {
                    path: if path.is_empty() {
                        ".".to_owned()
                    } else {
                        path
                    },
                    reason: Reason::Changing,
                    message: "files in this directory kept changing during the scan".to_owned(),
                });
                files.left_out.extend(left_out);
                files.left_out.sort();
                return Ok(files);
            }

            attempt += 1;
        }
    }

    fn find_all(&self, cache: &Path) -> Result<Files, ScanError> {
        let started = SystemTime::now();
        let cache = Cache::open(cache);
        let mut directories = vec![String::new()];

        let mut known_files = Vec::new();
        let mut left_out = Vec::new();
        let mut index = Index::new();
        for found in self.start(&cache) {
            match found {
                Found::File { path, known } => known_files.push((path, known)),
                Found::Directory(path) => {
                    directories.push(path.as_str().to_owned());
                    index.insert(path, Entry::Directory);
                }
                Found::LeftOut(one) => left_out.push(one),
                Found::Failed(error) => return Err(ScanError::Root(error)),
            }
        }

        if self.stop.is_cancelled() {
            return Err(ScanError::Stopped);
        }

        left_out.sort();
        known_files.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));

        let size = known_files.iter().map(|(_, known)| known.stat.size).sum();
        let large = known_files
            .iter()
            .filter(|(_, known)| known.stat.size > MAX_SMALL_FILE)
            .map(|(path, known)| (path.clone(), known.stat))
            .collect();
        let link_targets = known_files
            .iter()
            .filter_map(|(_, known)| match known.entry {
                Entry::File { content, .. } if known.is_link_target => Some(content),
                _ => None,
            })
            .collect();

        // A file modified within `TIME_RESOLUTION` of `started` could still be edited again within the same
        // timestamp step, so omit it from the cache and re-read it on the next scan.
        let settled = nanoseconds(started - TIME_RESOLUTION);
        cache.save(
            known_files
                .iter()
                .filter(|(_, known)| known.stat.modified < settled),
        );

        index.extend(
            known_files
                .into_iter()
                .map(|(path, known)| (path, known.entry)),
        );
        let mut files = Files {
            index,
            size,
            large,
            link_targets,
            left_out,
            incomplete: Vec::new(),
        };
        files.incomplete = self.find_incomplete(directories, started, &files);
        Ok(files)
    }

    /// Returns directories where the walk missed a syncable entry.
    ///
    /// Because the walk listed every directory after `started`, any directory unchanged since then is
    /// already complete. We re-list the remaining directories until a listing is complete or reveals a missed
    /// entry. If a directory never settles, for example because a build keeps creating ignored files in it,
    /// several consecutive listings must all show nothing missing before we accept it.
    fn find_incomplete(
        &self,
        mut directories: Vec<String>,
        started: SystemTime,
        files: &Files,
    ) -> Vec<String> {
        const MAX_LISTS: usize = 5;

        let mut incomplete = Vec::new();
        let started = nanoseconds(started - listing::TIME_STEP);
        let place = |directory: &String| self.root.join(directory);

        directories.retain(|directory| {
            // Ignore errors: a vanished directory is no longer synced, and an unreadable one was already
            // reported by the walk.
            listing::changed(&place(directory)).is_ok_and(|changed| changed >= started)
        });

        for list in 0..MAX_LISTS {
            if directories.is_empty() {
                break;
            }
            if list > 0 {
                thread::sleep(listing::TIME_STEP);
            }

            directories.retain(|directory| {
                let Ok(listing) = listing::list(&place(directory)) else {
                    return false;
                };

                let has_missed_entry = listing
                    .names
                    .iter()
                    .any(|name| self.is_missed(&Path::new(directory).join(name), files));
                if has_missed_entry {
                    incomplete.push(directory.clone());
                    return false;
                }

                !listing.is_complete
            });
        }

        incomplete
    }

    /// Returns whether an entry exists at `path` that the walk should have recorded but missed.
    fn is_missed(&self, path: &Path, files: &Files) -> bool {
        let text = wire_text(path);
        let is_left_out = files
            .left_out
            .binary_search_by(|one| one.path.cmp(&text))
            .is_ok();
        if is_left_out || WirePath::try_from(text).is_ok_and(|path| files.index.contains_key(&path))
        {
            return false;
        }

        fs::symlink_metadata(self.root.join(path)).is_ok_and(|found| {
            self.patterns
                .is_none_or(|patterns| !patterns.leaves_out_entry(path, found.is_dir()))
        })
    }

    /// Walks the directory using [`Threads`], also hashing files that can have changed.
    fn start(&self, cache: &Cache) -> mpsc::Receiver<Found> {
        let (sender, receiver) = mpsc::channel();

        let pool = match self.threads {
            Threads::One => None,
            Threads::Many => start_threads(),
        };
        let thread_count = pool.as_ref().map_or(1, ThreadPool::current_num_threads);
        let openers: Vec<_> = (0..thread_count)
            .map(|_| Arc::new(Mutex::new(Opener::new(self.directory.handle))))
            .collect();
        *self.openers.0.lock().unwrap() = openers.clone();

        // Returns the entries of `entry` if it is a directory to sync.
        let visit_and_list = |entry: ListedEntry, thread: usize| {
            if self.stop.is_cancelled() {
                return Vec::new();
            }

            let found = self.visit(&entry, cache, &mut openers[thread].lock().unwrap());
            let is_entered = matches!(found, Some(Found::Directory(_)));
            if let Some(found) = found {
                sender.send(found).expect("the receiver outlives the walk");
            }

            if is_entered {
                self.list(&entry.path, &sender)
            } else {
                Vec::new()
            }
        };

        let entries = self.list(self.root, &sender);
        visit_all(pool.as_ref(), entries, visit_and_list);

        // On Windows, nobody could rename the directories that stay open.
        self.openers.0.lock().unwrap().clear();

        receiver
    }

    /// Lists `directory` without the entries that `.yonderignore` excludes, sending a [`Found`] for each error.
    fn list(&self, directory: &Path, sender: &mpsc::Sender<Found>) -> Vec<ListedEntry> {
        let send_error = |path: &Path, error: io::Error| {
            if let Some(found) = describe_error(self.root, path, error) {
                sender.send(found).expect("the receiver outlives the walk");
            }
        };

        let mut listed = Vec::new();
        let mut list = || -> io::Result<()> {
            for entry in fs::read_dir(directory)? {
                if self.stop.is_cancelled() {
                    break;
                }

                let entry = entry?;
                match ListedEntry::new(&entry) {
                    // Handing an excluded entry to another thread would take longer than this check.
                    Ok(entry) if self.is_excluded(&entry) => {}
                    Ok(entry) => listed.push(entry),
                    Err(error) => send_error(&entry.path(), error),
                }
            }
            Ok(())
        };

        if let Err(error) = list() {
            send_error(directory, error);
        }
        listed
    }

    fn is_excluded(&self, entry: &ListedEntry) -> bool {
        let path = relative(self.root, &entry.path);
        self.patterns
            .is_some_and(|patterns| patterns.leaves_out_entry(path, entry.kind.is_dir()))
    }

    /// Inspects a directory entry, returning `None` if it disappeared in the meantime.
    fn visit(&self, entry: &ListedEntry, cache: &Cache, opener: &mut Opener) -> Option<Found> {
        #[cfg(test)]
        test_moments::reach(self.directory.path, Moment::Between);

        let relative = relative(self.root, &entry.path);
        let text = wire_text(relative);
        let kind = entry.kind;

        let left_out = |reason, message: &str| {
            Some(Found::LeftOut(LeftOut {
                path: text.clone(),
                reason,
                message: message.to_owned(),
            }))
        };

        if relative.to_str().is_none() {
            return left_out(Reason::UnsupportedName, "the name is not valid Unicode");
        }

        let path = match WirePath::try_from(text.clone()) {
            Ok(path) => path,
            Err(error) => return left_out(Reason::UnsupportedName, &error.to_string()),
        };

        if kind.is_dir() {
            return Some(Found::Directory(path));
        }

        if !kind.is_file() && !kind.is_symlink() {
            let message = "a socket, named pipe or device";
            return left_out(Reason::SpecialFile, message);
        }

        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            Err(error) => return describe_error(self.root, &entry.path, error),
        };

        let known = Stat::of(&metadata).and_then(|stat| {
            let cached = match self.reads {
                Reads::Changed => cache
                    .get(&path, stat, kind.is_symlink())
                    .map(|known| known.with_executable(source::executable(&metadata))),
                Reads::All => None,
            };
            match cached {
                Some(known) => Ok(Ok(known)),
                None => self.read(opener, &path, kind.is_symlink()),
            }
        });

        match known {
            Ok(Ok(known)) => Some(Found::File { path, known }),
            Ok(Err((reason, message))) => left_out(reason, message),
            Err(error) if source::is_gone(&error) => None,
            Err(error) => left_out(Reason::Unreadable, &error.to_string()),
        }
    }

    /// Reads and hashes a file or symlink. Returns the reason to leave it out if a symlink's target means
    /// nothing on a server, a change is detected while reading, or another kind of entry is now there. A
    /// file that only grows is accepted at its initial size if that prefix is unchanged.
    ///
    /// The returned size and modification time come from reading the entry rather than the directory
    /// listing, because another entry can have replaced it by now. The next scan will then see the
    /// difference and read the entry again.
    fn read(
        &self,
        opener: &mut Opener,
        path: &WirePath,
        is_symlink: bool,
    ) -> io::Result<Result<Known, (Reason, &'static str)>> {
        if is_symlink {
            return Ok(match opener.read_link(path)? {
                Link::Target(target, stat) => {
                    let entry = Entry::Symlink(ContentId::of(&target));
                    Ok(Known {
                        stat,
                        entry,
                        is_link_target: false,
                    })
                }
                Link::Changing => Err(CHANGED),
                Link::Unusable(message) => Err((Reason::Symlink, message)),
            });
        }

        let (file, stat) = match opener.open(path)? {
            Opened::File(file, stat) => (file, stat),
            Opened::Gone => return Err(io::ErrorKind::NotFound.into()),
            Opened::OtherKind => return Ok(Err(CHANGED)),
        };

        let mut file = Stoppable {
            file,
            stop: self.stop,
        };
        let content = file.hash_start(stat.size)?;
        #[cfg(test)]
        test_moments::reach(self.directory.path, Moment::FileRead);

        let metadata = file.file.metadata()?;
        let is_same_again = || {
            file.file.rewind()?;
            Ok(file.hash_start(stat.size)? == content)
        };
        let is_steady = stat.is_steady(Stat::of(&metadata)?, is_same_again)?;

        let known = content
            .filter(|_| is_steady)
            .map(|(content, is_link_target)| Known {
                stat,
                entry: Entry::File {
                    content,
                    executable: source::executable(&metadata),
                },
                is_link_target,
            });
        Ok(known.ok_or(CHANGED))
    }
}

/// The openers of a scan's threads.
#[derive(Default)]
pub struct Openers(Mutex<Vec<Arc<Mutex<Opener>>>>);

impl Openers {
    /// Closes the directories that idle threads of the scan keep open.
    ///
    /// A thread without work waits for the end of the walk, which can take minutes while another thread reads
    /// large files. On Windows, any open directory handle prevents renaming its ancestor directories.
    pub fn close_idle(&self) {
        for opener in &*self.0.lock().unwrap() {
            // A thread holds the lock of its opener while it visits an entry.
            if let Ok(mut opener) = opener.try_lock() {
                opener.close();
            }
        }
    }
}

/// File reader wrapper that fails with an error once `stop` is cancelled.
struct Stoppable<'a> {
    file: File,
    stop: &'a CancellationToken,
}

impl Stoppable<'_> {
    /// Hashes the next `size` bytes, and returns the hash and whether they are a symlink's target (always
    /// `false` except on Windows). Returns `None` if EOF is reached before `size` bytes.
    fn hash_start(&mut self, size: u64) -> io::Result<Option<(ContentId, bool)>> {
        // Empty if the content is too long for a target, or if nobody asks for it.
        let mut possible_target = Vec::new();
        if cfg!(windows) && size <= MAX_TARGET_LENGTH {
            possible_target.reserve_exact(size as usize);
            self.by_ref().take(size).read_to_end(&mut possible_target)?;
        }
        let length = possible_target.len() as u64;

        let mut hasher = blake3::Hasher::new();
        hasher.update(&possible_target);
        hasher.update_reader(self.take(size - length))?;
        let is_complete = hasher.count() == size;
        // A file that grows between the two reads can have more content than `possible_target`.
        let is_link_target = length == size && source::is_link_target(&possible_target);
        Ok(is_complete.then(|| (ContentId(hasher.finalize().into()), is_link_target)))
    }
}

impl Read for Stoppable<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.stop.is_cancelled() {
            return Err(io::Error::other("the scan was stopped"));
        }

        self.file.read(buffer)
    }
}

/// Converts an error at `path` into a [`Found`] item, returning `None` if a path below `root` disappeared in the
/// meantime.
fn describe_error(root: &Path, path: &Path, error: io::Error) -> Option<Found> {
    if path == root {
        return Some(Found::Failed(error));
    }

    if source::is_not_found(&error) {
        return None;
    }

    Some(Found::LeftOut(LeftOut {
        path: wire_text(relative(root, path)),
        reason: Reason::Unreadable,
        message: error.to_string(),
    }))
}

fn relative<'a>(root: &Path, path: &'a Path) -> &'a Path {
    path.strip_prefix(root).expect("the walk stays in the root")
}

/// Formats a relative path with `/` separators as sent to a server.
fn wire_text(path: &Path) -> String {
    let text = path.to_string_lossy();
    if cfg!(windows) {
        text.replace('\\', "/")
    } else {
        text.into_owned()
    }
}
