//! Scanning a synced directory on the client to build its index.
//!
//! A scan has three steps:
//!
//! 1. It lists every directory. A file keeps its content from the [`cache`] if it still has the same size and
//!    modification time.
//! 2. It reads all other files, and the largest ones last, one at a time with all threads. The cache does not
//!    get a file so new that a later edit might not change its modification time, so the next scan reads it
//!    again.
//! 3. It lists each directory again that can have changed since step 1, because the first listing can have
//!    [missed] an entry. If it has, the scan starts over.
//!
//! After [`MAX_ATTEMPTS`], the scan reports a directory that keeps changing as
//! [`Changing`](Reason::Changing). A flush then sends what the scan has found, and deletes nothing there that
//! still exists, but it fails because the directory might not be up to date.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    fs::File,
    io::{self, Read, Seek},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, SystemTime},
};

use cap_std::fs::Dir;
use rayon::ThreadPool;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::{
    blocks::{MIN_COMPARED, MIN_PARALLEL_SIZE, recent::SyncLists},
    compare::Absence,
    ignore::{IgnoreFile, IgnoreFileError, Patterns},
    index::{ContentId, Entry, Index},
    path::WirePath,
    source::{self, Kind, Link, Opened, Opener, Stat, nanoseconds},
};
use crate::threads::{ThreadTurn, map_all, start_threads};
pub use cache::forget_in_cache;
use cache::{Cache, CachedFile, Known};
use walk::{UnreadFile, Visited, checked_path, join};

mod cache;
mod directory;
mod missed;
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
pub const MAX_SMALL_FILE: u64 = if cfg!(test) { 64 } else { 512 } * 1024;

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

/// What earlier scans have found out about files.
#[derive(Clone, Copy)]
pub struct Caches<'a> {
    /// Path of the scan [`cache`].
    pub files: &'a Path,
    pub recent_lists: &'a SyncLists,
}

/// Snapshot of the files and directories in a synced directory at one moment.
#[derive(Clone)]
pub struct Scan {
    /// When the scan started, in nanoseconds since 1970.
    pub started: i128,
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
    /// `self.path`, for operations that take a path.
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
    /// The scan cache at this path can be out of date, and could not be deleted.
    #[error("could not delete `{}`: {_1}", _0.display())]
    CacheStays(PathBuf, io::Error),
    /// The scan was cancelled because no caller is waiting for it any more.
    #[error("the scan was stopped")]
    Stopped,
}

impl Scan {
    /// Scans `root`, using and updating `caches`. Stops early if `stop` is cancelled.
    /// `read_ignore_file` reads the current `.yonderignore` or aborts the scan with an error. Through
    /// `openers`, the caller can close the directories of idle threads while the scan runs.
    pub fn run(
        root: Root<'_>,
        caches: Caches<'_>,
        reads: Reads,
        threads: Threads,
        stop: &CancellationToken,
        openers: &Openers,
        read_ignore_file: impl Fn() -> Result<Option<IgnoreFile>, ScanError>,
    ) -> Result<Self, ScanError> {
        Self::with_stable_patterns(read_ignore_file, |ignore_file| {
            let scan =
                Self::with_patterns(root, caches, ignore_file, reads, threads, stop, openers)?;
            #[cfg(test)]
            test_moments::reach(root.path, Moment::Between);
            Ok(scan)
        })
    }

    fn with_patterns(
        root: Root<'_>,
        caches: Caches<'_>,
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

        let started = nanoseconds(SystemTime::now());
        let walk = Walk {
            root,
            place: &root.place(),
            patterns: patterns.as_ref(),
            reads,
            threads,
            stop,
            openers,
            recent_lists: caches.recent_lists,
        };
        let files = walk.repeat_until_complete(caches.files)?;

        Ok(Self {
            started,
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
        find_left_out(&self.left_out, path.as_str()).is_some()
            || self.patterns.as_ref().is_some_and(|patterns| {
                patterns.leaves_out_entry(path.as_str().as_ref(), is_directory)
            })
    }

    /// Returns why `path` is missing from this scan's index, given the `entry` the server has at `path`.
    pub fn absence(&self, path: &WirePath, entry: &Entry) -> Absence {
        let is_directory = *entry == Entry::Directory;
        for part in path.with_parents() {
            // Check unread paths before patterns: a path only enters `left_out` when no pattern excludes
            // what the client has there now, whereas a directory-only pattern can still match when the
            // server has a directory and the client has a file or symlink.
            if find_left_out(&self.left_out, part).is_some_and(|one| one.reason.is_unread()) {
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

/// Returns what the sorted `left_out` says about `path`. Skips entries that no server can have because of
/// their names, which can look like `path` in the list without being the same.
fn find_left_out<'a>(left_out: &'a [LeftOut], path: &str) -> Option<&'a LeftOut> {
    let start = left_out.partition_point(|one| one.path.as_str() < path);
    let mut same = left_out[start..].iter().take_while(|one| one.path == path);
    same.find(|one| one.reason != Reason::UnsupportedName)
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

impl Files {
    /// Moves the lists of what was left out from `directories`.
    fn new(directories: &mut [Visited<'_>]) -> Self {
        let mut size = 0;
        let mut large = HashMap::new();
        let mut link_targets = HashSet::new();
        let mut left_out = Vec::new();

        let mut entries = Vec::new();
        for directory in directories {
            left_out.append(&mut directory.left_out);
            if !directory.path.is_empty() {
                entries.push((checked_path(directory.path.clone()), Entry::Directory));
            }

            for file in &directory.files {
                let path = checked_path(join(&directory.path, &file.name));
                let Known {
                    stat,
                    entry,
                    is_link_target,
                } = file.known;

                size += stat.size;
                if stat.size > MAX_SMALL_FILE {
                    large.insert(path.clone(), stat);
                }
                if is_link_target && let Entry::File { content, .. } = entry {
                    link_targets.insert(content);
                }
                entries.push((path, entry));
            }
        }

        left_out.sort();
        Self {
            index: entries.into_iter().collect(),
            size,
            large,
            link_targets,
            left_out,
            incomplete: Vec::new(),
        }
    }
}

struct Walk<'a> {
    root: Root<'a>,
    /// Path returned by [`Root::place`].
    place: &'a Path,
    patterns: Option<&'a Patterns>,
    reads: Reads,
    threads: Threads,
    stop: &'a CancellationToken,
    openers: &'a Openers,
    recent_lists: &'a SyncLists,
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
        let cache = Cache::open(cache)?;
        let pool = match self.threads {
            Threads::One => None,
            Threads::Many => start_threads(),
        };

        let mut directories = self
            .visit_directories(pool.as_ref(), &cache)
            .map_err(ScanError::Root)?;
        #[cfg(test)]
        test_moments::reach(self.root.path, Moment::Listed);
        self.read_files(pool.as_ref(), &mut directories);
        if self.stop.is_cancelled() {
            return Err(ScanError::Stopped);
        }

        for directory in &mut directories {
            directory.files.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        }
        // Making the index takes half as long if most entries are in order.
        directories.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        let is_settled = |file: &&CachedFile| {
            // An edit within the same timestamp step would not change the modification time.
            file.known.stat.modified < nanoseconds(started - TIME_RESOLUTION)
        };
        let to_save: Vec<_> = directories
            .iter()
            .map(|directory| {
                let files = directory.files.iter().map(Cow::as_ref);
                (&*directory.path, files.filter(is_settled).collect())
            })
            .collect();
        cache.save(&to_save)?;

        let mut files = Files::new(&mut directories);
        let listed = directories
            .iter()
            .map(|directory| (&*directory.path, directory.status))
            .collect();
        files.incomplete = self.find_incomplete(pool.as_ref(), listed, started, &files);
        Ok(files)
    }

    /// Returns those of the `listed` directories where the walk missed a syncable entry.
    ///
    /// A directory that has not changed since `started` is complete, because the walk listed it after that.
    /// We list the others again until a listing is complete or reveals a missed entry. If a directory never
    /// settles, for example because a build keeps creating ignored files in it, several consecutive listings
    /// must all show nothing missing before we accept it.
    fn find_incomplete(
        &self,
        pool: Option<&ThreadPool>,
        listed: Vec<(&str, Option<missed::Status>)>,
        started: SystemTime,
        files: &Files,
    ) -> Vec<String> {
        const MAX_LISTS: usize = 5;

        let mut incomplete = Vec::new();
        let place = |directory: &str| self.place.join(directory);

        let changed: Vec<_> = map_all(pool, listed, |(directory, status), _| {
            // Ignore errors: a vanished directory is no longer synced, and an unreadable one was already
            // reported by the walk.
            let now = missed::Status::of(&place(directory)).ok()?;
            let can_have_changed =
                status.is_none_or(|status| status.can_have_changed(now, started));
            can_have_changed.then_some(directory)
        });
        let mut directories: Vec<_> = changed.into_iter().flatten().collect();

        for list in 0..MAX_LISTS {
            if directories.is_empty() {
                break;
            }
            if list > 0 {
                thread::sleep(missed::TIME_STEP);
            }

            directories.retain(|directory| {
                let listing = missed::list(self.root, directory, &place(directory));
                let Ok(listing) = listing else {
                    return false;
                };

                let has_missed_entry = listing.entries.iter().any(|(name, kind)| {
                    let path = Path::new(directory).join(name);
                    self.is_missed(&path, *kind == Kind::Directory, files)
                });
                if has_missed_entry {
                    incomplete.push((*directory).to_owned());
                    return false;
                }

                !listing.is_complete
            });
        }

        incomplete
    }

    /// Returns whether the walk should have recorded the entry that is now at `path`, but missed it.
    fn is_missed(&self, path: &Path, is_directory: bool, files: &Files) -> bool {
        // No server can have an entry with another name.
        let Some(wire_path) = wire_text(path).and_then(|text| WirePath::try_from(text).ok()) else {
            return false;
        };
        if find_left_out(&files.left_out, wire_path.as_str()).is_some() {
            return false;
        }

        if let Some(entry) = files.index.get(&wire_path) {
            // The walk has not looked into a directory that took the place of a file.
            return is_directory != (*entry == Entry::Directory);
        }

        self.patterns
            .is_none_or(|patterns| !patterns.leaves_out_entry(path, is_directory))
    }

    /// Reads all unread files of `directories` and adds them to the other files.
    ///
    /// The walk can have listed a file long before we read it. So what it has seen only decides that we read
    /// the file, and [`read`](Self::read) returns the metadata that belongs to the content.
    fn read_files(&self, pool: Option<&ThreadPool>, directories: &mut [Visited<'_>]) {
        let thread_count = pool.map_or(1, ThreadPool::current_num_threads);
        let openers: Vec<_> = (0..thread_count)
            .map(|_| Arc::new(Mutex::new(Opener::new(self.root.handle))))
            .collect();
        *self.openers.0.lock().unwrap() = openers.clone();

        let (large, others): (Vec<_>, Vec<_>) = directories
            .iter_mut()
            .enumerate()
            .flat_map(|(number, directory)| {
                let unread = std::mem::take(&mut directory.unread);
                unread.into_iter().map(move |file| (number, file))
            })
            .partition(|(_, file)| file.size >= MIN_PARALLEL_SIZE);

        let read_file = |(number, file), thread: usize, pool| {
            let mut opener = openers[thread].lock().unwrap();
            Some((number, self.read_file(&mut opener, file, pool)?))
        };
        let mut read: Vec<_> = map_all(pool, others, |file, thread| read_file(file, thread, None));

        if !large.is_empty() {
            // The user waits for a saved file to arrive, so even a background scan uses several threads here.
            let turn = ThreadTurn::take();
            let pool = turn.as_ref().map(|turn| &turn.pool).or(pool);
            read.extend(large.into_iter().map(|file| read_file(file, 0, pool)));
        }

        // On Windows, nobody could rename the directories that stay open.
        self.openers.0.lock().unwrap().clear();

        for (number, read) in read.into_iter().flatten() {
            match read {
                Ok(file) => directories[number].files.push(Cow::Owned(file)),
                Err(left_out) => directories[number].left_out.push(left_out),
            }
        }
    }

    /// Reads a file or symlink, or returns why to leave it out. Returns `None` if it has disappeared or if
    /// nobody waits for the scan any more.
    fn read_file(
        &self,
        opener: &mut Opener,
        UnreadFile {
            path, is_symlink, ..
        }: UnreadFile,
        pool: Option<&ThreadPool>,
    ) -> Option<Result<CachedFile, LeftOut>> {
        if self.stop.is_cancelled() {
            return None;
        }

        let (reason, message) = match self.read(opener, &path, is_symlink, pool) {
            Ok(Ok(known)) => {
                return Some(Ok(CachedFile {
                    name: path.name().into(),
                    known,
                }));
            }
            Ok(Err((reason, message))) => (reason, message.to_owned()),
            Err(error) if source::is_gone(&error) => return None,
            Err(error) => (Reason::Unreadable, error.to_string()),
        };
        Some(Err(LeftOut {
            path: path.into_string(),
            reason,
            message,
        }))
    }

    /// Reads and hashes a file or symlink. Returns the reason to leave it out if a symlink's target means
    /// nothing on a server, a change is detected while reading, or another kind of entry is now there. A
    /// file that only grows is accepted at its initial size if that prefix is unchanged.
    ///
    /// The returned size and modification time are those of the opened file, because another file can have
    /// replaced the listed one by now. Otherwise a later scan could take this hash for the content of the
    /// listed file, if that one comes back.
    fn read(
        &self,
        opener: &mut Opener,
        path: &WirePath,
        is_symlink: bool,
        pool: Option<&ThreadPool>,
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
            recent_lists: self.recent_lists,
            pool,
        };
        let content = file.hash_start(stat.size)?;
        #[cfg(test)]
        test_moments::reach(self.root.path, Moment::FileRead);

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
    /// A thread without work waits for the others, which can take minutes while they read large files. On
    /// Windows, nobody can rename a directory while anything inside it is open.
    pub fn close_idle(&self) {
        for opener in &*self.0.lock().unwrap() {
            // A thread holds the lock of its opener while it reads a file.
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
    recent_lists: &'a SyncLists,
    /// Threads for a large file.
    pool: Option<&'a ThreadPool>,
}

impl Stoppable<'_> {
    /// Hashes the first `size` bytes of a file that is at its start, and returns the hash and whether they
    /// are a symlink's target (always `false` except on Windows). Returns `None` if EOF is reached before
    /// `size` bytes.
    fn hash_start(&mut self, size: u64) -> io::Result<Option<(ContentId, bool)>> {
        if size >= MIN_COMPARED {
            let read = self
                .recent_lists
                .read(&self.file, size, self.pool, self.stop);
            return match read {
                Ok(content) => Ok(Some((content, false))),
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(None),
                Err(error) => Err(error),
            };
        }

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

/// Formats a relative path with `/` separators as sent to a server. Returns `None` if the path is not valid
/// Unicode.
fn wire_text(path: &Path) -> Option<String> {
    let text = path.to_str()?;
    Some(if cfg!(windows) {
        text.replace('\\', "/")
    } else {
        text.to_owned()
    })
}
