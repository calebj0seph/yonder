//! Finding out which files and directories a synced directory on the client has.
//!
//! The scan lists the whole directory and compares each file's size and modification time with the
//! [`cache`], so it reads only the files that can have changed.

use std::{
    collections::HashMap,
    fs::{self, File},
    io::{self, Read, Seek},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        mpsc::{self, RecvTimeoutError},
    },
    thread,
    time::{Duration, SystemTime},
};

use cap_std::fs::Dir;
use ignore::{DirEntry, WalkBuilder, WalkState};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::{
    compare::Absence,
    ignore::{IgnoreFile, IgnoreFileError, Patterns},
    index::{ContentId, Entry, Index},
    path::WirePath,
    source::{self, Opened, Opener, Stat, nanoseconds},
};
pub use cache::forget_in_cache;
use cache::{Cache, Known};

mod cache;
mod listing;
#[cfg(test)]
use crate::test_moments::{self, Moment};

#[cfg(test)]
pub mod tests;

/// The largest step between two modification times in the file systems that we expect, which is that
/// of FAT.
const TIME_RESOLUTION: Duration = Duration::from_secs(2);

/// The number of scans after which we give up on a `.yonderignore` or a directory that keeps changing.
const MAX_ATTEMPTS: usize = 3;

/// The size above which a flush sends a file on its own.
pub const MAX_SMALL_FILE: u64 = 64 * 1024;

/// Which files a scan reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reads {
    /// Those that can have changed since an earlier scan, as far as their size and modification time show.
    Changed,
    All,
}

/// How many threads list the directory and read files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Threads {
    /// One, for a scan that nobody waits for.
    One,
    /// As many as the machine can run at the same time.
    Many,
}

/// The files and directories in a synced directory at one moment.
#[derive(Clone)]
pub struct Scan {
    /// Shared, because it is also what a server has after a flush.
    pub index: Arc<Index>,
    /// The size of all files in the index together, in bytes.
    pub size: u64,
    /// How the files above [`MAX_SMALL_FILE`] looked when we read them.
    pub large: Arc<HashMap<WirePath, Stat>>,
    /// In the order of the paths, because we look for single paths in it.
    pub left_out: Vec<LeftOut>,
    /// `None` when there is no `.yonderignore`.
    pub patterns: Option<Arc<Patterns>>,
    /// Where the patterns come from.
    pub ignore_file: Option<IgnoreFile>,
}

/// A path that Yonder does not sync, although no pattern leaves it out.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LeftOut {
    /// Characters that are not valid Unicode are replaced.
    pub path: String,
    pub reason: Reason,
    /// The reason in words.
    pub message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Reason {
    /// It changed while we read it.
    Changing,
    /// A socket, a named pipe or a device.
    SpecialFile,
    /// A symlink or a junction on Windows.
    Symlink,
    /// A file or a directory that cannot be read.
    Unreadable,
    /// Something is mounted there. Only a server says this and the next two, about its own files.
    Mounted,
    TooDeep,
    /// The list of these paths is not complete.
    TooMany,
    /// A name that cannot be sent to a server or stored there.
    UnsupportedName,
}

impl Reason {
    /// Whether the path can hold something that Yonder syncs, which we could not read.
    pub fn is_unread(self) -> bool {
        match self {
            Self::Changing | Self::Unreadable => true,
            Self::SpecialFile | Self::Symlink | Self::UnsupportedName => false,
            Self::Mounted | Self::TooDeep | Self::TooMany => false,
        }
    }
}

/// The directory that a scan lists.
#[derive(Clone, Copy)]
pub struct Root<'a> {
    pub handle: &'a Arc<Dir>,
    /// The path that led to it.
    pub path: &'a Path,
}

impl Root<'_> {
    /// Returns a path that leads to the open directory itself, whatever is at its old path now. The walk needs
    /// a path.
    #[cfg(target_os = "linux")]
    fn place(&self) -> PathBuf {
        use std::os::fd::AsRawFd;

        // The dot makes it a directory. Without it, the walk would find a link.
        format!("/proc/self/fd/{}/.", self.handle.as_raw_fd()).into()
    }

    /// Returns the path that led to the directory, because this system has no other one. If something else is
    /// there during the walk, the scan can miss names and find others. We read every file through the handle,
    /// and a flush looks there again before it deletes something or sends the name of a directory.
    #[cfg(not(target_os = "linux"))]
    fn place(&self) -> PathBuf {
        self.path.to_owned()
    }
}

/// The reason that a scan found nothing out.
#[derive(Debug, thiserror::Error)]
pub enum ScanError {
    #[error(transparent)]
    IgnoreFile(#[from] IgnoreFileError),
    #[error(transparent)]
    Root(io::Error),
    /// There was a `.yonderignore`, and nobody has said that the sync goes on without it.
    #[error("`.yonderignore` is gone")]
    IgnoreFileGone,
    /// Nobody could note that there is a `.yonderignore`.
    #[error(transparent)]
    NotNoted(io::Error),
    /// Nobody waits for the scan any more.
    #[error("the scan was stopped")]
    Stopped,
}

/// What one of the scan's threads found at a path.
enum Found {
    File {
        path: WirePath,
        known: Known,
    },
    /// What is in it is found separately. If it cannot be listed, [`LeftOut`](Self::LeftOut) follows.
    Directory(WirePath),
    LeftOut(LeftOut),
    /// The root itself could not be read.
    Failed(io::Error),
}

impl Scan {
    /// Scans a directory. The file `cache` keeps what the scan learns for the next one. The scan ends early
    /// after `stop` is cancelled. `read_ignore_file` returns the `.yonderignore` as it is now, or ends the
    /// scan.
    pub fn run(
        root: Root<'_>,
        cache: &Path,
        reads: Reads,
        threads: Threads,
        stop: &CancellationToken,
        read_ignore_file: impl Fn() -> Result<Option<IgnoreFile>, ScanError>,
    ) -> Result<Self, ScanError> {
        Self::with_stable_patterns(read_ignore_file, |ignore_file| {
            let scan = Self::with_patterns(root, cache, ignore_file, reads, threads, stop)?;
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
    ) -> Result<Self, ScanError> {
        let patterns = ignore_file.as_ref();
        let patterns = patterns.map(|file| Patterns::parse(&file.content));
        let patterns = patterns.transpose()?;
        let walk = Walk {
            root: &root.place(),
            directory: root,
            patterns: patterns.as_ref(),
            reads,
            threads,
            stop,
        };
        let files = walk.repeat_until_complete(cache)?;
        Ok(Self {
            index: Arc::new(files.index),
            size: files.size,
            large: Arc::new(files.large),
            left_out: files.left_out,
            patterns: patterns.map(Arc::new),
            ignore_file,
        })
    }

    /// Repeats a scan until `.yonderignore` was the same before and after it. Otherwise the index could
    /// have a file that no version of `.yonderignore` allowed while the file existed.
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

    /// Whether there is a reason that the index lacks a file or a directory which the client has.
    pub fn leaves_out(&self, path: &WirePath, is_directory: bool) -> bool {
        let left_out = &self.left_out;
        let patterns = self.patterns.as_ref();
        left_out
            .binary_search_by(|one| one.path.as_str().cmp(path.as_str()))
            .is_ok()
            || patterns.is_some_and(|patterns| {
                patterns.leaves_out_entry(path.as_str().as_ref(), is_directory)
            })
    }

    /// Returns the reason that the index lacks a path. `entry` is what the other side has there.
    pub fn absence(&self, path: &WirePath, entry: &Entry) -> Absence {
        let is_directory = *entry == Entry::Directory;
        for part in path.with_parents() {
            let found = self
                .left_out
                .binary_search_by(|one| one.path.as_str().cmp(part));
            // This comes first, because no pattern leaves out what the client has there now. One can
            // still leave out what the server has, when that is a directory and the other is a file.
            if found.is_ok_and(|index| self.left_out[index].reason.is_unread()) {
                return Absence::Unread;
            }
            let is_directory = is_directory || part.len() < path.as_str().len();
            let patterns = self.patterns.as_ref();
            if patterns
                .is_some_and(|patterns| patterns.leaves_out_entry(part.as_ref(), is_directory))
            {
                return Absence::LeftOut;
            }
        }
        Absence::Gone
    }
}

/// What one pass over the directory found.
struct Files {
    index: Index,
    size: u64,
    large: HashMap<WirePath, Stat>,
    left_out: Vec<LeftOut>,
    /// The directories in which something can be that we did not find. The root is an empty path.
    incomplete: Vec<String>,
}

struct Walk<'a> {
    directory: Root<'a>,
    /// What [`Root::place`] returns.
    root: &'a Path,
    patterns: Option<&'a Patterns>,
    reads: Reads,
    threads: Threads,
    stop: &'a CancellationToken,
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
                    message: "files in this directory come and go all the time".to_owned(),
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

        let mut files = Vec::new();
        let mut left_out = Vec::new();
        let mut index = Index::new();
        for found in self.start(&cache) {
            match found {
                Found::File { path, known } => files.push((path, known)),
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
        files.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));

        let size = files.iter().map(|(_, known)| known.stat.size).sum();
        let large = files.iter();
        let large = large.filter(|(_, known)| known.stat.size > MAX_SMALL_FILE);
        let large = large.map(|(path, known)| (path.clone(), known.stat));
        let large = large.collect();
        // A file could change again without a new modification time while that time lasts. The next
        // scan therefore reads a file that was this young again.
        let settled = nanoseconds(started - TIME_RESOLUTION);
        cache.save(
            files
                .iter()
                .filter(|(_, known)| known.stat.modified < settled),
        );
        index.extend(files.into_iter().map(|(path, known)| (path, known.entry)));
        let mut files = Files {
            index,
            size,
            large,
            left_out,
            incomplete: Vec::new(),
        };
        files.incomplete = self.find_incomplete(directories, started, &files);
        Ok(files)
    }

    /// Returns the directories in which we missed something that Yonder syncs.
    ///
    /// The walk listed each of them after `started`, so nothing is missing in one that has not changed
    /// since. We list the others again, until a list is certainly complete. In a directory that never
    /// settles, for example because a build creates ignored files in it, several lists have to agree that
    /// nothing is missing.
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
            // One that is gone is no part of the sync, and the walk has reported an error.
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
                let mut names = listing.names.iter();
                if names.any(|name| self.is_missed(&Path::new(directory).join(name), files)) {
                    incomplete.push(directory.clone());
                    return false;
                }
                !listing.is_complete
            });
        }
        incomplete
    }

    /// Whether something is at a path that the walk had to find and did not.
    fn is_missed(&self, path: &Path, files: &Files) -> bool {
        let text = wire_text(path);
        let left_out = &files.left_out;
        if left_out.binary_search_by(|one| one.path.cmp(&text)).is_ok()
            || WirePath::try_from(text).is_ok_and(|path| files.index.contains_key(&path))
        {
            return false;
        }
        fs::symlink_metadata(self.root.join(path)).is_ok_and(|found| {
            self.patterns
                .is_none_or(|patterns| !patterns.leaves_out_entry(path, found.is_dir()))
        })
    }

    /// Lists everything with [`Threads`], which also read the files that can have changed.
    fn start(&self, cache: &Cache) -> mpsc::Receiver<Found> {
        let (sender, found) = mpsc::channel();
        let mut walk = WalkBuilder::new(self.root);
        // Turns off the rules of git and of similar tools, which are not ours.
        walk.standard_filters(false);
        if self.threads == Threads::One {
            walk.threads(1);
        }
        let openers = Mutex::new(Vec::new());
        thread::scope(|scope| {
            let (_ends_with_walk, end) = mpsc::channel();
            scope.spawn(|| close_idle(&openers, end));
            walk.build_parallel().run(|| {
                let sender = sender.clone();
                let opener = Arc::new(Mutex::new(Opener::new(self.directory.handle)));
                openers.lock().unwrap().push(Arc::clone(&opener));
                Box::new(move |entry| {
                    if self.stop.is_cancelled() {
                        return WalkState::Quit;
                    }
                    let found = match entry {
                        // The root.
                        Ok(entry) if entry.depth() == 0 => return WalkState::Continue,
                        Ok(entry) => self.visit(&entry, cache, &mut opener.lock().unwrap()),
                        Err(error) => describe_error(self.root, &error),
                    };
                    let is_entered = matches!(found, Some(Found::Directory(_)));
                    if let Some(found) = found {
                        sender.send(found).expect("the receiver outlives the walk");
                    }
                    if is_entered {
                        WalkState::Continue
                    } else {
                        WalkState::Skip
                    }
                })
            });
        });
        drop(sender);
        found
    }

    /// Finds out what is at an entry of a directory. Returns `None` when a pattern leaves it out or when
    /// it has gone meanwhile.
    fn visit(&self, entry: &DirEntry, cache: &Cache, opener: &mut Opener) -> Option<Found> {
        #[cfg(test)]
        test_moments::reach(self.directory.path, Moment::Between);
        let relative = relative(self.root, entry.path());
        let text = wire_text(relative);
        let kind = entry.file_type().expect("only standard input has no type");
        if self
            .patterns
            .is_some_and(|patterns| patterns.leaves_out_entry(relative, kind.is_dir()))
        {
            return None;
        }
        let left_out = |reason, message: &str| {
            Some(Found::LeftOut(LeftOut {
                path: text.clone(),
                reason,
                message: message.to_owned(),
            }))
        };
        if relative.to_str().is_none() {
            return left_out(Reason::UnsupportedName, "its name is not valid Unicode");
        }
        let path = match WirePath::try_from(text.clone()) {
            Ok(path) => path,
            Err(error) => return left_out(Reason::UnsupportedName, &error.to_string()),
        };
        if kind.is_dir() {
            return Some(Found::Directory(path));
        }
        if !kind.is_file() && !kind.is_symlink() {
            let message = "it is a socket, a named pipe or a device";
            return left_out(Reason::SpecialFile, message);
        }
        if kind.is_symlink() && cfg!(windows) {
            let message = "it is a link, which Yonder does not sync from Windows";
            return left_out(Reason::Symlink, message);
        }

        // On Windows this comes from the listing of the directory.
        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            Err(error) => return describe_error(self.root, &error),
        };
        let known = Stat::of(&metadata).and_then(|stat| {
            let known = match self.reads {
                Reads::Changed => cache
                    .get(&path, stat, kind.is_symlink())
                    .map(|known| known.with_executable(source::executable(&metadata))),
                Reads::All => None,
            };
            match known {
                Some(known) => Ok(Some(known)),
                None => self.read(opener, &path, kind.is_symlink()),
            }
        });
        match known {
            Ok(Some(known)) => Some(Found::File { path, known }),
            Ok(None) => left_out(Reason::Changing, "it changed while Yonder read it"),
            Err(error) if source::is_gone(&error) => None,
            Err(error) => left_out(Reason::Unreadable, &error.to_string()),
        }
    }

    /// Reads a file or a link and hashes its content. Returns `None` when it changed meanwhile. A file that
    /// only grows counts as it was when we opened it.
    ///
    /// The size and the time are those of what we read, and not those in the listing, because another
    /// file can be in its place by now. The next scan then finds that they differ, and reads the file
    /// again.
    fn read(
        &self,
        opener: &mut Opener,
        path: &WirePath,
        is_symlink: bool,
    ) -> io::Result<Option<Known>> {
        if is_symlink {
            let (target, stat) = match opener.read_link(path) {
                // Something else is there now.
                Err(error) if error.kind() == io::ErrorKind::InvalidInput => return Ok(None),
                link => link?,
            };
            let entry = Entry::Symlink(ContentId::of(&target));
            return Ok(Some(Known { stat, entry }));
        }
        let (file, stat) = match opener.open(path)? {
            Opened::File(file, stat) => (file, stat),
            Opened::Gone => return Err(io::ErrorKind::NotFound.into()),
            Opened::OtherKind => return Ok(None),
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
        Ok(content.filter(|_| is_steady).map(|content| Known {
            stat,
            entry: Entry::File {
                content,
                executable: source::executable(&metadata),
            },
        }))
    }
}

/// Closes the directories of idle threads again and again, until the walk ends.
///
/// A thread without work does not end before the walk, which can take minutes when another thread reads a
/// large file. Nobody could rename the directories above an open one on Windows in that time.
fn close_idle(openers: &Mutex<Vec<Arc<Mutex<Opener>>>>, end: mpsc::Receiver<()>) {
    const INTERVAL: Duration = Duration::from_millis(100);

    while end.recv_timeout(INTERVAL) == Err(RecvTimeoutError::Timeout) {
        for opener in &*openers.lock().unwrap() {
            // A thread that is working has locked its own.
            if let Ok(mut opener) = opener.try_lock() {
                opener.close();
            }
        }
    }
}

/// A file whose reading ends with an error when nobody waits for the scan any more.
struct Stoppable<'a> {
    file: File,
    stop: &'a CancellationToken,
}

impl Stoppable<'_> {
    /// Returns the hash of the next `size` bytes, or `None` when the file has fewer.
    fn hash_start(&mut self, size: u64) -> io::Result<Option<ContentId>> {
        let mut hasher = blake3::Hasher::new();
        hasher.update_reader(self.take(size))?;
        let is_complete = hasher.count() == size;
        Ok(is_complete.then(|| ContentId(hasher.finalize().into())))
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

/// Describes a path that could not be listed. Returns `None` when it has gone meanwhile.
fn describe_error(root: &Path, error: &ignore::Error) -> Option<Found> {
    let io_error = error.io_error();
    // The text of the error itself repeats the path.
    let message = io_error.map_or_else(|| error.to_string(), io::Error::to_string);
    let Some(path) = place(error).filter(|path| *path != root) else {
        let kind = io_error.map_or(io::ErrorKind::Other, io::Error::kind);
        return Some(Found::Failed(io::Error::new(kind, message)));
    };
    let is_gone = io_error.is_some_and(|error| error.kind() == io::ErrorKind::NotFound);
    (!is_gone).then(|| {
        Found::LeftOut(LeftOut {
            path: wire_text(relative(root, path)),
            reason: Reason::Unreadable,
            message,
        })
    })
}

/// Returns the path that an error of the walk is about.
fn place(error: &ignore::Error) -> Option<&Path> {
    match error {
        ignore::Error::WithPath { path, .. } => Some(path),
        ignore::Error::WithDepth { err, .. } => place(err),
        _ => None,
    }
}

fn relative<'a>(root: &Path, path: &'a Path) -> &'a Path {
    path.strip_prefix(root).expect("the walk stays in the root")
}

/// Writes a relative path as a server gets it.
fn wire_text(path: &Path) -> String {
    let text = path.to_string_lossy();
    if cfg!(windows) {
        text.replace('\\', "/")
    } else {
        text.into_owned()
    }
}
