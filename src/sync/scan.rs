//! Finding out which files and directories a synced directory on the client has.
//!
//! The scan lists the whole directory and compares each file's size and modification time with the
//! [`cache`], so it reads only the files that can have changed.

use std::{
    fs::{self, File, Metadata},
    io,
    path::Path,
    sync::mpsc,
    time::{Duration, SystemTime},
};

use ignore::{DirEntry, WalkBuilder, WalkState};
use serde::{Deserialize, Serialize};

use super::{
    compare::Absence,
    ignore::{self as ignore_file, IgnoreFileError, Patterns},
    index::{ContentId, Entry, Index},
    path::WirePath,
};
use cache::{Cache, Known, Stat};

mod cache;
#[cfg(test)]
mod tests;

/// The largest step between two modification times in the file systems that we expect, which is that
/// of FAT.
const TIME_RESOLUTION: Duration = Duration::from_secs(2);

/// The number of scans after which we give up on a `.yonderignore` that keeps changing.
const MAX_ATTEMPTS: usize = 3;

/// The files and directories in a synced directory at one moment.
pub struct Scan {
    pub index: Index,
    /// The size of all files in the index together, in bytes.
    pub size: u64,
    pub left_out: Vec<LeftOut>,
    /// `None` when there is no `.yonderignore`.
    pub patterns: Option<Patterns>,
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
    /// A name that cannot be sent to a server or stored there.
    UnsupportedName,
}

impl Reason {
    /// Whether the path can hold something that Yonder syncs, which we could not read.
    pub fn is_unread(self) -> bool {
        match self {
            Self::Changing | Self::Unreadable => true,
            Self::SpecialFile | Self::Symlink | Self::UnsupportedName => false,
        }
    }
}

/// The reason that a scan found nothing out.
#[derive(Debug, thiserror::Error)]
pub enum ScanError {
    #[error(transparent)]
    IgnoreFile(#[from] IgnoreFileError),
    #[error("{0}")]
    Root(String),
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
    Failed(String),
}

impl Scan {
    /// Scans the directory `root`. The file `cache` keeps what the scan learns for the next one.
    pub fn run(root: &Path, cache: &Path) -> Result<Self, ScanError> {
        Self::with_stable_patterns(root, |patterns| Self::with_patterns(root, cache, patterns))
    }

    /// Repeats a scan until `.yonderignore` was the same before and after it. Otherwise the index could
    /// have a file that no version of `.yonderignore` allowed while the file existed.
    fn with_stable_patterns(
        root: &Path,
        mut scan: impl FnMut(Option<Patterns>) -> Result<Self, ScanError>,
    ) -> Result<Self, ScanError> {
        let mut content = ignore_file::read(root)?;
        for _ in 0..MAX_ATTEMPTS {
            let scan = scan(content.as_deref().map(Patterns::parse).transpose()?)?;
            let content_after = ignore_file::read(root)?;
            if content_after == content {
                return Ok(scan);
            }
            content = content_after;
        }
        Err(IgnoreFileError::Changing.into())
    }

    fn with_patterns(
        root: &Path,
        cache: &Path,
        patterns: Option<Patterns>,
    ) -> Result<Self, ScanError> {
        let started = SystemTime::now();
        let cache = Cache::open(cache);

        let mut files = Vec::new();
        let mut left_out = Vec::new();
        let mut index = Index::new();
        for found in walk(root, patterns.as_ref(), &cache) {
            match found {
                Found::File { path, known } => files.push((path, known)),
                Found::Directory(path) => {
                    index.insert(path, Entry::Directory);
                }
                Found::LeftOut(one) => left_out.push(one),
                Found::Failed(error) => return Err(ScanError::Root(error)),
            }
        }
        left_out.sort();
        files.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));

        let size = files.iter().map(|(_, known)| known.stat.size).sum();
        // A file could change again without a new modification time while that time lasts. The next
        // scan therefore reads a file that was this young again.
        let settled = nanoseconds(started - TIME_RESOLUTION);
        cache.save(
            files
                .iter()
                .filter(|(_, known)| known.stat.modified < settled),
        );
        index.extend(files.into_iter().map(|(path, known)| (path, known.entry)));
        Ok(Self {
            index,
            size,
            left_out,
            patterns,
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

/// Lists the directory with several threads, which also read the files that can have changed.
fn walk(root: &Path, patterns: Option<&Patterns>, cache: &Cache) -> mpsc::Receiver<Found> {
    let (sender, found) = mpsc::channel();
    let mut walk = WalkBuilder::new(root);
    // Turns off the rules of git and of similar tools, which are not ours.
    walk.standard_filters(false);
    walk.build_parallel().run(|| {
        let sender = sender.clone();
        Box::new(move |entry| {
            let found = match entry {
                // The root.
                Ok(entry) if entry.depth() == 0 => return WalkState::Continue,
                Ok(entry) => visit(root, &entry, patterns, cache),
                Err(error) => describe_error(root, &error),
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
    drop(sender);
    found
}

/// Finds out what is at an entry of a directory. Returns `None` when a pattern leaves it out or when it
/// has gone meanwhile.
fn visit(
    root: &Path,
    entry: &DirEntry,
    patterns: Option<&Patterns>,
    cache: &Cache,
) -> Option<Found> {
    let relative = relative(root, entry.path());
    let text = wire_text(relative);
    let kind = entry.file_type().expect("only standard input has no type");
    if patterns.is_some_and(|patterns| patterns.leaves_out_entry(relative, kind.is_dir())) {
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
        Err(error) => return describe_error(root, &error),
    };
    let known = match stat(&metadata) {
        Ok(stat) => cache.get(&path, stat, kind.is_symlink()).map_or_else(
            || read(entry.path(), kind.is_symlink()),
            |known| Ok(Some(known)),
        ),
        Err(error) => Err(error),
    };
    match known {
        Ok(Some(known)) => Some(Found::File { path, known }),
        Ok(None) => left_out(Reason::Changing, "it changed while Yonder read it"),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => left_out(Reason::Unreadable, &error.to_string()),
    }
}

/// Reads a file or a link and hashes its content. Returns `None` when it changed meanwhile.
///
/// The size and the time are those of what we read, and not those in the listing, because another file
/// can be in its place by now. The next scan then finds that they differ, and reads the file again.
fn read(path: &Path, is_symlink: bool) -> io::Result<Option<Known>> {
    let (before, entry, after) = if is_symlink {
        let before = fs::symlink_metadata(path)?;
        let target = fs::read_link(path)?;
        let entry = Entry::Symlink(ContentId::of(target.as_os_str().as_encoded_bytes()));
        (before, entry, fs::symlink_metadata(path)?)
    } else {
        let file = File::open(path)?;
        let before = file.metadata()?;
        let mut hasher = blake3::Hasher::new();
        hasher.update_reader(&file)?;
        let entry = Entry::file(ContentId(hasher.finalize().into()));
        (before, entry, file.metadata()?)
    };
    let stat = stat(&before)?;
    let is_unchanged = self::stat(&after)? == stat;
    Ok(is_unchanged.then_some(Known { stat, entry }))
}

/// Describes a path that could not be listed. Returns `None` when it has gone meanwhile.
fn describe_error(root: &Path, error: &ignore::Error) -> Option<Found> {
    let io_error = error.io_error();
    // The text of the error itself repeats the path.
    let message = io_error.map_or_else(|| error.to_string(), io::Error::to_string);
    let Some(path) = place(error).filter(|path| *path != root) else {
        return Some(Found::Failed(message));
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

fn stat(metadata: &Metadata) -> io::Result<Stat> {
    Ok(Stat {
        size: metadata.len(),
        modified: nanoseconds(metadata.modified()?),
    })
}

/// Returns the time since 1970, which is negative for an earlier time.
fn nanoseconds(time: SystemTime) -> i128 {
    let nanoseconds = |duration: Duration| i128::try_from(duration.as_nanos()).unwrap_or(i128::MAX);
    match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(after) => nanoseconds(after),
        Err(before) => -nanoseconds(before.duration()),
    }
}
