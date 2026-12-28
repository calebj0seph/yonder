//! Watching a directory for changes.
//!
//! What a watcher reports is only a hint that a scan can find something new, so it may report too much and
//! never too little.

use std::path::{Path, PathBuf};

mod notify;
#[cfg(test)]
mod tests;

pub use notify::watch_with_notify;

/// Something that a watcher reports.
#[derive(Debug)]
pub enum Notice {
    Change(Change),
    /// Something has changed, and nobody knows what. On Linux, a new directory can be among it, which is
    /// then not watched.
    Lost,
    /// A directory below the root cannot be watched, for example because this user cannot read it.
    Incomplete,
    /// The watcher does not work any more.
    Ended(WatchError),
}

/// A change below the root of a watched directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    /// The path from the root.
    pub path: PathBuf,
    pub kind: ChangeKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeKind {
    /// What is at the path has another content or other attributes.
    Modified,
    /// A directory has come to the path. What appears in it can be missing in the reports until
    /// [`Watch::finish_new_watches`] returns.
    NewDirectory,
    /// Something else than a directory has come to the path, as far as the system says.
    Appeared,
    /// What was at the path has left it. Something else can be there already.
    Removed,
}

/// The reason that a directory is not watched.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WatchError {
    /// The root was deleted, renamed or unmounted.
    RootGone,
    /// Another machine can change the files there, about which this one may not learn.
    NetworkDrive,
    /// The system does not let this user watch more directories.
    TooManyDirectories,
    /// The system does not let this user have more watchers.
    TooManyWatchers,
    Failed(String),
}

/// Gets the reports of a watcher, on a thread of the watcher.
pub type OnNotice = Box<dyn Fn(Notice) + Send + Sync>;

/// Watches a directory until it is dropped.
pub type Watcher = Box<dyn Watch>;

pub trait Watch: Send {
    /// Waits until every new directory is watched that was reported before this call.
    fn finish_new_watches(&mut self);
}

/// Starts to watch a directory with everything below it. This can take a moment for a large directory.
/// Tests report changes of their own.
pub type StartWatcher = Box<dyn Fn(&Path, OnNotice) -> Result<Watcher, WatchError> + Send + Sync>;
