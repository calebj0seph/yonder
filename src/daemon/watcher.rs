//! Watching a local directory for changes.
//!
//! Watcher notices are only hints that a scan may find changes, so a watcher may over-report but must not
//! miss changes.

use std::path::{Path, PathBuf};

mod notify;
#[cfg(test)]
mod tests;

pub use notify::watch_with_notify;

/// Event reported by a directory watcher.
#[derive(Debug)]
pub enum Notice {
    Change(Change),

    /// Something changed and the watcher cannot say what, for example because events were dropped. On Linux,
    /// a new directory may have been missed and left unwatched.
    Lost,

    /// A directory below the root cannot be watched, for example because this user lacks read permission.
    Incomplete,

    /// The watcher stopped working.
    Ended(WatchError),
}

/// A change below the root of a watched directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    /// Path relative to the watched root.
    pub path: PathBuf,
    pub kind: ChangeKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeKind {
    /// The entry at the path changed content or metadata.
    Modified,

    /// A directory appeared at the path. Changes inside it can be missed until
    /// [`Watch::finish_new_watches`] returns.
    NewDirectory,

    /// A non-directory entry appeared at the path, as far as the operating system reports.
    Appeared,

    /// The entry at the path was removed or renamed away. Another entry may already have replaced it.
    Removed,
}

/// Reason a directory cannot be watched.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WatchError {
    /// The root directory was deleted, renamed or unmounted.
    RootGone,
    /// The directory is on a network or shared file system whose changes this machine may not be notified of.
    NetworkDrive,
    /// The operating system's limit on watched directories for this user has been reached.
    TooManyDirectories,
    /// The operating system's limit on file watchers or open files for this user has been reached.
    TooManyWatchers,
    Failed(String),
}

/// Callback invoked on a watcher thread for each [`Notice`].
pub type OnNotice = Box<dyn Fn(Notice) + Send + Sync>;

/// Handle to an active directory watcher. Dropping it stops the watch.
pub type Watcher = Box<dyn Watch>;

pub trait Watch: Send {
    /// Waits until watches are installed for every new directory reported before this call.
    fn finish_new_watches(&mut self);
}

/// Factory that starts watching a directory recursively, which can take a moment for a large tree. Tests
/// substitute a fake watcher that emits controlled notices.
pub type StartWatcher = Box<dyn Fn(&Path, OnNotice) -> Result<Watcher, WatchError> + Send + Sync>;
