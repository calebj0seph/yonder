//! The directory of a watched sync, which stays open during the watch.
//!
//! Only the open directory shows that it was deleted. The path leads to nothing after a deletion, after a
//! rename and after the loss of a drive, and a watcher can report the three in the same way. Whoever ends the
//! watch may not know that the directory was deleted, so [`WatchedRoot::close`] keeps that proof.

use std::sync::Mutex;

use crate::daemon::local::OpenDirectory;

#[cfg(test)]
mod tests;

#[derive(Default)]
pub struct WatchedRoot(Mutex<State>);

#[derive(Default)]
enum State {
    /// Nothing watches the directory, or its file system does not say whether it is deleted.
    #[default]
    Closed,
    Open(OpenDirectory),
    /// The directory was deleted during the watch, and nobody has stored the deletion of the sync yet.
    Deleted,
}

impl WatchedRoot {
    pub fn is_closed(&self) -> bool {
        matches!(*self.0.lock().unwrap(), State::Closed)
    }

    /// Keeps a directory open that has just been found in its place.
    pub fn keep(&self, directory: OpenDirectory) {
        // A file system that does not count links says this of every directory.
        if !directory.is_deleted() {
            *self.0.lock().unwrap() = State::Open(directory);
        }
    }

    /// Whether the directory was deleted during the watch.
    pub fn is_deleted(&self) -> bool {
        self.0.lock().unwrap().is_deleted()
    }

    /// Closes the directory at the end of the watch, and still knows afterwards if it was deleted before.
    pub fn close(&self) {
        let mut state = self.0.lock().unwrap();
        if !state.is_deleted() {
            *state = State::Closed;
        }
    }
}

impl State {
    /// Looks whether the directory was deleted. This closes a deleted one, because Windows can refuse a new
    /// directory at the path until then.
    fn is_deleted(&mut self) -> bool {
        if let Self::Open(directory) = self
            && directory.is_deleted()
        {
            *self = Self::Deleted;
        }
        matches!(self, Self::Deleted)
    }
}
