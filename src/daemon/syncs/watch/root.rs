//! Open handle to a watched sync's local directory, kept open for the lifetime of the watch.
//!
//! Only an open handle can prove that the directory was deleted. A deletion, a rename and a disconnected
//! drive all leave the path missing, and a watcher can report all three in the same way. The task that ends
//! the watch may not have checked for deletion yet, so [`WatchedRoot::close`] checks and records it before
//! dropping the handle.

use std::sync::Mutex;

use crate::daemon::local::OpenDirectory;

#[cfg(test)]
mod tests;

#[derive(Default)]
pub struct WatchedRoot(Mutex<State>);

#[derive(Default)]
enum State {
    /// No handle is held, either because the directory is not watched or because its file system does not
    /// reliably report deletion.
    #[default]
    Closed,

    Open(OpenDirectory),

    /// The directory was deleted during the watch.
    Deleted,
}

impl WatchedRoot {
    pub fn is_closed(&self) -> bool {
        matches!(*self.0.lock().unwrap(), State::Closed)
    }

    /// Stores an open handle to a directory that was just found in place, unless the handle already reports
    /// itself as deleted.
    pub fn keep(&self, directory: OpenDirectory) {
        // A file system that does not track link counts reports every directory as deleted.
        if !directory.is_deleted() {
            *self.0.lock().unwrap() = State::Open(directory);
        }
    }

    /// Returns whether the watched directory was deleted.
    pub fn is_deleted(&self) -> bool {
        self.0.lock().unwrap().is_deleted()
    }

    /// Drops the open handle when the watch ends, preserving [`State::Deleted`] if the directory was deleted.
    pub fn close(&self) {
        let mut state = self.0.lock().unwrap();
        if !state.is_deleted() {
            *state = State::Closed;
        }
    }
}

impl State {
    /// Returns whether the directory was deleted, closing the handle if so because Windows can refuse to
    /// create a new directory at the same path while an open handle remains.
    fn is_deleted(&mut self) -> bool {
        if let Self::Open(directory) = self
            && directory.is_deleted()
        {
            *self = Self::Deleted;
        }

        matches!(self, Self::Deleted)
    }
}
