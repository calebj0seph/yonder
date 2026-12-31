//! Lock on a sync that prevents the server from deleting the sync while a `yonder exec` program may still
//! be running in its directory.
//!
//! Held via a file lock on `.yonder/program-locks/<sync-id>`. The kernel releases the lock when the last
//! process holding it exits for any reason.

use std::{
    fs::{File, TryLockError},
    io, thread,
    time::{Duration, Instant},
};

use cap_std::fs::Dir;
#[cfg(has_server)]
use cap_std::fs::OpenOptions;

use crate::sync::id::Id;

#[cfg(all(test, has_server))]
mod tests;

/// Subdirectory of `.yonder` containing one lock file per sync in which a program has run.
const DIRECTORY: &str = "program-locks";

const RETRY_INTERVAL: Duration = Duration::from_millis(50);

/// Guard holding a shared or exclusive program lock on a sync. Releases the lock on drop.
#[derive(Debug)]
pub struct ProgramLock {
    /// `None` when no lock file exists yet (no program has run). We avoid creating one during deletion so a
    /// sync can still be deleted on a full disk.
    _file: Option<File>,
}

impl ProgramLock {
    /// Acquires a shared lock without waiting, failing if a deletion holds the exclusive lock.
    #[cfg(has_server)]
    pub fn share(private: &Dir, id: &Id) -> io::Result<Self> {
        private.create_dir_all(DIRECTORY)?;

        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true);
        let file = private.open_with(path(id), &options)?.into_std();
        file.try_lock_shared()?;
        Ok(Self { _file: Some(file) })
    }

    /// Acquires the exclusive lock, returning `None` if shared holders still remain after `limit`.
    pub fn take(private: &Dir, id: &Id, limit: Duration) -> io::Result<Option<Self>> {
        let file = match private.open(path(id)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(Some(Self { _file: None }));
            }
            file => file?.into_std(),
        };

        let deadline = Instant::now() + limit;
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(Some(Self { _file: Some(file) })),
                Err(TryLockError::WouldBlock) if Instant::now() < deadline => {
                    thread::sleep(RETRY_INTERVAL);
                }
                Err(TryLockError::WouldBlock) => return Ok(None),
                Err(TryLockError::Error(error)) => return Err(error),
            }
        }
    }
}

/// Deletes the sync's program lock file if it exists.
pub fn remove(private: &Dir, id: &Id) -> io::Result<()> {
    match private.remove_file(path(id)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}

fn path(id: &Id) -> String {
    format!("{DIRECTORY}/{}", id.as_str())
}
