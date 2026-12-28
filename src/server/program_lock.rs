//! The lock on a sync that keeps the server from deleting it while a program of `yonder exec` can still run
//! in its directory.
//!
//! The lock is on a file in `.yonder/programs` that has the ID of the sync as its name. The kernel releases
//! the lock when the last process that holds it ends in any way.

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

/// The directory in `.yonder` with a file for each sync in which a program has run.
const DIRECTORY: &str = "programs";

const RETRY_INTERVAL: Duration = Duration::from_millis(50);

/// Shows that this process holds the lock, and releases it when it is dropped.
#[derive(Debug)]
pub struct ProgramLock {
    /// Missing when no program has run. We then create no file, because a sync has to be deletable on a full
    /// disk.
    _file: Option<File>,
}

impl ProgramLock {
    /// Takes the lock together with others that share it, or fails while a deletion has it.
    #[cfg(has_server)]
    pub fn share(private: &Dir, id: &Id) -> io::Result<Self> {
        private.create_dir_all(DIRECTORY)?;
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true);
        let file = private.open_with(path(id), &options)?.into_std();
        file.try_lock_shared()?;
        Ok(Self { _file: Some(file) })
    }

    /// Takes the lock alone. Returns `None` when others still share it after `limit`.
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

/// Deletes the file, which can be missing.
pub fn remove(private: &Dir, id: &Id) -> io::Result<()> {
    match private.remove_file(path(id)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}

fn path(id: &Id) -> String {
    format!("{DIRECTORY}/{}", id.as_str())
}
