//! Exclusive lock on the data root, held by one client at a time.

use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use tokio::{
    task::spawn_blocking,
    time::{Instant, sleep},
};

#[cfg(test)]
mod tests;

/// Maximum time to wait for another client's lock. If a connection drops without notice, its server
/// keeps the lock until [`SILENCE_LIMIT`](crate::transport::link::SILENCE_LIMIT) elapses, so this wait
/// must be longer.
pub const LOCK_TIME_LIMIT: Duration = Duration::from_secs(20);

const RETRY_INTERVAL: Duration = Duration::from_millis(100);

/// Reason the data root lock could not be acquired.
#[derive(Debug, thiserror::Error)]
pub enum LockError {
    #[error(
        "another connection has held the lock on the data root for the last {limit} seconds{}",
        .process_id.map(|id| format!(" (process {id})")).unwrap_or_default(),
        limit = LOCK_TIME_LIMIT.as_secs()
    )]
    Held { process_id: Option<u32> },
    #[error("could not lock the data root with `{}`: {source}", .path.display())]
    Io { path: PathBuf, source: io::Error },
}

/// Guard holding the data root lock. Dropping it releases the lock, and the kernel also releases it when
/// the process exits for any reason.
#[derive(Debug)]
pub struct RootLock {
    file: File,
}

impl Drop for RootLock {
    fn drop(&mut self) {
        // Closing the file alone does not release the lock while another process holds a copy of the
        // descriptor, such as a child process that has not yet started its program.
        let _ = self.file.unlock();
    }
}

impl RootLock {
    /// Acquires the lock, waiting up to [`LOCK_TIME_LIMIT`] for another client to release it.
    pub async fn take(root: &Path) -> Result<Self, LockError> {
        let deadline = Instant::now() + LOCK_TIME_LIMIT;
        loop {
            let root = root.to_owned();
            // Run the file lock off the async thread so a slow disk does not block pings.
            let attempt = spawn_blocking(move || Self::try_take(&root)).await;
            match attempt.expect("an attempt does not panic") {
                Err(LockError::Held { .. }) if Instant::now() < deadline => {
                    sleep(RETRY_INTERVAL).await;
                }
                result => return result,
            }
        }
    }

    /// Acquires the lock on `.yonder/lock` without waiting.
    fn try_take(root: &Path) -> Result<Self, LockError> {
        let directory = root.join(".yonder");
        let path = directory.join("lock");
        let io_error = |source| LockError::Io {
            path: path.clone(),
            source,
        };

        fs::create_dir_all(&directory).map_err(io_error)?;
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(io_error)?;

        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                let mut holder = String::new();
                // Ignore read failures because the `Held` error is still useful without the process ID.
                let _ = file.read_to_string(&mut holder);
                let process_id = holder.parse().ok();
                return Err(LockError::Held { process_id });
            }
            Err(TryLockError::Error(error)) => return Err(io_error(error)),
        }

        Ok(Self { file })
    }

    /// Records this process's ID in the file, for the error of a client that waits for the lock in vain.
    pub fn record_process(&mut self) {
        // This fails on a full disk, which must not keep a client from connecting, because the client may be
        // about to delete something.
        let _ = self
            .file
            .set_len(0)
            .and_then(|()| write!(self.file, "{}", std::process::id()));
    }
}
