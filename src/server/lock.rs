//! The lock on the data root, which one client at a time can hold.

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

/// The longest wait for another client's lock. A connection that dropped without notice keeps its
/// lock until its server process has heard nothing for
/// [`SILENCE_LIMIT`](crate::transport::link::SILENCE_LIMIT), so the wait must be longer than that.
pub const LOCK_TIME_LIMIT: Duration = Duration::from_secs(20);

const RETRY_INTERVAL: Duration = Duration::from_millis(100);

/// The reason that the lock could not be taken.
#[derive(Debug, thiserror::Error)]
pub enum LockError {
    #[error(
        "another client has used the data root for the last {limit} seconds{}",
        .process_id.map(|id| format!(", through process {id}")).unwrap_or_default(),
        limit = LOCK_TIME_LIMIT.as_secs()
    )]
    Held { process_id: Option<u32> },
    #[error("could not lock the data root with `{}`: {source}", .path.display())]
    Io { path: PathBuf, source: io::Error },
}

/// Shows that this process holds the lock. Dropping it releases the lock, and the kernel does so
/// when the process ends in any way.
#[derive(Debug)]
pub struct RootLock {
    file: File,
}

impl Drop for RootLock {
    fn drop(&mut self) {
        // Closing the file is not enough while another process has a copy of it, as one that this process is just
        // starting has until its program runs.
        let _ = self.file.unlock();
    }
}

impl RootLock {
    /// Takes the lock, and waits up to [`LOCK_TIME_LIMIT`] for another client to release it.
    pub async fn take(root: &Path) -> Result<Self, LockError> {
        let deadline = Instant::now() + LOCK_TIME_LIMIT;
        loop {
            let root = root.to_owned();
            // On this thread, a slow disk would stop the pings.
            let attempt = spawn_blocking(move || Self::try_take(&root)).await;
            match attempt.expect("an attempt does not panic") {
                Err(LockError::Held { .. }) if Instant::now() < deadline => {
                    sleep(RETRY_INTERVAL).await;
                }
                result => return result,
            }
        }
    }

    /// Takes the lock on `.yonder/lock`, a file that holds the ID of the last process to do so.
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
                // Without the ID, the error still says what is wrong.
                let _ = file.read_to_string(&mut holder);
                let process_id = holder.parse().ok();
                return Err(LockError::Held { process_id });
            }
            Err(TryLockError::Error(error)) => return Err(io_error(error)),
        }
        // On a full disk, this fails. A client must still get in, because it could delete something there.
        let _ = file
            .set_len(0)
            .and_then(|()| write!(file, "{}", std::process::id()));
        Ok(Self { file })
    }
}
