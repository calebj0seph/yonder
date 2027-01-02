//! The state directory holding the files the daemon keeps between commands.

use std::{
    fs::{self, File, TryLockError},
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use etcetera::BaseStrategy;
use tokio::time::sleep;

use super::DaemonError;
#[cfg(windows)]
use crate::windows::security::{
    convert_string_security_descriptor_to_security_descriptor, get_security_descriptor_dacl,
    set_security_info,
};

#[cfg(test)]
mod tests;

/// State directory for the daemon. Only the current user can access it while a daemon is running.
pub struct StateDirectory(PathBuf);

impl StateDirectory {
    /// Returns the user's state directory, creating it if missing (`%LOCALAPPDATA%\yonder` on Windows, or
    /// `yonder` in the XDG state directory elsewhere).
    pub fn prepare() -> Result<Self, DaemonError> {
        let strategy = etcetera::choose_base_strategy()?;
        // Windows has no separate state directory, and its local cache directory does not roam.
        let parent = strategy.state_dir().unwrap_or_else(|| strategy.cache_dir());
        Self::at(parent.join("yonder"))
    }

    pub(super) fn at(path: PathBuf) -> Result<Self, DaemonError> {
        let directory = Self(path);
        match directory.create() {
            Ok(()) => Ok(directory),
            Err(source) => Err(directory.error(source)),
        }
    }

    /// Creates the directory and rejects an existing one that is not private to the current user.
    #[cfg(unix)]
    fn create(&self) -> io::Result<()> {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt};

        let mut builder = fs::DirBuilder::new();
        builder.recursive(true).mode(0o700).create(&self.0)?;

        let metadata = fs::metadata(&self.0)?;
        let user = rustix::process::geteuid().as_raw();
        let is_private = metadata.uid() == user && metadata.mode() & 0o077 == 0;
        if !is_private {
            let message = "the directory belongs to another user, or other users can access it";
            return Err(io::Error::other(message));
        }

        // File modes do not override an ACL inherited from a parent directory. Removing any ACL on this
        // directory also prevents other users from reaching older files inside it that still carry their own
        // ACL.
        #[cfg(target_os = "macos")]
        crate::unix::remove_access_list(&File::open(&self.0)?)?;
        Ok(())
    }

    /// Creates the directory, which [`Self::restrict`] makes private.
    #[cfg(windows)]
    fn create(&self) -> io::Result<()> {
        fs::create_dir_all(&self.0)
    }

    /// Restricts the directory and files created in it afterwards to the current user. Older files can still
    /// keep their own access rules.
    ///
    /// Without this, the directory inherits the access rules of the user's profile, which some programs allow
    /// other accounts to read.
    #[cfg(windows)]
    pub fn restrict(&self) -> io::Result<()> {
        let user = crate::windows::current_user()?;
        // `OW` is whoever owns the file. Without an explicit `OW` entry, that user can always change the file's
        // access rules.
        let rules = format!("D:(A;OICI;RC;;;OW)(A;OICI;FA;;;{user})");
        let descriptor = convert_string_security_descriptor_to_security_descriptor(&rules)?;
        set_security_info(&self.0, &get_security_descriptor_dacl(&descriptor)?)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    pub fn endpoint(&self) -> PathBuf {
        self.0.join("daemon.json")
    }

    pub fn log(&self) -> PathBuf {
        self.0.join("daemon.log")
    }

    pub fn registry(&self) -> PathBuf {
        self.0.join("syncs.json")
    }

    /// The directory with a [cache](crate::sync::scan) for each sync.
    pub fn caches(&self) -> PathBuf {
        self.0.join("scan-cache")
    }

    /// Acquires the exclusive lock a daemon holds for its lifetime, or returns `None` if a daemon is already
    /// running.
    pub async fn lock(&self) -> Result<Option<File>, DaemonError> {
        let file = self.lock_file()?;
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(Some(file)),
                Err(TryLockError::WouldBlock) if self.has_daemon()? => return Ok(None),
                // A command briefly held the shared lock while checking whether a daemon was running.
                Err(TryLockError::WouldBlock) => sleep(Duration::from_millis(1)).await,
                Err(TryLockError::Error(error)) => return Err(self.error(error)),
            }
        }
    }

    /// Waits for the exclusive lock that a command holds while it starts the daemon.
    pub async fn lock_start(&self) -> Result<File, DaemonError> {
        let file = self.start_lock_file()?;
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(file),
                Err(TryLockError::WouldBlock) => sleep(Duration::from_millis(10)).await,
                Err(TryLockError::Error(error)) => return Err(self.error(error)),
            }
        }
    }

    /// Returns whether a command is starting the daemon. Several processes can check concurrently because each
    /// takes a shared lock.
    pub fn is_starting(&self) -> Result<bool, DaemonError> {
        match self.start_lock_file()?.try_lock_shared() {
            Ok(()) => Ok(false),
            Err(TryLockError::WouldBlock) => Ok(true),
            Err(TryLockError::Error(error)) => Err(self.error(error)),
        }
    }

    fn start_lock_file(&self) -> Result<File, DaemonError> {
        // `File::create` would empty another file if the name is a link to it.
        let mut options = File::options();
        options.write(true).create(true).truncate(false);
        options
            .open(self.0.join("start.lock"))
            .map_err(|error| self.error(error))
    }

    /// Returns whether a daemon holds the lock. Several commands can check concurrently because each takes a
    /// shared lock.
    pub fn has_daemon(&self) -> Result<bool, DaemonError> {
        match self.lock_file()?.try_lock_shared() {
            Ok(()) => Ok(false),
            Err(TryLockError::WouldBlock) => Ok(true),
            Err(TryLockError::Error(error)) => Err(self.error(error)),
        }
    }

    fn lock_file(&self) -> Result<File, DaemonError> {
        File::create(self.0.join("daemon.lock")).map_err(|error| self.error(error))
    }

    pub(super) fn error(&self, source: io::Error) -> DaemonError {
        DaemonError::StateDirectory {
            path: self.0.clone(),
            source,
        }
    }
}
