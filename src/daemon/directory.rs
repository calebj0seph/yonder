//! The state directory, which holds what the daemon keeps between commands.

use std::{
    fs::{self, File, TryLockError},
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use etcetera::BaseStrategy;
use tokio::time::sleep;

use super::DaemonError;

#[cfg(test)]
mod tests;

/// The directory. Only the current user can access it while a daemon runs.
pub struct StateDirectory(PathBuf);

impl StateDirectory {
    /// Returns the user's state directory, and creates it when it is missing. It is
    /// `%LOCALAPPDATA%\yonder` on Windows, and `yonder` in the XDG state directory elsewhere.
    pub fn prepare() -> Result<Self, DaemonError> {
        let strategy = etcetera::choose_base_strategy()?;
        // Windows has no state directory. Its cache directory is the one that does not roam.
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

    /// Creates the directory, and refuses one that is not private.
    #[cfg(unix)]
    fn create(&self) -> io::Result<()> {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt};

        let mut builder = fs::DirBuilder::new();
        builder.recursive(true).mode(0o700).create(&self.0)?;
        let metadata = fs::metadata(&self.0)?;
        let user = rustix::process::geteuid().as_raw();
        if metadata.uid() == user && metadata.mode() & 0o077 == 0 {
            Ok(())
        } else {
            let message = "it belongs to another user, or other users can access it";
            Err(io::Error::other(message))
        }
    }

    /// Creates the directory, which [`Self::restrict`] makes private.
    #[cfg(windows)]
    fn create(&self) -> io::Result<()> {
        fs::create_dir_all(&self.0)
    }

    /// Gives access to the directory and to every file created in it from now on to the current user
    /// only. Older files can keep rules of their own.
    ///
    /// The directory would otherwise inherit the rules of the user's profile, and some programs let
    /// other accounts read that.
    #[cfg(windows)]
    pub fn restrict(&self) -> io::Result<()> {
        let windows = std::env::var_os("SystemRoot").unwrap_or_else(|| r"C:\Windows".into());
        let program = Path::new(&windows).join(r"System32\icacls.exe");
        let user = format!("*{}:(OI)(CI)F", crate::windows::current_user()?);
        // `S-1-3-4` stands for the account that owns a file. Without this rule, that account could
        // always change the file's rules.
        let owner = "*S-1-3-4:(OI)(CI)(RC)";
        // The second run keeps rules that name another account, so the first one removes them.
        for arguments in [
            &["/reset"][..],
            &["/inheritance:r", "/grant:r", &user, owner],
        ] {
            let mut command = std::process::Command::new(&program);
            let output = command.arg(&self.0).args(arguments).output()?;
            if !output.status.success() {
                let message = "`icacls` could not change who can access it";
                return Err(io::Error::other(message));
            }
        }
        Ok(())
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
        self.0.join("indexes")
    }

    /// Takes the lock that a daemon holds from its start to its end, or returns `None` when there
    /// is a daemon.
    pub async fn lock(&self) -> Result<Option<File>, DaemonError> {
        let file = self.lock_file()?;
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(Some(file)),
                Err(TryLockError::WouldBlock) if self.has_daemon()? => return Ok(None),
                // A command was looking for a daemon at that moment.
                Err(TryLockError::WouldBlock) => sleep(Duration::from_millis(1)).await,
                Err(TryLockError::Error(error)) => return Err(self.error(error)),
            }
        }
    }

    /// Returns whether a daemon holds the lock. Several commands can look at the same time, because
    /// they share the lock.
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
