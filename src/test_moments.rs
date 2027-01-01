//! Hooks inside scans and flushes where a test can interleave actions, simulating another program.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Moment {
    /// A scan has found something named `.yonderignore`.
    IgnoreFileFound,
    /// A scan has listed all directories and not read any file yet.
    Listed,
    /// A file's content has just been read, before its size and modification time are checked again.
    FileRead,
    /// The server is applying changes to a sync's files, before its index records them.
    Uncommitted,
    /// Any other moment.
    Between,
}

type Action = Arc<dyn Fn(Moment) + Send + Sync>;

/// Callbacks registered for each synced directory path.
static ACTIONS: Mutex<BTreeMap<PathBuf, Action>> = Mutex::new(BTreeMap::new());

pub fn set(directory: &Path, action: Option<Action>) {
    let mut actions = ACTIONS.lock().unwrap();
    match action {
        Some(action) => actions.insert(directory.to_owned(), action),
        None => actions.remove(directory),
    };
}

/// Signals that `moment` has been reached for `directory`, running its registered callback if any.
pub fn reach(directory: &Path, moment: Moment) {
    let action = ACTIONS.lock().unwrap().get(directory).cloned();
    if let Some(action) = action {
        action(moment);
    }
}

/// The operating system's error when this process may not open more files.
pub const TOO_MANY_OPEN_FILES: i32 = if cfg!(windows) { 4 } else { 24 };

/// Operating system errors for access to a path. All tests share them, so a test needs a path of its own.
static FAILED_ACCESS: Mutex<BTreeMap<String, i32>> = Mutex::new(BTreeMap::new());

/// Makes each look at `path` in a synced directory fail with `error`, or lets them succeed again. For the
/// path of a server index inside `.yonder`, this applies to each change of the index.
pub fn fail_access(path: &str, error: Option<i32>) {
    let mut failed = FAILED_ACCESS.lock().unwrap();
    match error {
        Some(error) => failed.insert(path.to_owned(), error),
        None => failed.remove(path),
    };
}

/// Returns the error that a test wants for access to `path`, if any.
pub fn fail_if_requested(path: &str) -> std::io::Result<()> {
    match FAILED_ACCESS.lock().unwrap().get(path) {
        Some(error) => Err(std::io::Error::from_raw_os_error(*error)),
        None => Ok(()),
    }
}
