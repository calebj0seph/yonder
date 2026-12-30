//! Hooks inside scans and flushes where a test can interleave actions, simulating another program.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Moment {
    /// A scan has found something named `.yonderignore`.
    IgnoreFileFound,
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
