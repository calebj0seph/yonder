//! Moments inside a scan and a flush at which a test can do something, as another program could.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Moment {
    /// A scan has found something with the name of `.yonderignore`.
    IgnoreFileFound,
    /// The content of a file has just been read, and the size and the time come next.
    FileRead,
    /// The server is changing the files of a sync, and its index does not have the changes yet.
    Uncommitted,
    /// Any other moment.
    Between,
}

type Action = Arc<dyn Fn(Moment) + Send + Sync>;

/// What happens at each moment of the work in a synced directory, by the path of the directory.
static ACTIONS: Mutex<BTreeMap<PathBuf, Action>> = Mutex::new(BTreeMap::new());

pub fn set(directory: &Path, action: Option<Action>) {
    let mut actions = ACTIONS.lock().unwrap();
    match action {
        Some(action) => actions.insert(directory.to_owned(), action),
        None => actions.remove(directory),
    };
}

/// Says that such a moment has come.
pub fn reach(directory: &Path, moment: Moment) {
    let action = ACTIONS.lock().unwrap().get(directory).cloned();
    if let Some(action) = action {
        action(moment);
    }
}
