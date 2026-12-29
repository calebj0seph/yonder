//! What Yonder tells a user about starting a sync.
//!
//! A watched sync goes with its directory, and files that are only on a server go with it. A user who has chosen
//! not to watch must therefore never be told to start the sync with a watch, so every such text comes from here.

use crate::sync::name::SyncName;

#[cfg(test)]
mod tests;

/// Returns the command that starts a sync with a watch or without one.
pub fn start_command(name: &SyncName, is_watched: bool) -> String {
    let option = if is_watched { "" } else { " --no-watch" };
    format!("yonder sync start {name}{option}")
}

/// Says how to start a sync when we do not know whether the user wants it to be watched.
pub fn how_to_start(name: &SyncName) -> String {
    format!(
        "Start it with `{}`, or with `{}` if only commands should copy. While Yonder watches the directory, \
         deleting it also deletes the sync on every server, with files that are only there.",
        start_command(name, true),
        start_command(name, false)
    )
}
