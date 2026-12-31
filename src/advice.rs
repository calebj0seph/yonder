//! Advice messages for starting a sync.
//!
//! Deleting a watched sync's local directory also deletes its server copies, including files that exist
//! only on the servers, unless the sync has `--keep-remote`. A user who chose `--no-watch` must therefore
//! never be told to start watching, so every such message comes from here.

use crate::sync::name::SyncName;

#[cfg(test)]
mod tests;

/// Returns the `yonder sync start` command for `name`, adding `--no-watch` when `is_watched` is false.
pub fn start_command(name: &SyncName, is_watched: bool) -> String {
    let option = if is_watched { "" } else { " --no-watch" };
    format!("yonder sync start {name}{option}")
}

/// Returns advice on starting `name` when we do not know whether the user wants automatic copying.
pub fn how_to_start(name: &SyncName) -> String {
    format!(
        "Start the sync with `{}`, or with `{}` if you only want commands to copy changes. While Yonder \
         watches the sync, deleting its local directory also deletes the sync on every server, including \
         files that exist only on the servers, unless the sync has `--keep-remote`.",
        start_command(name, true),
        start_command(name, false)
    )
}
