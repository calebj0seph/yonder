//! Recursive deletion of a directory tree.

use std::{io, path::Path};

use cap_std::fs::Dir;

#[cfg(test)]
mod tests;
#[cfg(has_server)]
mod walk;

/// Deletes whatever exists at `name` in `parent` (recursively for a directory), returning whether anything
/// was there.
///
/// Symlinks are deleted rather than followed. On server platforms (`has_server`), the tree is checked for
/// mount points and unreadable subdirectories before anything is deleted.
pub fn remove(parent: &Dir, name: &Path) -> io::Result<bool> {
    let metadata = match parent.symlink_metadata(name) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        metadata => metadata?,
    };

    if metadata.is_dir() {
        #[cfg(has_server)]
        walk::remove(parent, name)?;
        // On non-server platforms, only tests call this.
        #[cfg(not(has_server))]
        parent.remove_dir_all(name)?;
    } else {
        parent.remove_file(name)?;
    }

    Ok(true)
}
