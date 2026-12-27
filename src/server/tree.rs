//! Deleting a directory with everything in it.

use std::{io, path::Path};

use cap_std::fs::Dir;

#[cfg(test)]
mod tests;
#[cfg(has_server)]
mod walk;

/// Deletes whatever has the name `name` in `parent`, and returns whether there was anything.
///
/// A link is deleted and never followed. When something is mounted in the directory, or when the user
/// cannot read a part of it, we find that before we delete anything.
pub fn remove(parent: &Dir, name: &Path) -> io::Result<bool> {
    let metadata = match parent.symlink_metadata(name) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        metadata => metadata?,
    };
    if metadata.is_dir() {
        #[cfg(has_server)]
        walk::remove(parent, name)?;
        // Only tests delete anything on such a system.
        #[cfg(not(has_server))]
        parent.remove_dir_all(name)?;
    } else {
        parent.remove_file(name)?;
    }
    Ok(true)
}
