//! Creating symlinks in tests. `tests/ssh.rs` includes this file too.

use std::path::Path;
#[cfg(windows)]
use std::path::PathBuf;

/// Creates a symlink, replacing `/` in `target` with the separator of the operating system. Returns `false`
/// if Windows does not allow it, in which case the test cannot run.
#[cfg(windows)]
pub fn symlink(target: impl AsRef<Path>, link: &Path) -> bool {
    use std::os::windows::fs::{symlink_dir, symlink_file};

    use winsafe::co::ERROR;

    let target: PathBuf = target.as_ref().components().collect();
    let is_directory = !target.has_root() && link.with_file_name(&target).is_dir();
    let created = if is_directory {
        symlink_dir(target, link)
    } else {
        symlink_file(target, link)
    };

    let is_refused = created
        .as_ref()
        .is_err_and(|error| error.raw_os_error() == Some(ERROR::PRIVILEGE_NOT_HELD.raw() as i32));
    // GitHub sets `CI`, and its machines allow symlinks.
    if is_refused && std::env::var_os("CI").is_none() {
        eprintln!("skipped, because only an administrator or developer mode can create symlinks");
        return false;
    }

    created.unwrap();
    true
}

#[cfg(unix)]
pub fn symlink(target: impl AsRef<Path>, link: &Path) -> bool {
    std::os::unix::fs::symlink(target, link).unwrap();
    true
}
