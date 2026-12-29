//! The operations on files in which the systems differ.
//!
//! Every operation takes an open directory and a name in it, and follows no link. Another process that
//! replaces a directory by a link can therefore not lead us somewhere else.

use std::io;

use crate::sync::index::Executable;

#[cfg(all(has_server, target_os = "linux"))]
mod linux;
#[cfg(all(has_server, target_os = "macos"))]
mod macos;
#[cfg(not(has_server))]
mod portable;
#[cfg(test)]
mod tests;
#[cfg(has_server)]
mod unix;

#[cfg(not(has_server))]
pub use portable::*;
#[cfg(has_server)]
pub use unix::*;

/// What the file system says about a file without reading it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    pub kind: Kind,
    pub size: u64,
    /// The modification time in nanoseconds since 1970.
    pub modified: i128,
    /// When something last changed the content, the permissions or the names of a file, in the same unit. No
    /// program can set it. On a system that does not say it, this is the modification time.
    pub changed: i128,
    pub inode: u64,
    /// Whether the user can change the mode through the open file, and changes it only for this name. A file can
    /// have other names outside of the sync.
    pub has_own_mode: bool,
    /// The permissions, without the bits that run a program as another user. `None` on a system that has
    /// none.
    pub mode: Option<u32>,
    /// Whether the user can run a file. For a file of the user, only `0o100` decides. `None` on a system without
    /// permissions.
    pub is_executable: Option<bool>,
    /// The ID of the mount that holds the file. Two mounts of one file system have different IDs.
    pub mount: u64,
}

impl Status {
    /// Whether a file is executable or not as the client wants it.
    pub fn is_executable_as(&self, wanted: Executable) -> bool {
        self.is_executable.is_none_or(|is| fits(is, wanted))
    }

    /// Returns the permissions that a file needs to be as the client wants it, or `None` when it is.
    pub fn changed_mode(&self, wanted: Executable) -> Option<u32> {
        let mode = self.mode.filter(|_| !self.is_executable_as(wanted))?;
        // Yonder has to read the file later, to see whether something changed it.
        Some(with_executable(mode | 0o400, wanted))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    File,
    Directory,
    Symlink,
    /// A socket, a named pipe or a device.
    Special,
}

fn fits(is_executable: bool, wanted: Executable) -> bool {
    match wanted {
        Executable::Yes => is_executable,
        Executable::No => !is_executable,
        Executable::NotSpecified => true,
    }
}

/// Returns the permissions that make a file executable for everyone who may read it, or for nobody.
/// Permissions that already say what the client wants stay as they are, for which only `0o100` decides, as in git.
pub fn with_executable(mode: u32, wanted: Executable) -> u32 {
    if fits(mode & 0o100 != 0, wanted) {
        mode
    } else if wanted == Executable::Yes {
        mode | ((mode & 0o444) >> 2)
    } else {
        mode & !0o111
    }
}

/// Whether an error says that there is no space left, or none that the user may still use.
pub fn is_disk_full(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
    )
}
