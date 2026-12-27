//! The operations on files in which the systems differ.
//!
//! Every operation takes an open directory and a name in it, and follows no link. Another process that
//! replaces a directory by a link can therefore not lead us somewhere else.

use std::io;

#[cfg(has_server)]
mod linux;
#[cfg(not(has_server))]
mod portable;
#[cfg(test)]
mod tests;

#[cfg(has_server)]
pub use linux::*;
#[cfg(not(has_server))]
pub use portable::*;

/// What the file system says about a file without reading it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    pub kind: Kind,
    pub size: u64,
    /// The modification time in nanoseconds since 1970.
    pub modified: i128,
    pub inode: u64,
    /// The permissions, without the bits that run a program as another user.
    pub mode: u32,
    /// The ID of the mount that holds the file. Two mounts of one file system have different IDs.
    pub mount: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    File,
    Directory,
    Symlink,
    /// A socket, a named pipe or a device.
    Special,
}

/// Describes an error, with what to do about a full disk.
pub fn explain(error: &io::Error) -> String {
    if is_disk_full(error) {
        format!("{error}. Free some space on the server, and run the same command again")
    } else {
        error.to_string()
    }
}

/// Whether an error says that there is no space left, or none that the user may still use.
pub fn is_disk_full(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
    )
}
