//! Platform-specific file operations used by the server.
//!
//! Path operations take an open directory and a name inside it and (on real server platforms) do not follow
//! symlinks, so another process replacing a directory with a symlink cannot redirect us elsewhere.

use std::io;
#[cfg(has_server)]
use std::{fs, path::Path};

use crate::sync::index::Executable;
pub use crate::sync::source::Kind;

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

/// Metadata reported by the file system for an entry without reading its content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    pub kind: Kind,
    pub size: u64,

    /// Modification time in nanoseconds since the Unix epoch.
    pub modified: i128,

    /// Time the entry's content, permissions or names last changed, in nanoseconds since the Unix epoch. No
    /// program can set it directly. Falls back to `modified` on platforms that do not report it.
    pub changed: i128,

    pub inode: u64,

    /// Whether the server user can change the mode through an open descriptor, affecting only this name (a
    /// file can have other hard links outside the sync).
    pub has_own_mode: bool,

    /// Permission bits (`0o777`), excluding special bits such as setuid and setgid. `None` on platforms
    /// without Unix permissions.
    pub mode: Option<u32>,

    /// Whether the server user can execute a file. For a file owned by this user, only `0o100` decides.
    /// `None` on platforms without Unix permissions.
    pub is_executable: Option<bool>,

    /// ID of the mount holding the entry. Two mounts of the same file system have different IDs.
    pub mount: u64,
}

impl Status {
    /// Returns whether the next edit of the file is sure to change `modified`, unless a program sets that
    /// time itself. The same metadata then means the same content.
    ///
    /// An edit sets `modified` to the time of the file system's clock, which can move in steps of up to a
    /// second. If `changed` is later than `modified`, the clock has already passed `modified`. If both are
    /// equal, or `modified` is in the future, an edit can still get the same time and go unnoticed.
    ///
    /// A comparison of all files uses the age of each file instead (`settled_time` in `check`), which works on
    /// systems without `changed` too.
    pub fn is_settled(&self) -> bool {
        self.changed > self.modified
    }

    /// Returns whether the entry's executable state satisfies `wanted`.
    pub fn is_executable_as(&self, wanted: Executable) -> bool {
        self.is_executable.is_none_or(|is| fits(is, wanted))
    }

    /// Returns the mode needed to make the file match `wanted`, or `None` if it already does.
    pub fn changed_mode(&self, wanted: Executable) -> Option<u32> {
        let mode = self.mode.filter(|_| !self.is_executable_as(wanted))?;

        // Keep owner read permission so Yonder can read the file later to detect external changes.
        Some(with_executable(mode | 0o400, wanted))
    }
}

fn fits(is_executable: bool, wanted: Executable) -> bool {
    match wanted {
        Executable::Yes => is_executable,
        Executable::No => !is_executable,
        Executable::NotSpecified => true,
    }
}

/// Returns permissions making a file executable for everyone who can read it, or for nobody. If `0o100`
/// already matches `wanted` (as in git), returns `mode` unchanged.
pub fn with_executable(mode: u32, wanted: Executable) -> u32 {
    if fits(mode & 0o100 != 0, wanted) {
        mode
    } else if wanted == Executable::Yes {
        mode | ((mode & 0o444) >> 2)
    } else {
        mode & !0o111
    }
}

/// Returns whether the file system of the data root `root` treats names that differ only in capitals as the
/// same. Creates `.yonder` in it if necessary. Can take a path, because `root::prepare` has refused a data
/// root in which other users can write.
#[cfg(has_server)]
pub fn detect_ignored_case(root: &Path) -> io::Result<bool> {
    fs::create_dir_all(root.join(".yonder"))?;
    fs::exists(root.join(".YONDER"))
}

/// Returns whether `error` indicates that the disk or user quota is full.
pub fn is_disk_full(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
    )
}
