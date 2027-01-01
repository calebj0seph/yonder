//! Detecting when a directory listing can miss an entry that existed throughout the scan.
//!
//! Many programs save a file by renaming a new file over it. On some file systems, such as `btrfs`, a
//! directory listing taken during that rename can omit both the old and new files. Without checking for
//! this, we would mistake the file for deleted and delete it on the servers.

use std::{
    ffi::OsString,
    io,
    path::Path,
    time::{Duration, SystemTime},
};

use super::{Root, directory};
use crate::sync::source::{Kind, nanoseconds};

/// Margin longer than the timestamp granularity of local Linux file systems, because changes within the same
/// timestamp step do not advance `ctime`.
pub const TIME_STEP: Duration = Duration::from_millis(20);

#[cfg(all(test, unix))]
mod tests;

/// Entries of a directory.
pub struct Listing {
    pub entries: Vec<(OsString, Kind)>,

    /// Whether the directory had settled before listing and did not change during it, so `entries` has all of
    /// them.
    pub is_complete: bool,
}

/// What tells whether a directory is still the one that we have listed. Always the same on Windows, because
/// NTFS does not omit a file while another replaces it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Status {
    /// Differs when another directory has taken the place of the listed one. That does not change the time of
    /// the directories inside.
    inode: u64,
    /// Last status-change time (`ctime`) in nanoseconds since 1970.
    changed: i128,
}

impl Status {
    #[cfg(unix)]
    pub fn of(directory: &Path) -> io::Result<Self> {
        use std::os::unix::fs::MetadataExt;

        let metadata = directory.metadata()?;
        Ok(Self {
            inode: metadata.ino(),
            // Unlike modification time, programs cannot forge `ctime`.
            changed: i128::from(metadata.ctime()) * 1_000_000_000
                + i128::from(metadata.ctime_nsec()),
        })
    }

    #[cfg(not(unix))]
    pub fn of(_directory: &Path) -> io::Result<Self> {
        Ok(Self::default())
    }

    /// Returns whether the directory, which now has the status `now`, can have other entries than when it was
    /// listed after `time` with this status.
    pub fn can_have_changed(self, now: Self, time: SystemTime) -> bool {
        // After the clock was set back, a new time can be earlier than `time`.
        now != self || now.changed >= nanoseconds(time - TIME_STEP)
    }
}

/// Lists the directory at `path` in `root`, whose place in the file system is `place`.
pub fn list(root: Root<'_>, path: &str, place: &Path) -> io::Result<Listing> {
    let before = Status::of(place)?;
    let age = nanoseconds(SystemTime::now()) - before.changed;

    let mut entries = Vec::new();
    directory::list(root, path, |entry| {
        // An entry whose kind we cannot find out has usually gone.
        if let Ok(kind) = entry.kind() {
            entries.push((entry.name().to_owned(), kind));
        }
    })?;

    Ok(Listing {
        entries,
        // Use `unsigned_abs` so a timestamp left in the future by a clock step backwards still counts as
        // settled.
        is_complete: age.unsigned_abs() >= TIME_STEP.as_nanos() && Status::of(place)? == before,
    })
}
