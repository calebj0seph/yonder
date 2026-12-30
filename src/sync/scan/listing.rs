//! Detecting when a directory listing can miss an entry that existed throughout the scan.
//!
//! Many programs save a file by renaming a new file over it. On some file systems, such as `btrfs`, a
//! directory listing taken during that rename can omit both the old and new files. Without checking for
//! this, we would mistake the file for deleted and delete it on the servers.

use std::{ffi::OsString, fs, io, path::Path, time::Duration};

use crate::sync::source::nanoseconds;

/// Margin longer than the timestamp granularity of local Linux file systems, because changes within the same
/// timestamp step do not advance `ctime`.
pub const TIME_STEP: Duration = Duration::from_millis(20);

/// Entry names read from a directory.
pub struct Listing {
    pub names: Vec<OsString>,

    /// Whether the directory had settled before listing and did not change during it, so `names` includes
    /// every entry.
    pub is_complete: bool,
}

/// Returns the directory's last status-change time (`ctime`) in nanoseconds since 1970.
#[cfg(unix)]
pub fn changed(directory: &Path) -> io::Result<i128> {
    use std::os::unix::fs::MetadataExt;

    let metadata = fs::metadata(directory)?;
    // Unlike modification time, programs cannot forge `ctime`.
    Ok(i128::from(metadata.ctime()) * 1_000_000_000 + i128::from(metadata.ctime_nsec()))
}

/// Always returns `0` on non-Unix systems, because NTFS does not omit a file while another replaces it.
#[cfg(not(unix))]
pub fn changed(_directory: &Path) -> io::Result<i128> {
    Ok(0)
}

pub fn list(directory: &Path) -> io::Result<Listing> {
    let before = changed(directory)?;
    let age = nanoseconds(std::time::SystemTime::now()) - before;

    let names = fs::read_dir(directory)?.map(|entry| Ok(entry?.file_name()));
    let names = names.collect::<io::Result<_>>()?;

    Ok(Listing {
        names,
        // Use `unsigned_abs` so a timestamp left in the future by a clock step backwards still counts as
        // settled.
        is_complete: age.unsigned_abs() >= TIME_STEP.as_nanos() && changed(directory)? == before,
    })
}
