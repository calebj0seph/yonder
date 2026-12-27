//! Finding out whether the listing of a directory can lack something that was there all the time.
//!
//! Many programs save a file by moving a new one into its place. On some file systems, such as `btrfs`, a
//! listing at that moment has neither the old file nor the new one. We would then take the file for
//! deleted, and delete it on the servers.

use std::{ffi::OsString, fs, io, path::Path, time::Duration};

use crate::sync::source::nanoseconds;

/// Longer than the step between two times of a local Linux file system. A change within the same step
/// does not show.
pub const TIME_STEP: Duration = Duration::from_millis(20);

/// The names in a directory.
pub struct Listing {
    pub names: Vec<OsString>,
    /// Whether nothing changed in the directory meanwhile, so that the list has every name.
    pub is_complete: bool,
}

/// Returns the time at which something in a directory changed last.
#[cfg(unix)]
pub fn changed(directory: &Path) -> io::Result<i128> {
    use std::os::unix::fs::MetadataExt;

    let metadata = fs::metadata(directory)?;
    // Unlike the modification time, no program can set this one.
    Ok(i128::from(metadata.ctime()) * 1_000_000_000 + i128::from(metadata.ctime_nsec()))
}

/// `NTFS` also lists a file that another one replaces, so nothing asks for the time on Windows.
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
        // Someone can have set the clock back, so a time in the future is an old one.
        is_complete: age.unsigned_abs() >= TIME_STEP.as_nanos() && changed(directory)? == before,
    })
}
