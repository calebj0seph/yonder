//! File and directory creation times, used to distinguish a file or directory from a later one that
//! reused the same inode or file index.
//!
//! On Linux, we call `statx` directly, because the standard library does not report creation times in
//! musl builds.

use std::{fs::File, path::Path, time::SystemTime};

#[cfg(all(test, not(target_env = "musl")))]
mod tests;

/// Returns the creation time of `path`, or `None` when the file system does not report it or it cannot
/// be read.
#[cfg(not(target_os = "linux"))]
pub fn at(path: &Path) -> Option<SystemTime> {
    path.metadata().ok()?.created().ok()
}

/// Returns the creation time of an open `file`, or `None` when the file system does not report it or it
/// cannot be read.
#[cfg(not(target_os = "linux"))]
pub fn of(file: &File) -> Option<SystemTime> {
    file.metadata().ok()?.created().ok()
}

/// Returns the creation time of `path`, or `None` when the file system does not report it or it cannot
/// be read.
#[cfg(target_os = "linux")]
pub fn at(path: &Path) -> Option<SystemTime> {
    to_time(ask(rustix::fs::CWD, path).ok()??)
}

/// Returns the creation time of an open `file`, or `None` when the file system does not report it or it
/// cannot be read.
#[cfg(target_os = "linux")]
pub fn of(file: &File) -> Option<SystemTime> {
    to_time(ask(file, "").ok()??)
}

/// Returns the creation time as seconds since the Unix epoch and nanoseconds for `path` in `directory`,
/// or for `directory` itself when `path` is empty. Returns `Ok(None)` when the file system does not
/// report a creation time.
#[cfg(target_os = "linux")]
pub fn ask(
    directory: impl std::os::fd::AsFd,
    path: impl rustix::path::Arg,
) -> rustix::io::Result<Option<(i64, u32)>> {
    use rustix::fs::{AtFlags, StatxFlags, statx};

    let status = statx(directory, path, AtFlags::EMPTY_PATH, StatxFlags::BTIME)?;
    let has_time = status.stx_mask & StatxFlags::BTIME.bits() != 0;
    Ok(has_time.then_some((status.stx_btime.tv_sec, status.stx_btime.tv_nsec)))
}

#[cfg(target_os = "linux")]
fn to_time((seconds, nanoseconds): (i64, u32)) -> Option<SystemTime> {
    let since_1970 = std::time::Duration::new(seconds.try_into().ok()?, nanoseconds);
    Some(SystemTime::UNIX_EPOCH + since_1970)
}
