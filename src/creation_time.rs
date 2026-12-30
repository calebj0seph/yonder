//! When a file or a directory was created, which tells it from a later one with the same number.
//!
//! On Linux, we ask the kernel ourselves, because the standard library does not know the time in a build with
//! musl.

use std::{fs::File, path::Path, time::SystemTime};

#[cfg(all(test, not(target_env = "musl")))]
mod tests;

/// Returns the time for what is at a path, or `None` when the file system does not say.
#[cfg(not(target_os = "linux"))]
pub fn at(path: &Path) -> Option<SystemTime> {
    path.metadata().ok()?.created().ok()
}

/// Returns the time for what is open, or `None` when the file system does not say.
#[cfg(not(target_os = "linux"))]
pub fn of(file: &File) -> Option<SystemTime> {
    file.metadata().ok()?.created().ok()
}

/// Returns the time for what is at a path, or `None` when the file system does not say.
#[cfg(target_os = "linux")]
pub fn at(path: &Path) -> Option<SystemTime> {
    to_time(ask(rustix::fs::CWD, path).ok()??)
}

/// Returns the time for what is open, or `None` when the file system does not say.
#[cfg(target_os = "linux")]
pub fn of(file: &File) -> Option<SystemTime> {
    to_time(ask(file, "").ok()??)
}

/// Returns the seconds since 1970 and the nanoseconds for a path in a directory, or for the open file itself when
/// the path is empty.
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
