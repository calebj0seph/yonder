//! macOS-specific server system operations.

use std::{io, os::fd::AsFd, sync::LazyLock};

use cap_std::fs::Dir;
use rustix::{
    fs::{AtFlags, fstat, statat},
    path::Arg,
    process::{Gid, getgroups},
};

use super::unix::Raw;
use crate::{protocol::message::DirectoryId, unix::boot_session};

pub const BOOT_ID: &str = "kern.bootsessionuuid";

/// Groups of the user running the server.
static GROUPS: LazyLock<Vec<Gid>> = LazyLock::new(|| getgroups().unwrap_or_default());

pub fn boot_id() -> Option<String> {
    boot_session().ok()
}

pub fn directory_id(directory: &Dir) -> io::Result<DirectoryId> {
    let status = fstat(directory)?;
    Ok(DirectoryId {
        device: status.st_dev as u64,
        inode: status.st_ino,
        created_at: Some((status.st_birthtime, status.st_birthtime_nsec as u32)),
    })
}

/// Reads raw metadata for `name` inside `directory`, or for the open descriptor `directory` itself when
/// `name` is empty.
pub fn read_raw(directory: impl AsFd, name: impl Arg) -> io::Result<Raw> {
    let status = name.into_with_c_str(|name| {
        if name.is_empty() {
            fstat(directory)
        } else {
            statat(directory, name, AtFlags::SYMLINK_NOFOLLOW)
        }
    })?;

    let nanoseconds = |seconds, rest| i128::from(seconds) * 1_000_000_000 + i128::from(rest);
    Ok(Raw {
        mode: status.st_mode.into(),
        user: status.st_uid,
        group: status.st_gid,
        link_count: status.st_nlink.into(),
        size: status.st_size as u64,
        modified: nanoseconds(status.st_mtime, status.st_mtime_nsec),
        changed: nanoseconds(status.st_ctime, status.st_ctime_nsec),
        inode: status.st_ino,
        // macOS has no bind mounts, so every mount has its own device number.
        mount: status.st_dev as u64,
    })
}

/// Returns whether this process can execute a file owned by another user. Ignores access control lists.
pub fn can_run(_directory: impl AsFd, _name: impl Arg, raw: &Raw) -> bool {
    // In the sandbox, the kernel denies execute checks on every file because starting programs is blocked.
    let is_in_group = GROUPS.iter().any(|group| group.as_raw() == raw.group);
    let bit = if is_in_group { 0o010 } else { 0o001 };
    raw.mode & bit != 0
}
