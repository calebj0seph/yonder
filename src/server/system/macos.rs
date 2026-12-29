//! What only macOS does in this way.

use std::{io, os::fd::AsFd};

use cap_std::fs::Dir;
use rustix::{
    fs::{AtFlags, fstat, statat},
    path::Arg,
};

use super::unix::Raw;
use crate::{protocol::message::DirectoryId, unix::boot_session};

pub const BOOT_ID: &str = "kern.bootsessionuuid";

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

/// Reads what the system says about a name in a directory, or about the open file itself when the name is empty.
pub fn read_raw(directory: impl AsFd, name: impl Arg) -> io::Result<Raw> {
    let path = name.into_c_str()?;
    let status = if path.is_empty() {
        fstat(directory)?
    } else {
        statat(directory, &*path, AtFlags::SYMLINK_NOFOLLOW)?
    };
    let nanoseconds = |seconds, rest| i128::from(seconds) * 1_000_000_000 + i128::from(rest);
    Ok(Raw {
        mode: status.st_mode.into(),
        user: status.st_uid,
        link_count: status.st_nlink.into(),
        size: status.st_size as u64,
        modified: nanoseconds(status.st_mtime, status.st_mtime_nsec),
        changed: nanoseconds(status.st_ctime, status.st_ctime_nsec),
        inode: status.st_ino,
        // There are no bind mounts, so each mount has a device number of its own.
        mount: status.st_dev as u64,
    })
}
