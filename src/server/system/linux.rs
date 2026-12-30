//! Linux-specific server system operations.

use std::{fs, io, os::fd::AsFd};

use cap_std::fs::Dir;
use rustix::{
    fs::{Access, AtFlags, StatxFlags, StatxTimestamp, accessat, fstat, statx},
    io::Errno,
    path::Arg,
};

use super::unix::Raw;
use crate::{creation_time, protocol::message::DirectoryId};

pub const BOOT_ID: &str = "/proc/sys/kernel/random/boot_id";

pub fn boot_id() -> Option<String> {
    fs::read_to_string(BOOT_ID)
        .ok()
        .map(|id| id.trim_end().to_owned())
        // A container can replace this file with an empty one.
        .filter(|id| !id.is_empty())
}

pub fn directory_id(directory: &Dir) -> io::Result<DirectoryId> {
    let status = fstat(directory)?;
    Ok(DirectoryId {
        device: status.st_dev,
        inode: status.st_ino,
        created_at: creation_time::ask(directory, "")?,
    })
}

/// Reads raw metadata for `name` inside `directory`, or for the open descriptor `directory` itself when
/// `name` is empty.
pub fn read_raw(directory: impl AsFd, name: impl Arg) -> io::Result<Raw> {
    let flags = AtFlags::EMPTY_PATH | AtFlags::SYMLINK_NOFOLLOW | AtFlags::NO_AUTOMOUNT;
    let wanted = StatxFlags::BASIC_STATS | StatxFlags::MNT_ID;
    let status = match statx(directory, name, flags, wanted) {
        Ok(status) if status.stx_mask & StatxFlags::MNT_ID.bits() != 0 => status,
        // Without the sandbox, the kernel can be too old.
        Ok(_) | Err(Errno::NOSYS) => {
            let version = fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default();
            let message = format!(
                "Yonder needs Linux 5.8 or later, but this server runs {}, which does not report \
                 mount points",
                version.trim_end()
            );
            return Err(io::Error::new(io::ErrorKind::Unsupported, message));
        }
        Err(error) => return Err(error.into()),
    };

    let nanoseconds =
        |time: StatxTimestamp| i128::from(time.tv_sec) * 1_000_000_000 + i128::from(time.tv_nsec);
    Ok(Raw {
        mode: status.stx_mode.into(),
        user: status.stx_uid,
        link_count: status.stx_nlink.into(),
        size: status.stx_size,
        modified: nanoseconds(status.stx_mtime),
        changed: nanoseconds(status.stx_ctime),
        inode: status.stx_ino,
        // The device number is not enough, because a bind mount can come from the same file system.
        mount: status.stx_mnt_id,
    })
}

/// Returns whether this process can execute a file owned by another user.
pub fn can_run(directory: impl AsFd, name: impl Arg, _raw: &Raw) -> bool {
    // Access control lists also apply, which only the kernel knows for certain.
    let flags = AtFlags::EACCESS | AtFlags::SYMLINK_NOFOLLOW;
    accessat(directory, name, Access::EXEC_OK, flags).is_ok()
}
