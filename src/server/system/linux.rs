//! What only Linux does in this way.

use std::{fs, io, os::fd::AsFd};

use cap_std::fs::Dir;
use rustix::{
    fs::{Access, AtFlags, StatxFlags, StatxTimestamp, accessat, makedev, statx},
    io::Errno,
    path::Arg,
};

use super::unix::Raw;
use crate::protocol::message::DirectoryId;

pub const BOOT_ID: &str = "/proc/sys/kernel/random/boot_id";

pub fn boot_id() -> Option<String> {
    fs::read_to_string(BOOT_ID)
        .ok()
        .map(|id| id.trim_end().to_owned())
        // A container can cover the file with an empty one.
        .filter(|id| !id.is_empty())
}

pub fn directory_id(directory: &Dir) -> io::Result<DirectoryId> {
    let wanted = StatxFlags::BASIC_STATS | StatxFlags::BTIME;
    let status = statx(directory, "", AtFlags::EMPTY_PATH, wanted)?;
    let has_time = status.stx_mask & StatxFlags::BTIME.bits() != 0;
    let created_at = (status.stx_btime.tv_sec, status.stx_btime.tv_nsec);
    Ok(DirectoryId {
        device: makedev(status.stx_dev_major, status.stx_dev_minor),
        inode: status.stx_ino,
        created_at: has_time.then_some(created_at),
    })
}

/// Reads what the system says about a name in a directory, or about the open file itself when the name is empty.
pub fn read_raw(directory: impl AsFd, name: impl Arg) -> io::Result<Raw> {
    let flags = AtFlags::EMPTY_PATH | AtFlags::SYMLINK_NOFOLLOW | AtFlags::NO_AUTOMOUNT;
    let wanted = StatxFlags::BASIC_STATS | StatxFlags::MNT_ID;
    let status = match statx(directory, name, flags, wanted) {
        Ok(status) if status.stx_mask & StatxFlags::MNT_ID.bits() != 0 => status,
        // Without the sandbox, the kernel can be too old.
        Ok(_) | Err(Errno::NOSYS) => {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "the server's kernel does not say what is mounted, which Linux does since 5.8",
            ));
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
        // The device number would not do, because a bind mount can come from the same file system.
        mount: status.stx_mnt_id,
    })
}

/// Whether we can run a file of another user.
pub fn can_run(directory: impl AsFd, name: impl Arg, _raw: &Raw) -> bool {
    // Access control lists decide too, which only the kernel knows for certain.
    let flags = AtFlags::EACCESS | AtFlags::SYMLINK_NOFOLLOW;
    accessat(directory, name, Access::EXEC_OK, flags).is_ok()
}
