//! The operations as the server uses them.

use std::{
    fs::File,
    io,
    os::{fd::AsFd, unix::fs::MetadataExt},
    sync::LazyLock,
};

use cap_std::fs::Dir;
use rustix::{
    fs::{
        Access, AtFlags, FileType, Mode, OFlags, RenameFlags, StatxFlags, StatxTimestamp, accessat,
        fchmod, fstatvfs, makedev, openat, readlinkat, renameat_with, statx, symlinkat,
    },
    io::Errno,
    path::Arg,
    process::geteuid,
};

use super::{Kind, Status};
use crate::protocol::message::DirectoryId;

pub use crate::sync::source::open_directory;

/// The user who runs the server, who can change the modes of all files as `root`.
static USER: LazyLock<u32> = LazyLock::new(|| geteuid().as_raw());

/// Returns `None` when nothing has the name.
pub fn status(directory: &Dir, name: &str) -> io::Result<Option<Status>> {
    match read_status(directory, name) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        status => status.map(Some),
    }
}

pub fn status_of_open(file: &File) -> io::Result<Status> {
    read_status(file, "")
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

/// Returns the ID of the mount that holds a file. An empty name stands for the open file itself.
///
/// The device number would not do, because a bind mount can come from the same file system.
pub fn mount_id(directory: impl AsFd, name: impl Arg + Copy) -> io::Result<u64> {
    Ok(read_status(directory, name)?.mount)
}

/// Returns the ID of the mount that holds a directory.
pub fn mount_of(directory: &Dir) -> io::Result<u64> {
    mount_id(directory, "")
}

/// Reads the status of a name in a directory, or of the open file itself when the name is empty.
fn read_status(directory: impl AsFd, name: impl Arg + Copy) -> io::Result<Status> {
    let flags = AtFlags::EMPTY_PATH | AtFlags::SYMLINK_NOFOLLOW | AtFlags::NO_AUTOMOUNT;
    let wanted = StatxFlags::BASIC_STATS | StatxFlags::MNT_ID;
    let status = match statx(&directory, name, flags, wanted) {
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
    let mode = u32::from(status.stx_mode);
    let nanoseconds =
        |time: StatxTimestamp| i128::from(time.tv_sec) * 1_000_000_000 + i128::from(time.tv_nsec);
    let kind = match FileType::from_raw_mode(mode) {
        FileType::RegularFile => Kind::File,
        FileType::Directory => Kind::Directory,
        FileType::Symlink => Kind::Symlink,
        _ => Kind::Special,
    };
    let is_own = status.stx_uid == *USER || *USER == 0;
    Ok(Status {
        kind,
        size: status.stx_size,
        modified: nanoseconds(status.stx_mtime),
        changed: nanoseconds(status.stx_ctime),
        inode: status.stx_ino,
        has_own_mode: status.stx_nlink == 1 && is_own && (mode & 0o400 != 0 || *USER == 0),
        mode: Some(mode & 0o777),
        is_executable: Some(if kind == Kind::File && !is_own {
            // The permissions for others and for groups decide, which only the kernel knows for certain.
            let flags = AtFlags::EACCESS | AtFlags::SYMLINK_NOFOLLOW;
            accessat(&directory, name, Access::EXEC_OK, flags).is_ok()
        } else {
            mode & 0o100 != 0
        }),
        mount: status.stx_mnt_id,
    })
}

/// Returns the number of bytes that the user can still write to the file system of a directory.
pub fn free_space(directory: &Dir) -> io::Result<u64> {
    let found = fstatvfs(directory)?;
    // A `tmpfs` without a limit gives 0 for everything.
    if found.f_blocks == 0 {
        return Ok(u64::MAX);
    }
    Ok(found.f_bavail.saturating_mul(found.f_frsize))
}

/// Opens a file for reading, and does not wait for the other end of a named pipe. A link gives
/// [`NotFound`](io::ErrorKind::NotFound), because the file is not there.
pub fn open_file(directory: &Dir, name: &str) -> io::Result<File> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    match openat(directory, name, flags, Mode::empty()) {
        Err(Errno::LOOP) => Err(io::ErrorKind::NotFound.into()),
        file => Ok(file?.into()),
    }
}

/// Creates a file for writing, where nothing has the name yet.
pub fn create_file(directory: &Dir, name: &str) -> io::Result<File> {
    let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC;
    Ok(openat(directory, name, flags, Mode::from_raw_mode(0o644))?.into())
}

/// Changes the permissions of a file through an open handle, which the sandbox demands.
pub fn set_mode(directory: &Dir, name: &str, mode: u32) -> io::Result<()> {
    Ok(fchmod(
        open_file(directory, name)?,
        Mode::from_raw_mode(mode),
    )?)
}

/// Gives a copy of a file or a directory the permissions of the original, but not the bits that run a program as
/// another user, and its modification time if `has_same_time`. The user can always delete a copied directory.
pub fn copy_attributes(from: &File, to: &File, has_same_time: bool) -> io::Result<()> {
    let from = from.metadata()?;
    let access = if from.is_dir() { 0o700 } else { 0 };
    fchmod(to, Mode::from_raw_mode(from.mode() & 0o777 | access))?;
    if has_same_time {
        to.set_modified(from.modified()?)?;
    }
    Ok(())
}

pub fn create_symlink(target: &[u8], directory: &Dir, name: &str) -> io::Result<()> {
    Ok(symlinkat(target, directory, name)?)
}

pub fn read_link(directory: &Dir, name: &str) -> io::Result<Vec<u8>> {
    Ok(readlinkat(directory, name, Vec::new())?.into_bytes())
}

/// Moves a file to a name that nothing has, and otherwise gives
/// [`AlreadyExists`](io::ErrorKind::AlreadyExists). The kernel does both in one step.
pub fn rename_new(from: &Dir, old: &str, to: &Dir, new: &str) -> io::Result<()> {
    Ok(renameat_with(from, old, to, new, RenameFlags::NOREPLACE)?)
}

/// Writes the names in a directory to the disk.
pub fn flush_directory(directory: &Dir) -> io::Result<()> {
    directory.open(".")?.sync_all()
}
