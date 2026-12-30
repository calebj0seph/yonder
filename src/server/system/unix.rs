//! The operations as the server uses them.

use std::{
    fs::File,
    io::{self, ErrorKind},
    os::{fd::AsFd, unix::fs::MetadataExt},
    sync::LazyLock,
};

use cap_std::fs::Dir;
use rustix::{
    fs::{
        AtFlags, FileType, Mode, OFlags, RawMode, RenameFlags, fchmod, fstatvfs, linkat, openat,
        readlinkat, renameat_with, symlinkat, unlinkat,
    },
    io::Errno,
    path::Arg,
    process::geteuid,
};

#[cfg(target_os = "linux")]
use super::linux as native;
#[cfg(target_os = "macos")]
use super::macos as native;
use super::{Kind, Status};

pub use native::{BOOT_ID, boot_id, directory_id};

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

/// Returns the ID of the mount that holds a file. An empty name stands for the open file itself.
pub fn mount_id(directory: impl AsFd, name: impl Arg + Copy) -> io::Result<u64> {
    Ok(read_status(directory, name)?.mount)
}

/// Returns the ID of the mount that holds a directory.
pub fn mount_of(directory: &Dir) -> io::Result<u64> {
    mount_id(directory, "")
}

/// What a system says about an entry, before our rules.
pub struct Raw {
    /// The kind and the permissions.
    pub mode: u32,
    pub user: u32,
    #[cfg(target_os = "macos")]
    pub group: u32,
    pub link_count: u64,
    pub size: u64,
    pub modified: i128,
    pub changed: i128,
    pub inode: u64,
    pub mount: u64,
}

/// Reads the status of a name in a directory, or of the open file itself when the name is empty.
fn read_status(directory: impl AsFd, name: impl Arg + Copy) -> io::Result<Status> {
    let raw = native::read_raw(&directory, name)?;
    let mode = raw.mode;
    let kind = match FileType::from_raw_mode(mode as RawMode) {
        FileType::RegularFile => Kind::File,
        FileType::Directory => Kind::Directory,
        FileType::Symlink => Kind::Symlink,
        _ => Kind::Special,
    };
    let is_own = raw.user == *USER || *USER == 0;
    Ok(Status {
        kind,
        size: raw.size,
        modified: raw.modified,
        changed: raw.changed,
        inode: raw.inode,
        has_own_mode: raw.link_count == 1 && is_own && (mode & 0o400 != 0 || *USER == 0),
        mode: Some(mode & 0o777),
        is_executable: Some(if kind == Kind::File && !is_own {
            native::can_run(&directory, name, &raw)
        } else {
            mode & 0o100 != 0
        }),
        mount: raw.mount,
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

/// Opens a file that is there for writing.
pub fn open_for_writing(directory: &Dir, name: &str) -> io::Result<File> {
    let flags = OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    Ok(openat(directory, name, flags, Mode::empty())?.into())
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
        Mode::from_raw_mode(mode as RawMode),
    )?)
}

/// Gives a copy of a file or a directory the permissions of the original, but not the bits that run a program as
/// another user, and its modification time if `has_same_time`. The user can always delete a copied directory.
pub fn copy_attributes(from: &File, to: &File, has_same_time: bool) -> io::Result<()> {
    let from = from.metadata()?;
    let access = if from.is_dir() { 0o700 } else { 0 };
    let mode = from.mode() & 0o777 | access;
    fchmod(to, Mode::from_raw_mode(mode as RawMode))?;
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
    let renamed = renameat_with(from, old, to, new, RenameFlags::NOREPLACE);
    match renamed.map_err(io::Error::from) {
        // Some file systems do not know the flag, such as those that `sshfs` mounts.
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::InvalidInput | ErrorKind::Unsupported
            ) =>
        {
            link_new(from, old, to, new)
        }
        renamed => renamed,
    }
}

/// Does the same in two steps. A server that ends between them leaves the file with both names. The next connection
/// deletes the old one, and the next flush finds the content in its place.
pub(super) fn link_new(from: &Dir, old: &str, to: &Dir, new: &str) -> io::Result<()> {
    linkat(from, old, to, new, AtFlags::empty())?;
    Ok(unlinkat(from, old, AtFlags::empty())?)
}

/// Writes the names in a directory to the disk.
pub fn flush_directory(directory: &Dir) -> io::Result<()> {
    directory.open(".")?.sync_all()
}
