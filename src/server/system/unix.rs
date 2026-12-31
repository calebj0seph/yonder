//! Unix file operations used by the server.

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

/// Effective user ID of the server process. As `root` (`0`), it can change any file's mode.
static USER: LazyLock<u32> = LazyLock::new(|| geteuid().as_raw());

/// Returns metadata for `name` in `directory`, or `None` if nothing exists there.
pub fn status(directory: &Dir, name: &str) -> io::Result<Option<Status>> {
    match read_status(directory, name) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        status => status.map(Some),
    }
}

pub fn status_of_open(file: &File) -> io::Result<Status> {
    read_status(file, "")
}

/// Returns the ID of the mount holding `name` in `directory`, or the open descriptor `directory` itself when
/// `name` is empty.
pub fn mount_id(directory: impl AsFd, name: impl Arg + Copy) -> io::Result<u64> {
    Ok(read_status(directory, name)?.mount)
}

/// Returns the ID of the mount holding `directory`.
pub fn mount_of(directory: &Dir) -> io::Result<u64> {
    mount_id(directory, "")
}

/// Platform-specific raw metadata before translating it into [`Status`].
pub struct Raw {
    /// File type and permission bits.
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

/// Reads [`Status`] for `name` in `directory`, or for the open descriptor `directory` itself when `name` is
/// empty.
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
    let is_executable = if kind == Kind::File && !is_own {
        native::can_run(&directory, name, &raw)
    } else {
        mode & 0o100 != 0
    };

    Ok(Status {
        kind,
        size: raw.size,
        modified: raw.modified,
        changed: raw.changed,
        inode: raw.inode,
        has_own_mode: raw.link_count == 1 && is_own && (mode & 0o400 != 0 || *USER == 0),
        mode: Some(mode & 0o777),
        is_executable: Some(is_executable),
        mount: raw.mount,
    })
}

/// Returns the number of bytes the server user can still write to `directory`'s file system.
pub fn free_space(directory: &Dir) -> io::Result<u64> {
    let found = fstatvfs(directory)?;
    // A `tmpfs` without a size limit reports 0 for all block counts.
    if found.f_blocks == 0 {
        return Ok(u64::MAX);
    }

    Ok(found.f_bavail.saturating_mul(found.f_frsize))
}

/// Opens a file for reading without following symlinks or blocking on a named pipe. Returns
/// [`NotFound`](io::ErrorKind::NotFound) for a symlink, because no regular file is there.
pub fn open_file(directory: &Dir, name: &str) -> io::Result<File> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    match openat(directory, name, flags, Mode::empty()) {
        Err(Errno::LOOP) => Err(io::ErrorKind::NotFound.into()),
        file => Ok(file?.into()),
    }
}

/// Flushes the content of a file to disk. Opens it for reading only, because the user's umask can withhold the
/// permission to write.
pub fn flush_file(directory: &Dir, name: &str) -> io::Result<()> {
    open_file(directory, name)?.sync_data()
}

/// Opens an existing file for writing without following symlinks.
pub fn open_for_writing(directory: &Dir, name: &str) -> io::Result<File> {
    let flags = OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    Ok(openat(directory, name, flags, Mode::empty())?.into())
}

/// Creates a new file for writing, failing if an entry with `name` already exists.
pub fn create_file(directory: &Dir, name: &str) -> io::Result<File> {
    let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC;
    Ok(openat(directory, name, flags, Mode::from_raw_mode(0o644))?.into())
}

/// Sets a file's permissions through an open descriptor, as required by the Linux sandbox.
pub fn set_mode(directory: &Dir, name: &str, mode: u32) -> io::Result<()> {
    Ok(fchmod(
        open_file(directory, name)?,
        Mode::from_raw_mode(mode as RawMode),
    )?)
}

/// Copies permissions (excluding special bits such as setuid and setgid) from `from` to `to`, and copies
/// the modification time if `has_same_time` is true. Directories also get `0o700` added so the user can
/// always delete a copied directory.
pub fn copy_attributes(from: &File, to: &File, has_same_time: bool) -> io::Result<()> {
    let metadata = from.metadata()?;
    let owner_access = if metadata.is_dir() { 0o700 } else { 0 };
    let mode = metadata.mode() & 0o777 | owner_access;
    fchmod(to, Mode::from_raw_mode(mode as RawMode))?;

    if has_same_time {
        to.set_modified(metadata.modified()?)?;
    }

    Ok(())
}

pub fn create_symlink(target: &[u8], directory: &Dir, name: &str) -> io::Result<()> {
    Ok(symlinkat(target, directory, name)?)
}

pub fn read_link(directory: &Dir, name: &str) -> io::Result<Vec<u8>> {
    Ok(readlinkat(directory, name, Vec::new())?.into_bytes())
}

/// Atomically renames `old` in `from` to `new` in `to` only if nothing exists at `new`, returning
/// [`AlreadyExists`](io::ErrorKind::AlreadyExists) otherwise.
pub fn rename_new(from: &Dir, old: &str, to: &Dir, new: &str) -> io::Result<()> {
    let renamed = renameat_with(from, old, to, new, RenameFlags::NOREPLACE);
    match renamed.map_err(io::Error::from) {
        // Some file systems, such as those mounted with `sshfs`, do not support this flag.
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

/// Moves a file without replacing anything, in two steps. If the server is interrupted between them, the file
/// has both names. The next connection then deletes the old name, and the next flush finds the content
/// already in place.
pub(super) fn link_new(from: &Dir, old: &str, to: &Dir, new: &str) -> io::Result<()> {
    linkat(from, old, to, new, AtFlags::empty())?;
    Ok(unlinkat(from, old, AtFlags::empty())?)
}

/// Flushes a directory's entries to disk.
pub fn flush_directory(directory: &Dir) -> io::Result<()> {
    directory.open(".")?.sync_all()
}
