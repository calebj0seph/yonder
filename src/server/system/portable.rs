//! Fallback server file operations for platforms where only tests run a server. They leave race windows
//! where another process can modify entries, ignore mounts, and cannot create or read symlinks.

use std::{fs::File, io, time::SystemTime};

use cap_std::fs::{Dir, OpenOptions};

use super::{Kind, Status};
use crate::{protocol::message::DirectoryId, sync::source::nanoseconds};

pub use crate::sync::source::open_directory;

pub fn status(directory: &Dir, name: &str) -> io::Result<Option<Status>> {
    match directory.symlink_metadata(name) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
        Ok(metadata) => Ok(Some(new_status(
            if metadata.is_file() {
                Kind::File
            } else if metadata.is_dir() {
                Kind::Directory
            } else if metadata.is_symlink() {
                Kind::Symlink
            } else {
                Kind::Special
            },
            metadata.len(),
            metadata.modified()?.into_std(),
        ))),
    }
}

pub fn status_of_open(file: &File) -> io::Result<Status> {
    let metadata = file.metadata()?;
    let kind = if metadata.is_file() {
        Kind::File
    } else {
        Kind::Special
    };

    Ok(new_status(kind, metadata.len(), metadata.modified()?))
}

pub fn directory_id(_directory: &Dir) -> io::Result<DirectoryId> {
    Ok(DirectoryId {
        device: 0,
        inode: 0,
        created_at: None,
    })
}

pub fn mount_of(_directory: &Dir) -> io::Result<u64> {
    Ok(0)
}

fn new_status(kind: Kind, size: u64, modified: SystemTime) -> Status {
    Status {
        kind,
        size,
        modified: nanoseconds(modified),
        changed: nanoseconds(modified),
        inode: 0,
        has_own_mode: true,
        mode: None,
        is_executable: None,
        mount: 0,
    }
}

pub fn free_space(_directory: &Dir) -> io::Result<u64> {
    Ok(u64::MAX)
}

pub fn open_file(directory: &Dir, name: &str) -> io::Result<File> {
    Ok(directory.open(name)?.into_std())
}

pub fn open_for_writing(directory: &Dir, name: &str) -> io::Result<File> {
    let file = directory.open_with(name, OpenOptions::new().write(true))?;
    Ok(file.into_std())
}

pub fn create_file(directory: &Dir, name: &str) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    Ok(directory.open_with(name, &options)?.into_std())
}

pub fn set_mode(_directory: &Dir, _name: &str, _mode: u32) -> io::Result<()> {
    Ok(())
}

/// Copies a file's modification time. Directories keep the modification time of the new copy.
pub fn copy_attributes(from: &File, to: &File, _has_same_time: bool) -> io::Result<()> {
    let from = from.metadata()?;
    if !from.is_dir() {
        to.set_modified(from.modified()?)?;
    }
    Ok(())
}

pub fn create_symlink(_target: &[u8], _directory: &Dir, _name: &str) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

pub fn read_link(_directory: &Dir, _name: &str) -> io::Result<Vec<u8>> {
    Err(io::ErrorKind::Unsupported.into())
}

pub fn rename_new(from: &Dir, old: &str, to: &Dir, new: &str) -> io::Result<()> {
    if status(to, new)?.is_some() {
        return Err(io::ErrorKind::AlreadyExists.into());
    }

    from.rename(old, to, new)
}

/// No-op because Windows cannot flush a directory handle.
pub fn flush_directory(_directory: &Dir) -> io::Result<()> {
    Ok(())
}
