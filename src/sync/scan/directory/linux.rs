//! Listing without an allocation for each entry. Several threads list at the same time, and with musl's
//! allocator they would spend most of the time waiting for each other.

use std::{
    ffi::{CStr, OsStr},
    io,
    mem::MaybeUninit,
    os::{fd::OwnedFd, unix::ffi::OsStrExt},
};

use rustix::fs::{AtFlags, FileType, Mode, OFlags, RawDir, openat, statat};

use crate::sync::{
    index::Executable,
    scan::Root,
    source::{self, Kind, Stat},
};

#[cfg(test)]
mod tests;

/// Size of the buffer for a part of a listing, in bytes. It is on the stack.
const BUFFER_SIZE: usize = 16 * 1024;

pub struct Entry<'a> {
    directory: &'a OwnedFd,
    name: &'a CStr,
    /// [`Unknown`](FileType::Unknown) on file systems that do not store it in the directory.
    listed_type: FileType,
}

/// Calls `visit` with each entry of the directory at `path` in `root`, which is an empty string for `root`
/// itself. After an error, the listing can lack entries.
pub fn list(root: Root<'_>, path: &str, mut visit: impl FnMut(&Entry<'_>)) -> io::Result<()> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let path = if path.is_empty() { "." } else { path };
    let directory = openat(root.handle, path, flags, Mode::empty())?;

    let mut buffer = [MaybeUninit::uninit(); BUFFER_SIZE];
    let mut entries = RawDir::new(&directory, &mut buffer);
    while let Some(entry) = entries.next() {
        let entry = entry?;
        if [c".", c".."].contains(&entry.file_name()) {
            continue;
        }

        visit(&Entry {
            directory: &directory,
            name: entry.file_name(),
            listed_type: entry.file_type(),
        });
    }

    Ok(())
}

impl Entry<'_> {
    pub fn name(&self) -> &OsStr {
        OsStr::from_bytes(self.name.to_bytes())
    }

    pub fn kind(&self) -> io::Result<Kind> {
        let file_type = match self.listed_type {
            FileType::Unknown => FileType::from_raw_mode(self.status()?.st_mode),
            known => known,
        };
        Ok(match file_type {
            FileType::RegularFile => Kind::File,
            FileType::Directory => Kind::Directory,
            FileType::Symlink => Kind::Symlink,
            _ => Kind::Special,
        })
    }

    /// Returns the metadata of the entry itself, even if it is a link.
    pub fn metadata(&self) -> io::Result<(Stat, Executable)> {
        let status = self.status()?;
        let stat = Stat {
            size: status.st_size as u64,
            modified: i128::from(status.st_mtime) * 1_000_000_000
                + i128::from(status.st_mtime_nsec),
        };
        Ok((stat, source::executable_of_mode(status.st_mode)))
    }

    fn status(&self) -> io::Result<rustix::fs::Stat> {
        Ok(statat(
            self.directory,
            self.name,
            AtFlags::SYMLINK_NOFOLLOW,
        )?)
    }
}
