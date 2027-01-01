//! Listing with the standard library.

use std::{
    ffi::{OsStr, OsString},
    fs::{self, DirEntry},
    io,
};

use crate::sync::{
    index::Executable,
    scan::Root,
    source::{self, Kind, Stat},
};

pub struct Entry {
    name: OsString,
    entry: DirEntry,
}

/// Calls `visit` with each entry of the directory at `path` in `root`, which is an empty string for `root`
/// itself. After an error, the listing can lack entries.
pub fn list(root: Root<'_>, path: &str, mut visit: impl FnMut(&Entry)) -> io::Result<()> {
    for entry in fs::read_dir(root.path.join(path))? {
        let entry = entry?;
        visit(&Entry {
            name: entry.file_name(),
            entry,
        });
    }

    Ok(())
}

impl Entry {
    pub fn name(&self) -> &OsStr {
        &self.name
    }

    pub fn kind(&self) -> io::Result<Kind> {
        let file_type = self.entry.file_type()?;
        Ok(if file_type.is_dir() {
            Kind::Directory
        } else if file_type.is_file() {
            Kind::File
        } else if file_type.is_symlink() {
            Kind::Symlink
        } else {
            Kind::Special
        })
    }

    /// Returns the metadata of the entry itself, even if it is a link.
    pub fn metadata(&self) -> io::Result<(Stat, Executable)> {
        let metadata = self.entry.metadata()?;
        #[cfg(windows)]
        let stat = stat(&self.entry.path())?;
        #[cfg(not(windows))]
        let stat = Stat::of(&metadata)?;
        Ok((stat, source::executable(&metadata)))
    }
}

/// Returns the size and modification time of the entry at `path` itself, even if it is a link.
///
/// The listing has them too, but NTFS updates it only when a program closes the file, and only for the name
/// by which the program opened the file.
#[cfg(windows)]
fn stat(path: &std::path::Path) -> io::Result<Stat> {
    /// Start of 1970 in the time of Windows, which counts steps of 100 ns since 1601.
    const UNIX_EPOCH: i128 = 116_444_736_000_000_000;

    let path = path
        .to_str()
        .ok_or_else(|| io::Error::other("the path is not valid Unicode"))?;
    let attributes = winsafe::GetFileAttributesEx(path).map_err(crate::windows::os_error)?;
    let modified = i128::from(u64::from(attributes.ftLastWriteTime));
    Ok(Stat {
        size: attributes.nFileSize(),
        modified: (modified - UNIX_EPOCH) * 100,
    })
}
