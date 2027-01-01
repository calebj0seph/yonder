//! Listing with the standard library. On Windows, the listing already contains the metadata.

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
        Ok((Stat::of(&metadata)?, source::executable(&metadata)))
    }
}
