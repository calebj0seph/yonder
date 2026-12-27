//! The synced directories on this machine.

use std::{fs, io, path::Path, time::SystemTime};

use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// A directory that stays the same one however its path is spelled, and that differs from any
/// directory that replaces it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalDirectory {
    /// The path without links, and on Windows with the letter case and the long names on the disk.
    path: String,
    /// The number of the directory in its file system.
    file_id: u64,
    /// A new directory can get the number of one that was deleted, and then differs in its time. Not
    /// every file system records the time.
    created: Option<SystemTime>,
}

impl LocalDirectory {
    pub fn find(path: &Path) -> io::Result<Self> {
        let path = fs::canonicalize(path)?;
        let metadata = fs::metadata(&path)?;
        if !metadata.is_dir() {
            return Err(io::ErrorKind::NotADirectory.into());
        }
        let (_, file_id) = place(&path)?;
        let path = path
            .into_os_string()
            .into_string()
            .map_err(|_| io::Error::other("its path is not valid Unicode"))?;
        Ok(Self {
            path,
            file_id,
            created: metadata.created().ok(),
        })
    }

    /// Whether the path still leads to this directory, and not to nothing or to another one.
    ///
    /// The number of the volume does not count, because Linux can give a disk another one after a
    /// restart.
    pub fn is_in_place(&self) -> bool {
        Self::find(self.path.as_ref())
            .is_ok_and(|now| (now.file_id, now.created) == (self.file_id, self.created))
    }

    /// Whether both are one directory, which can have been renamed only in its capitalisation.
    pub fn is_same(&self, other: &Self) -> bool {
        (self.file_id, self.created) == (other.file_id, other.created)
            && place(self.path())
                .is_ok_and(|ours| place(other.path()).is_ok_and(|other| ours == other))
    }

    /// Returns the path in the form that this program should open.
    pub fn path(&self) -> &Path {
        self.path.as_ref()
    }

    /// Whether the two are one directory, or one is inside the other. At most one of them can be
    /// missing now.
    pub fn overlaps(&self, other: &Self) -> bool {
        contains(self.path.as_ref(), other.path.as_ref())
            || contains(other.path.as_ref(), self.path.as_ref())
    }

    /// Whether a path is this directory or inside it.
    pub fn holds(&self, path: &Path) -> bool {
        contains(self.path.as_ref(), path)
    }

    /// Returns the path in the form that people and programs expect.
    pub fn display_path(&self) -> String {
        match self.path.strip_prefix(r"\\?\UNC\") {
            Some(share) => format!(r"\\{share}"),
            None => self
                .path
                .strip_prefix(r"\\?\")
                .unwrap_or(&self.path)
                .to_owned(),
        }
    }
}

/// Whether `inner` is `outer` or inside it.
///
/// Two paths without links can still lead to one directory, for example through a bind mount, so we
/// compare the directories themselves and not their paths.
fn contains(outer: &Path, inner: &Path) -> bool {
    place(outer).is_ok_and(|outer| {
        let mut places = inner.ancestors().map(place);
        places.any(|place| place.is_ok_and(|place| place == outer))
    })
}

/// Returns the numbers of a directory's volume and of the directory in it.
#[cfg(unix)]
fn place(path: &Path) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;

    let metadata = fs::metadata(path)?;
    Ok((metadata.dev(), metadata.ino()))
}

/// Returns the numbers of a directory's volume and of the directory in it.
#[cfg(windows)]
fn place(path: &Path) -> io::Result<(u64, u64)> {
    use winsafe::{HFILE, co};

    let not_unicode = || io::Error::other("its path is not valid Unicode");
    let information = HFILE::CreateFile(
        path.to_str().ok_or_else(not_unicode)?,
        co::GENERIC::default(),
        Some(co::FILE_SHARE::READ | co::FILE_SHARE::WRITE | co::FILE_SHARE::DELETE),
        None,
        co::DISPOSITION::OPEN_EXISTING,
        co::FILE_ATTRIBUTE::default(),
        // Windows opens a directory only with this flag.
        Some(co::FILE_FLAG::BACKUP_SEMANTICS),
        None,
        None,
    )
    .and_then(|(directory, _)| directory.GetFileInformationByHandle())
    .map_err(crate::windows::os_error)?;
    Ok((
        information.dwVolumeSerialNumber.into(),
        information.nFileIndex(),
    ))
}
