//! The synced directories on this machine.

use std::{
    fmt,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::SystemTime,
};

use cap_std::fs::Dir;
use serde::{Deserialize, Serialize};

use crate::{creation_time, transport::escape_controls};

#[cfg(test)]
mod tests;

/// The hint for a directory that the system does not let us read.
// TODO: Compare the names of the settings with those on a Mac.
pub const ACCESS_HINT: &str = if cfg!(target_os = "macos") {
    "Check that you may read the directory. For Documents, Desktop, Downloads and other volumes, macOS also \
     has to allow it for your terminal in the System Settings, under Privacy & Security, before you run \
     `yonder daemon restart`."
} else {
    "Check that you may read the directory, and try again."
};

/// A directory that stays the same one however its path is spelled, and that differs from any
/// directory that replaces it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalDirectory {
    /// The path without links, and on Windows with the letter case and the long names on the disk.
    path: String,
    /// The number of the volume when the sync was created. It counts only for a rename, because Linux can give a
    /// disk another one after a restart.
    volume: u64,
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
        let (volume, file_id) = place(&path)?;
        let created = creation_time::at(&path);
        let path = path
            .into_os_string()
            .into_string()
            .map_err(|_| io::Error::other("its path is not valid Unicode"))?;
        Ok(Self {
            path,
            volume,
            file_id,
            created,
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

    /// Opens the directory, or returns `None` when it is not in its place.
    pub fn open(&self) -> io::Result<Option<OpenDirectory>> {
        let handle = match open_handle(self.path()) {
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                return Ok(None);
            }
            handle => handle?,
        };
        // The path can lead to another directory a moment later, so only the handle counts.
        let (_, file_id) = place_of(&handle)?;
        let created = creation_time::of(&handle);
        if (file_id, created) != (self.file_id, self.created) {
            return Ok(None);
        }
        Ok(Some(OpenDirectory {
            directory: self.clone(),
            handle: Arc::new(Dir::from_std_file(handle)),
        }))
    }

    /// Whether both are one directory, which can have been renamed only in its capitalisation.
    pub fn is_same(&self, other: &Self) -> bool {
        (self.file_id, self.created) == (other.file_id, other.created)
            && place(self.path())
                .is_ok_and(|ours| place(other.path()).is_ok_and(|other| ours == other))
    }

    /// Whether this directory now has the path of `new`, and nothing has its old path. Two new volumes can give a
    /// directory the same number at the same moment, so the volume counts too.
    pub fn was_renamed_to(&self, new: &Self) -> bool {
        self.resembles(new)
            && self.volume == new.volume
            && fs::symlink_metadata(self.path())
                .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
    }

    /// Whether both have the same number and creation time. Without the time, one could be a later directory that got
    /// the same number.
    pub fn resembles(&self, other: &Self) -> bool {
        self.created.is_some() && (self.file_id, self.created) == (other.file_id, other.created)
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

    /// Returns the first of these paths that leads to this directory, into it or to a directory around it.
    pub fn find_overlap<'a>(&self, paths: &'a [PathBuf]) -> Option<&'a Path> {
        let mut paths = paths.iter().map(PathBuf::as_path);
        paths.find(|path| Self::find(path).is_ok_and(|other| self.overlaps(&other)))
    }

    /// Whether a path is this directory or inside it.
    pub fn holds(&self, path: &Path) -> bool {
        contains(self.path.as_ref(), path)
    }

    /// Returns the path in the form that people and programs expect. A message shows the directory itself.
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

/// A synced directory that is open. Whatever takes the place of the directory, this leads to what is in the
/// directory itself.
///
/// The user can rename or delete the directory meanwhile. On Windows, nobody can rename one that holds it.
pub struct OpenDirectory {
    directory: LocalDirectory,
    handle: Arc<Dir>,
}

impl OpenDirectory {
    pub fn handle(&self) -> &Arc<Dir> {
        &self.handle
    }

    /// Returns the path that led to the directory, which can lead to something else now.
    pub fn path(&self) -> &Path {
        self.directory.path()
    }

    /// Whether the path still leads to this directory.
    pub fn is_in_place(&self) -> bool {
        self.directory.is_in_place()
    }

    /// Whether the directory was deleted. It was not when it only moved, also into the recycle bin, or when
    /// the system does not say.
    pub fn is_deleted(&self) -> bool {
        let handle = self.handle.try_clone().map(Dir::into_std_file);
        handle.is_ok_and(|handle| has_no_name(&handle).unwrap_or(false))
    }
}

/// Writes the path on one line for a message, whatever its names have in them.
impl fmt::Display for LocalDirectory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&escape_controls(&self.display_path()))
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
    place_of(&open_handle(path)?)
}

#[cfg(unix)]
fn place_of(directory: &File) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;

    let metadata = directory.metadata()?;
    Ok((metadata.dev(), metadata.ino()))
}

#[cfg(windows)]
fn place_of(directory: &File) -> io::Result<(u64, u64)> {
    let information = winapi_util::file::information(directory)?;
    Ok((information.volume_serial_number(), information.file_index()))
}

/// Whether a directory has no name in its file system any more. Each system counts the names in its own way, and
/// only a deleted directory has none.
#[cfg(target_os = "linux")]
fn has_no_name(directory: &File) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt;

    Ok(directory.metadata()?.nlink() == 0)
}

/// Whether a directory is gone from its volume. The count of its names stays the same when it is deleted.
#[cfg(target_os = "macos")]
fn has_no_name(directory: &File) -> io::Result<bool> {
    crate::unix::is_gone(directory)
}

#[cfg(windows)]
fn has_no_name(directory: &File) -> io::Result<bool> {
    Ok(winapi_util::file::information(directory)?.number_of_links() == 0)
}

#[cfg(unix)]
fn open_handle(path: &Path) -> io::Result<File> {
    use rustix::fs::{Mode, OFlags, open};

    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    Ok(open(path, flags, Mode::empty())?.into())
}

/// The standard library lets others rename and delete what it has open. `Dir::open_ambient_dir` does not.
#[cfg(windows)]
fn open_handle(path: &Path) -> io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;

    use winsafe::co::FILE_FLAG;

    // Windows opens a directory only with this flag.
    let flags = FILE_FLAG::BACKUP_SEMANTICS.raw();
    let directory = File::options().read(true).custom_flags(flags).open(path)?;
    if !directory.metadata()?.is_dir() {
        return Err(io::ErrorKind::NotADirectory.into());
    }
    Ok(directory)
}
