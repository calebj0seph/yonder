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

/// Hint shown when the operating system denies permission to read a local directory.
pub const ACCESS_HINT: &str = if cfg!(target_os = "macos") {
    "Check that you have permission to read the directory. For Documents, Desktop, Downloads and \
     other volumes, allow access for your terminal in System Settings under Privacy & Security, in \
     Files & Folders or Full Disk Access. Then quit and reopen the terminal, and run `yonder daemon \
     restart`, which also stops running flushes and every program started by `yonder exec`."
} else {
    "Check that you have permission to read the directory, then try again."
};

/// Identity of a local directory that is independent of path spelling and distinguishes it from any
/// replacement directory at the same path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalDirectory {
    /// Canonical path with symlinks resolved, and on Windows using on-disk letter case and long names.
    path: String,

    /// Volume identifier recorded when the directory was found. Used only to detect renames, because Linux
    /// can assign a disk a different device number after a reboot.
    volume: u64,

    /// Inode or file index identifying the directory within its file system.
    file_id: u64,

    /// Creation time used to distinguish a new directory that reused a deleted directory's `file_id`. `None`
    /// on file systems that do not record creation time.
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
            .map_err(|_| io::Error::other("the directory path is not valid Unicode"))?;

        Ok(Self {
            path,
            volume,
            file_id,
            created,
        })
    }

    /// Returns whether `self.path` still refers to this same directory rather than being missing or replaced.
    ///
    /// Ignores `volume`, because Linux can assign a disk a different device number after a reboot.
    pub fn is_in_place(&self) -> bool {
        Self::find(self.path.as_ref())
            .is_ok_and(|now| (now.file_id, now.created) == (self.file_id, self.created))
    }

    /// Opens this directory, or returns `None` if it is missing or something else has replaced it.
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

        // Verify identity through the open handle, because the path could be replaced immediately after
        // opening.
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

    /// Returns whether `self` and `other` refer to the same directory (for example after a case-only rename).
    pub fn is_same(&self, other: &Self) -> bool {
        (self.file_id, self.created) == (other.file_id, other.created)
            && place(self.path())
                .is_ok_and(|ours| place(other.path()).is_ok_and(|theirs| ours == theirs))
    }

    /// Returns whether this directory has moved to `new`'s path and its old path no longer exists. Compares
    /// `volume` as well, because two newly created volumes can assign the same `file_id` at the same instant.
    pub fn was_renamed_to(&self, new: &Self) -> bool {
        self.resembles(new)
            && self.volume == new.volume
            && fs::symlink_metadata(self.path())
                .is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
    }

    /// Returns whether both directories have the same `file_id` and a known, equal creation time. Returns
    /// `false` without a creation time, because a later directory could reuse a deleted directory's
    /// `file_id`.
    pub fn resembles(&self, other: &Self) -> bool {
        self.created.is_some() && (self.file_id, self.created) == (other.file_id, other.created)
    }

    /// Returns the path in the form that this program should open.
    pub fn path(&self) -> &Path {
        self.path.as_ref()
    }

    /// Returns whether `self` and `other` are the same directory or one is inside the other. At most one of
    /// them may currently be missing on disk.
    pub fn overlaps(&self, other: &Self) -> bool {
        contains(self.path.as_ref(), other.path.as_ref())
            || contains(other.path.as_ref(), self.path.as_ref())
    }

    /// Returns the first path in `paths` that refers to this directory, a subdirectory of it, or an ancestor
    /// of it.
    pub fn find_overlap<'a>(&self, paths: &'a [PathBuf]) -> Option<&'a Path> {
        paths
            .iter()
            .map(PathBuf::as_path)
            .find(|path| Self::find(path).is_ok_and(|other| self.overlaps(&other)))
    }

    /// Returns whether `path` is this directory or inside it.
    pub fn holds(&self, path: &Path) -> bool {
        contains(self.path.as_ref(), path)
    }

    /// Returns the path without Windows verbatim (`\\?\`) prefixes, for people and external programs. Use
    /// [`fmt::Display`] in messages so control characters are escaped.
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

/// Open handle to a synced directory. Continues to access the original directory even if something else takes
/// its path.
///
/// The user can still rename or delete the directory while it is open. On Windows, ancestor directories
/// containing an open handle cannot be renamed.
pub struct OpenDirectory {
    directory: LocalDirectory,
    handle: Arc<Dir>,
}

impl OpenDirectory {
    pub fn handle(&self) -> &Arc<Dir> {
        &self.handle
    }

    /// Returns the path recorded when the directory was opened, which may now refer to something else.
    pub fn path(&self) -> &Path {
        self.directory.path()
    }

    /// Returns whether the recorded path still refers to this directory.
    pub fn is_in_place(&self) -> bool {
        self.directory.is_in_place()
    }

    /// Returns whether the directory has been deleted. Returns `false` if it was only moved (including into
    /// the recycle bin) or if the operating system cannot determine its state.
    pub fn is_deleted(&self) -> bool {
        self.handle
            .try_clone()
            .map(Dir::into_std_file)
            .is_ok_and(|handle| has_no_name(&handle).unwrap_or(false))
    }
}

/// Formats the display path on a single line for messages, escaping any control characters.
impl fmt::Display for LocalDirectory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&escape_controls(&self.display_path()))
    }
}

/// Returns whether `inner` is `outer` or inside it.
///
/// Two canonical paths can still refer to the same directory (for example through a bind mount), so we
/// compare volume and file identifiers rather than path strings.
fn contains(outer: &Path, inner: &Path) -> bool {
    let Ok(outer_place) = place(outer) else {
        return false;
    };

    inner
        .ancestors()
        .any(|ancestor| place(ancestor).is_ok_and(|ancestor_place| ancestor_place == outer_place))
}

/// Returns the directory's volume identifier and file identifier within that volume.
#[cfg(unix)]
fn place(path: &Path) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;

    let metadata = fs::metadata(path)?;
    Ok((metadata.dev(), metadata.ino()))
}

/// Returns the directory's volume identifier and file identifier within that volume.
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

/// Returns whether the open directory has no remaining link in its file system. Link counts vary by file
/// system, but only a deleted directory has zero.
#[cfg(target_os = "linux")]
fn has_no_name(directory: &File) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt;

    Ok(directory.metadata()?.nlink() == 0)
}

/// Returns whether the open directory has been removed from its volume. On macOS, `nlink` stays unchanged
/// when a directory is deleted.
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

/// Opens a directory handle using `std::fs::File`, which shares delete and rename access on Windows unlike
/// `Dir::open_ambient_dir`.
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
