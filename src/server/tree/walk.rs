//! Safe recursive directory deletion on the server.
//!
//! Other processes can modify the directory concurrently, so we open each directory by name from its parent
//! without following symlinks and operate only through that handle.

use std::{
    ffi::OsString,
    fs::File,
    io,
    os::{fd::AsFd, unix::fs::PermissionsExt},
    path::Path,
};

use cap_std::fs::{Dir, FileType};
use rustix::fs::{Mode, OFlags, openat};

use crate::server::system::mount_id;

/// Deletes `name` inside `parent` in two passes: the first checks for anything that would stop deletion
/// halfway, and the second removes the entries.
pub fn remove(parent: &Dir, name: &Path) -> io::Result<()> {
    let walk = Walk::new(parent).map_err(|error| explain(name, &error))?;
    walk.visit(parent, name, name, Pass::Check)?;
    walk.visit(parent, name, name, Pass::Delete)
}

#[derive(Clone, Copy)]
enum Pass {
    Check,
    Delete,
}

pub(super) struct Walk {
    /// Mount ID of the data root. Anything on a different mount belongs to someone else.
    mount: u64,
}

impl Walk {
    pub(super) fn new(root: &Dir) -> io::Result<Self> {
        let mount = mount_id(root, Path::new(""))?;
        Ok(Self { mount })
    }

    /// Visits a directory and its contents. `path` is its display path for error messages.
    fn visit(&self, parent: &Dir, name: &Path, path: &Path, pass: Pass) -> io::Result<()> {
        let directory = self.open(parent, name, path)?;
        let entries = entries(&directory).map_err(|error| explain(path, &error))?;
        for (entry_name, is_directory) in entries {
            let entry_name = Path::new(&entry_name);
            let entry_path = path.join(entry_name);
            if is_directory {
                self.visit(&directory, entry_name, &entry_path, pass)?;
                continue;
            }

            match pass {
                Pass::Check => self.refuse_mount(&directory, entry_name, &entry_path)?,
                Pass::Delete => directory
                    .remove_file(entry_name)
                    .map_err(|error| explain_removal(&entry_path, &error))?,
            }
        }

        match pass {
            Pass::Check => Ok(()),
            Pass::Delete => parent
                .remove_dir(name)
                .map_err(|error| explain_removal(path, &error)),
        }
    }

    /// Opens a directory without following symlinks, rejects mount points, and ensures the user has `0o700`
    /// permissions on it.
    pub(super) fn open(&self, parent: &Dir, name: &Path, path: &Path) -> io::Result<Dir> {
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let opened = openat(parent, name, flags, Mode::empty())
            .map_err(|error| explain(path, &error.into()))?;
        let directory = File::from(opened);
        self.refuse_mount(&directory, Path::new(""), path)?;

        // The Linux sandbox only allows changing permissions through an open descriptor.
        let mut permissions = directory.metadata()?.permissions();
        if permissions.mode() & 0o700 != 0o700 {
            permissions.set_mode(permissions.mode() | 0o700);
            directory
                .set_permissions(permissions)
                .map_err(|error| explain(path, &error))?;
        }

        Ok(Dir::from_std_file(directory))
    }

    fn refuse_mount(&self, directory: impl AsFd, name: &Path, path: &Path) -> io::Result<()> {
        let mount = mount_id(directory, name).map_err(|error| explain(path, &error))?;
        if mount == self.mount {
            return Ok(());
        }

        Err(io::Error::other(format!(
            "`{}` is a mount point, and Yonder never deletes what is mounted. Unmount it on the \
             server",
            path.display()
        )))
    }
}

/// Reads all entries of `directory` before recursing so a deep tree holds only one open descriptor per level.
fn entries(directory: &Dir) -> io::Result<Vec<(OsString, bool)>> {
    directory
        .entries()?
        .map(|entry| {
            let entry = entry?;
            let kind = entry.file_type()?;

            // Some file systems, such as those mounted with `sshfs`, do not report the type of an entry in a
            // listing.
            let is_directory = if kind == FileType::unknown() {
                entry.metadata()?.is_dir()
            } else {
                kind.is_dir()
            };

            Ok((entry.file_name(), is_directory))
        })
        .collect()
}

/// Reports the parent directory on `PermissionDenied` when removing `path`, because the parent directory's
/// permissions govern deletion and deleting `path` manually would fail again on the next entry.
fn explain_removal(path: &Path, error: &io::Error) -> io::Error {
    let directory = path.parent().filter(|parent| *parent != Path::new(""));
    match directory {
        Some(directory) if error.kind() == io::ErrorKind::PermissionDenied => {
            explain(directory, error)
        }
        _ => explain(path, error),
    }
}

fn explain(path: &Path, error: &io::Error) -> io::Error {
    let advice = match error.kind() {
        io::ErrorKind::PermissionDenied => {
            ". The user running Yonder on the server cannot delete it. Check that nothing is \
             mounted inside it, then delete it from the data root manually, for example with \
             `sudo rm -r`"
        }
        // The kernel does not support reporting mount IDs.
        io::ErrorKind::Unsupported => {
            ". Check that nothing is mounted in the directory, then delete it on the server \
             manually"
        }
        _ => "",
    };

    let message = format!("`{}`: {error}{advice}", path.display());
    io::Error::new(error.kind(), message)
}
