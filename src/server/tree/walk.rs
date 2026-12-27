//! The walk through a directory that Yonder deletes.
//!
//! Other processes can change the directory at the same time. We therefore open each directory by its
//! name in its parent without following a link, and then use only that handle.

use std::{
    ffi::OsString,
    fs::File,
    io,
    os::{fd::AsFd, unix::fs::PermissionsExt},
    path::Path,
};

use cap_std::fs::Dir;
use rustix::{
    fs::{AtFlags, Mode, OFlags, StatxFlags, openat, statx},
    io::Errno,
};

/// Deletes a directory. The first pass finds everything that would stop the second one halfway.
pub fn remove(parent: &Dir, name: &Path) -> io::Result<()> {
    let walk = Walk::new(parent)?;
    walk.visit(parent, name, name, Pass::Check)?;
    walk.visit(parent, name, name, Pass::Delete)
}

#[derive(Clone, Copy)]
enum Pass {
    Check,
    Delete,
}

pub(super) struct Walk {
    /// The mount that holds the data root. Everything in another one belongs to someone else.
    mount: u64,
}

impl Walk {
    pub(super) fn new(root: &Dir) -> io::Result<Self> {
        let mount = mount_id(root, Path::new(""))?;
        Ok(Self { mount })
    }

    /// Visits a directory and everything in it. `path` is its place, for errors.
    fn visit(&self, parent: &Dir, name: &Path, path: &Path, pass: Pass) -> io::Result<()> {
        let directory = self.open(parent, name, path)?;
        for (name, is_directory) in entries(&directory).map_err(|error| explain(path, &error))? {
            let (name, path) = (Path::new(&name), path.join(&name));
            if is_directory {
                self.visit(&directory, name, &path, pass)?;
                continue;
            }
            match pass {
                Pass::Check => self.refuse_mount(&directory, name, &path)?,
                Pass::Delete => directory
                    .remove_file(name)
                    .map_err(|error| explain_removal(&path, &error))?,
            }
        }
        match pass {
            Pass::Check => Ok(()),
            Pass::Delete => parent
                .remove_dir(name)
                .map_err(|error| explain_removal(path, &error)),
        }
    }

    /// Opens a directory that is no link and no mount point, and gives the user all access to it.
    pub(super) fn open(&self, parent: &Dir, name: &Path, path: &Path) -> io::Result<Dir> {
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let directory = openat(parent, name, flags, Mode::empty());
        let directory = File::from(directory.map_err(|error| explain(path, &error.into()))?);
        self.refuse_mount(&directory, Path::new(""), path)?;

        // The sandbox allows a change of mode only through an open file.
        let mut permissions = directory.metadata()?.permissions();
        if permissions.mode() & 0o700 != 0o700 {
            permissions.set_mode(permissions.mode() | 0o700);
            let changed = directory.set_permissions(permissions);
            changed.map_err(|error| explain(path, &error))?;
        }
        Ok(Dir::from_std_file(directory))
    }

    fn refuse_mount(&self, directory: impl AsFd, name: &Path, path: &Path) -> io::Result<()> {
        let mount = mount_id(directory, name).map_err(|error| explain(path, &error))?;
        if mount == self.mount {
            return Ok(());
        }
        Err(io::Error::other(format!(
            "`{}` is a mount point. Yonder never deletes what is mounted there. Unmount it on the \
             server, and run the same command again",
            path.display()
        )))
    }
}

/// Reads a directory to its end, so that a deep tree needs only one open file for each level.
fn entries(directory: &Dir) -> io::Result<Vec<(OsString, bool)>> {
    let entries = directory.entries()?.map(|entry| {
        let entry = entry?;
        Ok((entry.file_name(), entry.file_type()?.is_dir()))
    });
    entries.collect()
}

/// Returns the ID of the mount that holds a file. An empty name stands for the directory itself.
///
/// The device number would not do, because a bind mount can come from the same file system.
fn mount_id(directory: impl AsFd, name: &Path) -> io::Result<u64> {
    let flags = AtFlags::EMPTY_PATH | AtFlags::SYMLINK_NOFOLLOW | AtFlags::NO_AUTOMOUNT;
    match statx(directory, name, flags, StatxFlags::MNT_ID) {
        Ok(status) if status.stx_mask & StatxFlags::MNT_ID.bits() != 0 => Ok(status.stx_mnt_id),
        // Without the sandbox, the kernel can be too old. We cannot see mounts then.
        Ok(_) | Err(Errno::NOSYS) => Err(io::Error::other(
            "the server's kernel does not say what is mounted, which Linux does since 5.8. Check \
             that nothing is mounted in the directory, delete it on the server by hand, and run the \
             same command again",
        )),
        Err(error) => Err(error.into()),
    }
}

/// Names the directory that holds `path` when the user may not delete it, because the rules of that
/// directory decide it. Deleting `path` by hand would lead to the same error for the next file.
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
    let advice = if error.kind() == io::ErrorKind::PermissionDenied {
        ". The user who runs Yonder on the server cannot delete it. Check that nothing is \
         mounted in it, delete it in the data root by hand, for example with `sudo rm -r`, and run \
         the same command again"
    } else {
        ""
    };
    let message = format!("`{}`: {error}{advice}", path.display());
    io::Error::new(error.kind(), message)
}
