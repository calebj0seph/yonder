//! Validation and creation of a server's data root directory.

use std::{
    ffi::OsString,
    fs::{self, DirBuilder, File, Metadata},
    io,
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
};

use rustix::{
    fs::{Mode, OFlags, open},
    io::Errno,
};

#[cfg(test)]
mod tests;

/// Maximum number of symlinks followed while resolving a path, matching Linux's limit.
const MAX_LINKS: u32 = 40;

/// Allows opening a directory even when its owner lacks read permission, so we can report its mode.
#[cfg(target_os = "linux")]
const OPEN_FLAGS: OFlags = OFlags::PATH;
#[cfg(target_os = "macos")]
const OPEN_FLAGS: OFlags = OFlags::DIRECTORY;

/// Reason a directory cannot be used as the data root.
#[derive(Debug, thiserror::Error)]
pub enum RootError {
    #[error("could not use the data root `{}`: {source}", .path.display())]
    Io { path: PathBuf, source: io::Error },
    #[error(
        "the data root `{}` is or contains the home directory, whose startup files run outside \
         the sandbox",
        .0.display()
    )]
    ContainsHome(PathBuf),
    #[error(
        "`{}` is owned by another user. The data root must be owned by the user running Yonder, \
         and every parent directory or symlink leading to it must be owned by that user or root",
        .0.display()
    )]
    OtherOwner(PathBuf),
    #[error(
        "other users can write to `{path}`, which is on the way to the data root (mode {mode:04o}). \
         If they should not have write access, run `chmod go-w` on it",
        path = .path.display()
    )]
    OpenWay { path: PathBuf, mode: u32 },
    #[error(
        "other users can access the data root `{path}` (mode {mode:04o}). If they should not \
         have access, run `chmod 700` on it",
        path = .path.display()
    )]
    OpenToOthers { path: PathBuf, mode: u32 },
    #[error(
        "the user running Yonder cannot read, write and search the data root `{path}` (mode \
         {mode:04o}). Run `chmod 700` on it",
        path = .path.display()
    )]
    ClosedToOwner { path: PathBuf, mode: u32 },
    #[error(
        "could not check whether the data root contains the home directory `{}`: {source}",
        .path.display()
    )]
    Home { path: PathBuf, source: io::Error },
}

/// Creates the data root with mode 0700 if it is missing, verifies its ownership and permissions, and
/// returns an open handle to it.
///
/// An existing directory must allow full owner access and no access to other users. We refuse one that
/// does not, because changing its mode could break something else using the directory.
pub fn prepare(path: &Path, home: Option<&Path>) -> Result<File, RootError> {
    let io_error = |source| RootError::Io {
        path: path.to_owned(),
        source,
    };

    let real_path = resolve(path)?;

    if let Some(home) = home {
        match fs::canonicalize(home) {
            Ok(real_home) if real_home.starts_with(&real_path) => {
                return Err(RootError::ContainsHome(real_path));
            }
            // A home directory that does not exist has no startup files.
            Err(source) if source.kind() != io::ErrorKind::NotFound => {
                let path = home.to_owned();
                return Err(RootError::Home { path, source });
            }
            _ => {}
        }
    }

    // Use `rustix::fs::open` because `std` ignores `O_PATH` on musl builds.
    let descriptor = open(&real_path, OPEN_FLAGS | OFlags::CLOEXEC, Mode::empty())
        .map_err(|error| io_error(error.into()))?;
    let root = File::from(descriptor);
    let metadata = root.metadata().map_err(io_error)?;

    if metadata.uid() != our_user() {
        return Err(RootError::OtherOwner(real_path));
    }

    let mode = metadata.mode() & 0o7777;
    if mode & 0o077 != 0 {
        return Err(RootError::OpenToOthers {
            path: real_path,
            mode,
        });
    }
    if mode & 0o700 != 0o700 {
        return Err(RootError::ClosedToOwner {
            path: real_path,
            mode,
        });
    }

    Ok(root)
}

/// Resolves `path` without symlinks, creating any missing directories along the way.
///
/// If another user could modify a parent directory or symlink on the path, they could redirect us to a
/// private directory owned by our user, such as `~/.ssh`. We therefore walk the path one component at a
/// time and refuse any directory or symlink another user controls, matching OpenSSH's `StrictModes` rule
/// for the directories above `authorized_keys`.
fn resolve(path: &Path) -> Result<PathBuf, RootError> {
    let io_error = |source| RootError::Io {
        path: path.to_owned(),
        source,
    };

    let mut current = PathBuf::from("/");
    let mut names = names_in_reverse(path);
    let mut link_count = 0;

    while let Some(name) = names.pop() {
        if name == ".." {
            current.pop();
            continue;
        }

        let mode = fs::metadata(&current).map_err(io_error)?.mode() & 0o7777;
        let is_writable_by_others = mode & 0o022 != 0;
        // The sticky bit keeps users from replacing each other's entries in a shared directory.
        let is_sticky = mode & 0o1000 != 0;
        if is_writable_by_others && !is_sticky {
            return Err(RootError::OpenWay {
                path: current,
                mode,
            });
        }

        // Joining an absolute component (such as `/` from a symlink target) replaces `current`.
        let next = current.join(name);
        let metadata = match fs::symlink_metadata(&next) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => create(&next),
            result => result,
        }
        .map_err(io_error)?;

        if ![0, our_user()].contains(&metadata.uid()) {
            return Err(RootError::OtherOwner(next));
        }

        if metadata.is_symlink() {
            link_count += 1;
            if link_count > MAX_LINKS {
                return Err(io_error(Errno::LOOP.into()));
            }
            let target = fs::read_link(&next).map_err(io_error)?;
            names.extend(names_in_reverse(&target));
        } else if metadata.is_dir() {
            current = next;
        } else {
            return Err(io_error(io::ErrorKind::NotADirectory.into()));
        }
    }

    Ok(current)
}

fn names_in_reverse(path: &Path) -> Vec<OsString> {
    path.components()
        .rev()
        .map(|name| name.as_os_str().to_owned())
        .collect()
}

/// Creates a directory with mode 0700, succeeding if another connection created it concurrently.
fn create(path: &Path) -> io::Result<Metadata> {
    match DirBuilder::new().mode(0o700).create(path) {
        Err(error) if error.kind() != io::ErrorKind::AlreadyExists => Err(error),
        _ => fs::symlink_metadata(path),
    }
}

fn our_user() -> u32 {
    rustix::process::geteuid().as_raw()
}
