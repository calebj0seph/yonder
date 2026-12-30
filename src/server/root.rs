//! The directory that holds every sync on a server.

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

/// The number of symlinks after which we give up on a path, which is the limit of Linux.
const MAX_LINKS: u32 = 40;

/// Opens a directory that its owner cannot read, so that we can report its mode.
#[cfg(target_os = "linux")]
const OPEN_FLAGS: OFlags = OFlags::PATH;
#[cfg(target_os = "macos")]
const OPEN_FLAGS: OFlags = OFlags::DIRECTORY;

/// The reason that a directory cannot be the data root.
#[derive(Debug, thiserror::Error)]
pub enum RootError {
    #[error("could not use the data root `{}`: {source}", .path.display())]
    Io { path: PathBuf, source: io::Error },
    #[error(
        "the data root `{}` contains the home directory, whose startup files run outside the \
         sandbox",
        .0.display()
    )]
    ContainsHome(PathBuf),
    #[error(
        "`{}` belongs to another user. The data root must belong to the user that runs Yonder, and \
         everything on the way to it to that user or root",
        .0.display()
    )]
    OtherOwner(PathBuf),
    #[error(
        "other users can change the directory `{path}` on the way to the data root, which has mode \
         {mode:04o}. If they should not, run `chmod go-w` on it",
        path = .path.display()
    )]
    OpenWay { path: PathBuf, mode: u32 },
    #[error(
        "other users can access the data root `{path}`, which has mode {mode:04o}. If they should \
         not, run `chmod 700` on it",
        path = .path.display()
    )]
    OpenToOthers { path: PathBuf, mode: u32 },
    #[error(
        "the user that runs Yonder cannot read, write and search the data root `{path}`, which has \
         mode {mode:04o}. Run `chmod 700` on it",
        path = .path.display()
    )]
    ClosedToOwner { path: PathBuf, mode: u32 },
    #[error(
        "could not find out whether the data root contains the home directory `{}`: {source}",
        .path.display()
    )]
    Home { path: PathBuf, source: io::Error },
}

/// Creates the data root with mode 0700 when it is missing, and returns a handle to it.
///
/// An existing directory must be as private as a new one. We refuse one that is not, because
/// changing its mode could break something else that uses the directory.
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
    // The standard library ignores `O_PATH` in a build with musl.
    let root = open(&real_path, OPEN_FLAGS | OFlags::CLOEXEC, Mode::empty());
    let root = File::from(root.map_err(|error| io_error(error.into()))?);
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

/// Returns the path without symlinks, and creates the directories that are missing.
///
/// Another user who could change a directory or a symlink on the way could lead us to any private
/// directory of our own user, such as `~/.ssh`. We therefore follow the path one name at a time,
/// and refuse everything that another user controls. OpenSSH's `StrictModes` has the same rule for
/// the directories above `authorized_keys`.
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
        // The sticky bit keeps users from replacing each other's entries in a shared directory.
        if mode & 0o022 != 0 && mode & 0o1000 == 0 {
            return Err(RootError::OpenWay {
                path: current,
                mode,
            });
        }

        // An absolute name, which starts a path, replaces the current one.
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
    let names = path.components().rev();
    names.map(|name| name.as_os_str().to_owned()).collect()
}

/// Creates a directory, unless another connection has just created it.
fn create(path: &Path) -> io::Result<Metadata> {
    match DirBuilder::new().mode(0o700).create(path) {
        Err(error) if error.kind() != io::ErrorKind::AlreadyExists => Err(error),
        _ => fs::symlink_metadata(path),
    }
}

fn our_user() -> u32 {
    rustix::process::geteuid().as_raw()
}
