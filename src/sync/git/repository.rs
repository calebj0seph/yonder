//! Finding the repository of a directory, without opening anything on another machine.
//!
//! Opening a path like `\\server\share` logs in to that server, and tells it a hash of the user's password. A
//! link or a `.git` file from someone else can have such a path, so we follow them ourselves.

use std::{
    ffi::OsStr,
    fs::File,
    io::{self, Read},
    path::{Component, Path, PathBuf},
};

use cap_std::fs::Dir;

#[cfg(windows)]
use crate::sync::source::has_replaced_content;
use crate::sync::source::open_entry;

#[cfg(test)]
mod tests;

/// The number of links on the way to one file that we follow. Linux has the same limit.
const MAX_LINKS: usize = 40;

/// The most that we read of a `.git` file, in bytes. It holds only one path.
const MAX_GIT_FILE_SIZE: u64 = 64 * 1024;

/// The place of a repository's index.
#[derive(Debug, PartialEq, Eq)]
pub struct Repository {
    /// The top of the working tree.
    pub top: PathBuf,
    /// Git's directory for the working tree, which is elsewhere for a submodule and a linked worktree.
    pub git_directory: PathBuf,
}

/// The reason that a path was not opened.
#[derive(Debug)]
pub enum Refused {
    /// It leads to this place on another machine.
    Share(PathBuf),
    Io(io::Error),
}

impl From<io::Error> for Refused {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl Repository {
    /// Finds the repository that holds a directory. With `looks_above`, a directory above can be the top of its
    /// working tree. `root` is the synced directory, and what is on the same share may be opened.
    pub fn find(
        directory: &Path,
        looks_above: bool,
        root: &Path,
    ) -> Result<Option<Self>, (PathBuf, Refused)> {
        let depth = if looks_above { usize::MAX } else { 1 };
        for top in directory.ancestors().take(depth) {
            let git_directory = match find_git_directory(top, root) {
                Err(Refused::Io(error)) if is_missing(&error) => continue,
                found => found.map_err(|refused| (top.to_owned(), refused))?,
            };
            return Ok(git_directory.map(|git_directory| Self {
                top: top.to_owned(),
                git_directory,
            }));
        }
        Ok(None)
    }
}

/// Returns git's directory for the working tree `top`. Gives [`NotFound`](io::ErrorKind::NotFound) when there
/// is no `.git`, and `None` for one that git does not accept either.
fn find_git_directory(top: &Path, root: &Path) -> Result<Option<PathBuf>, Refused> {
    let (place, found) = open(&top.join(".git"), root)?;
    if found.metadata()?.is_dir() {
        // Git passes over a directory with that name that is no repository.
        open_part(&Dir::from_std_file(found), "HEAD".as_ref(), false)?;
        return Ok(Some(place));
    }
    let mut link = String::new();
    found.take(MAX_GIT_FILE_SIZE).read_to_string(&mut link)?;
    Ok(link
        .strip_prefix("gitdir:")
        .map(|target| top.join(target.trim())))
}

/// Opens a file or a directory, and returns it with its path without links. No part of the path, and no link on
/// the way, leads to another machine, unless `root` is on the same share.
///
/// Each part is opened by its name in the directory before it, and not by the path. Someone who puts a link
/// there meanwhile cannot lead us past the check.
pub fn open(path: &Path, root: &Path) -> Result<(PathBuf, File), Refused> {
    let mut path = path.to_owned();
    for _ in 0..=MAX_LINKS {
        if leaves_machine(&path, root) {
            return Err(Refused::Share(path));
        }
        match walk(&path, root)? {
            Ok(found) => return Ok(found),
            Err(other) => path = other,
        }
    }
    Err(io::Error::other("too many links lead to it").into())
}

fn leaves_machine(path: &Path, root: &Path) -> bool {
    let share = cfg!(windows).then(|| share(path)).flatten();
    share.is_some() && share != self::share(root)
}

/// Opens what is at a path. Returns the path at which to look instead when a link is on the way.
fn walk(path: &Path, root: &Path) -> io::Result<Result<(PathBuf, File), PathBuf>> {
    // Nobody looks for links on the way to the synced directory, whose path has none.
    let mut starts = path.ancestors();
    let start = starts.find(|start| root.starts_with(start) || start.parent().is_none());
    let mut place = start.expect("the last one has no parent").to_owned();
    let mut parts = path
        .strip_prefix(&place)
        .expect("it starts so")
        .components();
    let mut directories = vec![Dir::from_std_file(open_start(&place)?)];
    while let Some(part) = parts.next() {
        match part {
            // Nothing before it is a link, so this is the directory above.
            Component::ParentDir => {
                place.pop();
                directories.pop();
                if directories.is_empty() {
                    // No link leads to the start, so none leads to what is above it.
                    directories.push(Dir::from_std_file(open_start(&place)?));
                }
            }
            Component::Normal(name) => {
                let directory = directories.last().expect("one is left");
                let is_last = parts.as_path().as_os_str().is_empty();
                match open_part(directory, name, is_last)? {
                    Part::Link(target) => {
                        return Ok(Err(place.join(target).join(parts.as_path())));
                    }
                    Part::Other(file) => {
                        place.push(name);
                        #[cfg(windows)]
                        if is_last && has_replaced_content(&file.metadata()?) {
                            let message = "Windows keeps the content of a file in another place, for \
                                           example because of deduplication, and Yonder cannot read it \
                                           there";
                            return Err(io::Error::other(message));
                        }
                        if is_last {
                            return Ok(Ok((place, file)));
                        }
                        directories.push(Dir::from_std_file(file));
                    }
                }
            }
            Component::CurDir | Component::Prefix(_) | Component::RootDir => {}
        }
    }
    let last = directories.pop().expect("one is left");
    Ok(Ok((place, last.into_std_file())))
}

/// Opens the directory at which a walk starts. The user may need no rights for it but those for what is in it.
fn open_start(place: &Path) -> io::Result<File> {
    let mut options = File::options();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;

        let flags = winsafe::co::FILE_FLAG::BACKUP_SEMANTICS;
        options.access_mode(0).custom_flags(flags.raw());
    }
    options.open(place)
}

enum Part {
    /// The path to which it leads.
    Link(PathBuf),
    Other(File),
}

fn open_part(directory: &Dir, name: &OsStr, reads: bool) -> io::Result<Part> {
    let text = name
        .to_str()
        .ok_or_else(|| io::Error::other("a name on the way is not valid Unicode"))?;
    let opened = open_entry(directory, text, reads);
    let is_link = match &opened {
        Ok(file) => file.metadata()?.is_symlink(),
        // Linux opens no link.
        Err(_) => {
            cfg!(unix)
                && directory
                    .symlink_metadata(name)
                    .is_ok_and(|found| found.is_symlink())
        }
    };
    Ok(if is_link {
        Part::Link(with_prefix(directory.read_link_contents(name)?))
    } else {
        Part::Other(opened?)
    })
}

/// Restores the start of a link's target on another volume or on a share. `cap-std` leaves it out, and the target
/// then looks like a relative one.
fn with_prefix(target: PathBuf) -> PathBuf {
    let text = target.to_string_lossy();
    let lower = text.to_lowercase();
    let is_absolute = lower.starts_with("unc\\") || lower.starts_with("volume{");
    if cfg!(windows) && is_absolute {
        PathBuf::from(format!(r"\\?\{text}"))
    } else {
        target
    }
}

/// Returns the server and the name of the share if Windows takes a path for one on another machine. A form that
/// we do not know counts as a share too.
fn share(path: &Path) -> Option<String> {
    let path = path.to_string_lossy().replace('/', "\\").to_lowercase();
    let devices = [r"\\?\", r"\\.\", r"\??\"];
    let device = devices.iter().find_map(|start| path.strip_prefix(start));
    let place = match device {
        Some(device) if device.as_bytes().get(1) == Some(&b':') => return None,
        Some(device) if device.starts_with("volume{") => return None,
        Some(device) => device.strip_prefix("unc\\").unwrap_or(device),
        None => path.strip_prefix(r"\\")?,
    };
    let names = place.split('\\').filter(|name| !name.is_empty()).take(2);
    Some(names.collect::<Vec<_>>().join("\\"))
}

pub fn is_missing(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
    )
}
