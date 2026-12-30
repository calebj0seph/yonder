//! Finding a directory's git repository without opening paths on another machine.
//!
//! Opening a path such as `\\server\share` authenticates to that server and sends a hash of the user's
//! password. Because an untrusted link or `.git` file can point to such a path, we follow them ourselves.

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

/// Maximum number of links followed when resolving a path, matching Linux's limit.
const MAX_LINKS: usize = 40;

/// Maximum number of bytes read from a `.git` file, which only contains a single path.
const MAX_GIT_FILE_SIZE: u64 = 64 * 1024;

/// Location of a git repository's working tree and git directory.
#[derive(Debug, PartialEq, Eq)]
pub struct Repository {
    /// Root directory of the working tree.
    pub top: PathBuf,
    /// Git directory for this working tree, which lives elsewhere for a submodule or linked worktree.
    pub git_directory: PathBuf,
}

/// Reason a repository path was not opened.
#[derive(Debug)]
pub enum Refused {
    /// The path leads to this location on another machine.
    Share(PathBuf),
    Io(io::Error),
}

impl From<io::Error> for Refused {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl Repository {
    /// Finds the repository containing `directory`. When `looks_above` is set, ancestor directories are also
    /// searched for the working tree root. Paths on the same network share as the synced directory `root`
    /// may be opened.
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

/// Returns the git directory for the working tree at `top`. Returns [`NotFound`](io::ErrorKind::NotFound)
/// when there is no `.git` (or a `.git` directory has no `HEAD`), and `None` when a `.git` file has no
/// `gitdir:` prefix.
fn find_git_directory(top: &Path, root: &Path) -> Result<Option<PathBuf>, Refused> {
    let (place, found) = open(&top.join(".git"), root)?;
    if found.metadata()?.is_dir() {
        // Git ignores a `.git` directory that is not a repository.
        open_part(&Dir::from_std_file(found), "HEAD".as_ref(), false)?;
        return Ok(Some(place));
    }

    let mut link = String::new();
    found.take(MAX_GIT_FILE_SIZE).read_to_string(&mut link)?;
    Ok(link
        .strip_prefix("gitdir:")
        .map(|target| top.join(target.trim())))
}

/// Opens a file or directory and returns it together with its link-free path. Refuses any path or
/// intermediate link pointing to another machine, unless `root` is on the same share.
///
/// Each component is opened relative to its parent directory rather than by full path, so a concurrent
/// link replacement cannot bypass the check.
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

    Err(io::Error::other("too many links in the path").into())
}

fn leaves_machine(path: &Path, root: &Path) -> bool {
    let share = cfg!(windows).then(|| share(path)).flatten();
    share.is_some() && share != self::share(root)
}

/// Walks `path` component by component and opens the target. Returns `Ok(Err(next))` with the rewritten
/// path if a link is encountered along the way.
fn walk(path: &Path, root: &Path) -> io::Result<Result<(PathBuf, File), PathBuf>> {
    // Start from the deepest ancestor shared with `root`, because `root`'s path contains no links.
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
            // No earlier component was a link, so `..` steps straight up to the parent directory.
            Component::ParentDir => {
                place.pop();
                directories.pop();
                if directories.is_empty() {
                    // No link led to the starting directory, so no link leads to its ancestors either.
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
                            let message = "Windows stores a file's content externally, for \
                                           example due to deduplication, and Yonder cannot read it";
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

/// Opens the starting directory for a walk. On Windows, requests no access rights to the directory itself.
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
    /// Target path of the link.
    Link(PathBuf),
    Other(File),
}

fn open_part(directory: &Dir, name: &OsStr, reads: bool) -> io::Result<Part> {
    let text = name
        .to_str()
        .ok_or_else(|| io::Error::other("a name in the path is not valid Unicode"))?;

    let opened = open_entry(directory, text, reads);
    let is_link = match &opened {
        Ok(file) => file.metadata()?.is_symlink(),
        // On Unix, `open_entry` passes `O_NOFOLLOW`, so opening a symlink fails.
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

/// Restores the `\\?\` prefix on a Windows link target pointing to a share or volume. `cap-std` strips
/// that prefix, which would otherwise make the target look like a relative path.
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

/// Returns the server and share name if Windows treats `path` as a network share. Unknown device-path
/// forms are treated as shares too.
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
