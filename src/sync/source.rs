//! Opening files in a synced directory while other programs may modify it concurrently.
//!
//! Another program can replace any directory with a link after we list it, redirecting us to a file that the
//! program itself cannot read. We therefore open each directory relative to its parent without following
//! links.

use std::{
    collections::VecDeque,
    ffi::OsString,
    fs::{File, Metadata},
    io::{self, ErrorKind},
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime},
};

use cap_std::fs::Dir;
#[cfg(unix)]
use rustix::fs::{Mode, OFlags, openat};
use serde::{Deserialize, Serialize};

use super::{index::Executable, path::WirePath};

#[cfg(test)]
pub mod tests;

/// File size and modification time, used to tell without reading a file that its content is probably
/// unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stat {
    pub size: u64,
    /// The modification time in nanoseconds since 1970.
    pub modified: i128,
}

impl Stat {
    pub fn of(metadata: &Metadata) -> io::Result<Self> {
        Ok(Self {
            size: metadata.len(),
            modified: nanoseconds(metadata.modified()?),
        })
    }

    /// Returns whether the initial `self.size` bytes read from a file were consistent at a single point in
    /// time, given its metadata before (`self`) and after (`now`) reading.
    ///
    /// A program can continuously append to a file such as a log. When the file has only grown,
    /// `is_same_again` re-reads the initial prefix to confirm it did not also change while we read it.
    pub fn is_steady(
        self,
        now: Self,
        is_same_again: impl FnOnce() -> io::Result<bool>,
    ) -> io::Result<bool> {
        Ok(now == self || now.size > self.size && is_same_again()?)
    }
}

/// Returns whether a file is executable according to the file system, checking only the bit `0o100`, which
/// is for the user who owns the file.
#[cfg(unix)]
pub fn executable(metadata: &Metadata) -> Executable {
    use std::os::unix::fs::PermissionsExt;

    executable_of_mode(metadata.permissions().mode())
}

/// Like [`executable`], for the Unix permissions `mode`.
#[cfg(unix)]
pub fn executable_of_mode(mode: u32) -> Executable {
    if mode & 0o100 != 0 {
        Executable::Yes
    } else {
        Executable::No
    }
}

/// Returns [`Executable::NotSpecified`], because Windows has no executable permission bit.
#[cfg(not(unix))]
pub fn executable(_metadata: &Metadata) -> Executable {
    Executable::NotSpecified
}

/// What an entry of a directory is, without following links.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    File,
    Directory,
    Symlink,
    /// A socket, named pipe or device.
    Special,
}

/// Outcome of attempting to open a regular file for reading.
pub enum Opened {
    File(File, Stat),
    /// Nothing exists at the path.
    Gone,
    /// Something other than a regular file is at the path, or an ancestor is no longer a directory.
    OtherKind,
}

/// Outcome of attempting to read a symlink.
pub enum Link {
    /// The target, with `/` as the separator.
    Target(Vec<u8>, Stat),
    /// Something other than a symlink is at the path, an ancestor is not a directory, or the symlink changed
    /// during the read.
    Changing,
    /// The target means nothing on a server, for the reason given. Only Windows has such symlinks.
    Unusable(&'static str),
}

/// Maximum number of subdirectories an [`Opener`] keeps open at once. In a deep tree, parallel scan threads
/// could otherwise hit the per-process open-file limit, which is often 1,024.
const MAX_OPEN: usize = 4;

/// Opens files and directories within a synced directory without following links.
///
/// Keeps the trailing subdirectories from the previous lookup open for reuse, because reopening every parent
/// directory per file takes several times longer than reading small files. On Windows, a directory cannot be
/// renamed while any subdirectory inside it is open, so call [`close`](Self::close) before any long wait.
/// The root handle itself stays open, because its path on disk can point to another directory later.
pub struct Opener {
    root: Arc<Dir>,
    /// Component names along the path to the last opened parent directory, from the root down.
    names: Vec<String>,
    /// Open handles for the trailing directories in `names` (at most [`MAX_OPEN`]).
    open: VecDeque<Dir>,
}

impl Opener {
    pub fn new(root: &Arc<Dir>) -> Self {
        Self {
            root: Arc::clone(root),
            names: Vec::new(),
            open: VecDeque::new(),
        }
    }

    /// Closes all cached subdirectory handles below the root.
    pub fn close(&mut self) {
        self.names.clear();
        self.open.clear();
    }

    /// Opens a file for reading.
    ///
    /// Returns [`OtherKind`](Opened::OtherKind) if a link replaces an ancestor directory, even if the link
    /// stays inside the root, because it could point to a file excluded by `.yonderignore`.
    pub fn open(&mut self, path: &WirePath) -> io::Result<Opened> {
        let is_file = |opened: &Opened| matches!(opened, Opened::File(..));
        self.find(|opener| opener.try_open(path), is_file)
    }

    fn try_open(&mut self, path: &WirePath) -> io::Result<Opened> {
        let parent = match self.open_parent(path) {
            Err(error) if is_not_found(&error) => return Ok(Opened::Gone),
            Err(error) if error.kind() == ErrorKind::NotADirectory => return Ok(Opened::OtherKind),
            parent => parent?,
        };

        let opened = open_entry(parent, path.name(), true).and_then(|file| {
            let metadata = file.metadata()?;
            if !metadata.is_file() {
                return Ok(Opened::OtherKind);
            }

            #[cfg(windows)]
            refuse_replaced_content(&metadata)?;
            let stat = Stat::of(&metadata)?;
            Ok(Opened::File(file, stat))
        });

        match opened {
            // Operating systems return different errors when opening a non-file entry.
            Err(error) => match parent.symlink_metadata(path.name()) {
                Ok(metadata) if !metadata.is_file() => Ok(Opened::OtherKind),
                Err(error) if is_gone(&error) => Ok(Opened::Gone),
                _ => Err(error),
            },
            opened => opened,
        }
    }

    /// Returns whether `path` is a real directory with no link replacing any ancestor directory. Returns
    /// [`NotFound`](ErrorKind::NotFound) if nothing exists at `path`.
    pub fn is_directory(&mut self, path: &WirePath) -> io::Result<bool> {
        self.find(
            |opener| opener.try_is_directory(path),
            |is_directory| *is_directory,
        )
    }

    fn try_is_directory(&mut self, path: &WirePath) -> io::Result<bool> {
        match self.open_parent(path) {
            Err(error) if error.kind() == ErrorKind::NotADirectory => Ok(false),
            parent => Ok(parent?.symlink_metadata(path.name())?.is_dir()),
        }
    }

    /// Returns the entry names in `path`'s parent directory.
    pub fn names_beside(&mut self, path: &WirePath) -> io::Result<Vec<OsString>> {
        let entries = self.open_parent(path)?.entries()?;
        entries.map(|entry| Ok(entry?.file_name())).collect()
    }

    /// Reads the target of a symlink.
    pub fn read_link(&mut self, path: &WirePath) -> io::Result<Link> {
        let is_steady = |link: &Link| !matches!(link, Link::Changing);
        self.find(|opener| opener.try_read_link(path), is_steady)
    }

    fn try_read_link(&mut self, path: &WirePath) -> io::Result<Link> {
        let root = Arc::clone(&self.root);
        match self.open_parent(path) {
            Err(error) if error.kind() == ErrorKind::NotADirectory => Ok(Link::Changing),
            parent => read_link_entry(&root, parent?, path),
        }
    }

    /// Runs `look`, and if cached parent directories were open and it fails or `is_found` returns `false`,
    /// closes them and retries once from the root, because a cached directory can have been replaced.
    fn find<T>(
        &mut self,
        look: impl Fn(&mut Self) -> io::Result<T>,
        is_found: impl Fn(&T) -> bool,
    ) -> io::Result<T> {
        let was_open = !self.open.is_empty();
        match look(self) {
            Ok(found) if is_found(&found) => Ok(found),
            _ if was_open => {
                self.close();
                look(self)
            }
            other => other,
        }
    }

    /// Opens and returns `path`'s parent directory.
    fn open_parent(&mut self, path: &WirePath) -> io::Result<&Dir> {
        #[cfg(test)]
        crate::test_moments::fail_if_requested(path.as_str())?;

        let mut names: Vec<_> = path.as_str().split('/').collect();
        names.pop();

        let shared = self
            .names
            .iter()
            .zip(&names)
            .take_while(|(open, name)| open == *name)
            .count();
        let unshared = self.names.len() - shared;
        self.names.truncate(shared);
        self.open.truncate(self.open.len().saturating_sub(unshared));

        if self.open.is_empty() {
            // No cached handles remain, so reopen from the root.
            self.names.clear();
        }

        for name in &names[self.names.len()..] {
            let directory = open_directory(self.open.back().unwrap_or(&self.root), name)?;

            if self.open.len() == MAX_OPEN {
                self.open.pop_front();
            }
            self.names.push((*name).to_owned());
            self.open.push_back(directory);
        }

        Ok(self.open.back().unwrap_or(&self.root))
    }
}

/// Returns whether `path` in `root` still refers to the open `file`, including matching capitalisation.
/// Otherwise the file can have moved to a path excluded by `.yonderignore`.
#[cfg(windows)]
pub fn leads_to(root: &Arc<Dir>, path: &WirePath, file: &File) -> io::Result<bool> {
    // Windows returns canonical paths in the same format for both handles regardless of how they were
    // opened.
    let mut expected = winx::file::get_file_path(&root.try_clone()?.into_std_file())?;
    expected.extend(path.as_str().split('/'));

    // Comparing `Path` directly would treat different path spellings as equal.
    Ok(winx::file::get_file_path(file)?.as_os_str() == expected.as_os_str())
}

/// Returns whether `path` in `root` still refers to the open `file`. Otherwise the file can have moved to a
/// path excluded by `.yonderignore`.
#[cfg(unix)]
pub fn leads_to(root: &Arc<Dir>, path: &WirePath, file: &File) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt;

    use cap_std::fs::MetadataExt as _;

    // Walk fresh from `root` because a cached parent directory could have moved together with the file.
    let mut opener = Opener::new(root);
    let found = opener
        .open_parent(path)
        .and_then(|parent| parent.symlink_metadata(path.name()));
    match found {
        Err(error) if is_gone(&error) => Ok(false),
        found => {
            let at_path = found?;
            let open_file = file.metadata()?;
            Ok((at_path.dev(), at_path.ino()) == (open_file.dev(), open_file.ino()))
        }
    }
}

/// Opens a directory without following links. Any other entry, including a link to a directory, returns
/// [`NotADirectory`](ErrorKind::NotADirectory).
#[cfg(unix)]
pub fn open_directory(parent: &Dir, name: &str) -> io::Result<Dir> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let directory = openat(parent, name, flags, Mode::empty())?;
    Ok(Dir::from_std_file(directory.into()))
}

/// Opens a directory without following links. Any other entry, including a link to a directory, returns
/// [`NotADirectory`](ErrorKind::NotADirectory).
#[cfg(windows)]
pub fn open_directory(parent: &Dir, name: &str) -> io::Result<Dir> {
    let directory = open_entry(parent, name, true)?;
    if !directory.metadata()?.is_dir() {
        return Err(ErrorKind::NotADirectory.into());
    }

    Ok(Dir::from_std_file(directory))
}

/// Opens the entry `name` inside `directory` without following links. Fails if the entry is a link.
#[cfg(unix)]
pub fn open_entry(directory: &Dir, name: &str, _reads: bool) -> io::Result<File> {
    // Without `NONBLOCK`, opening a named pipe blocks until the other end opens it.
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    Ok(openat(directory, name, flags, Mode::empty())?.into())
}

/// Opens the entry `name` inside `directory` without following links, opening a link itself rather than its
/// target. When `reads` is `false`, opens with zero access rights so the handle can traverse into a
/// directory without needing read permissions on it.
#[cfg(windows)]
pub fn open_entry(directory: &Dir, name: &str, reads: bool) -> io::Result<File> {
    use cap_std::fs::{OpenOptions, OpenOptionsExt};
    use winsafe::co::FILE_FLAG;

    // Windows requires `BACKUP_SEMANTICS` to open a directory handle.
    let flags = FILE_FLAG::OPEN_REPARSE_POINT | FILE_FLAG::BACKUP_SEMANTICS;

    let mut options = OpenOptions::new();
    options.read(true).custom_flags(flags.raw());
    if !reads {
        options.access_mode(0);
    }

    let opened = match directory.open_with(name, &options) {
        // `cap-std` rejects legacy DOS device names such as `aux.c` as `NotFound`, even though Windows
        // allows files with those names. Appending `/_/..` bypasses that check and opens the same file.
        Err(error) if error.kind() == ErrorKind::NotFound => {
            directory.open_with(format!("{name}/_/.."), &options)
        }
        opened => opened,
    };

    Ok(opened?.into_std())
}

/// Returns whether a symlink's target can lead to the same place on a server.
fn is_relative(target: &Path) -> bool {
    !target.has_root()
}

/// Returns whether the whole content of a file is a symlink's target as git writes it, and the target can lead
/// to the same place on a server. The caller checks the length.
pub fn is_link_target(content: &[u8]) -> bool {
    !content.is_empty()
        && str::from_utf8(content)
            .is_ok_and(|target| !target.contains(char::is_control) && is_relative(target.as_ref()))
}

/// Reads the target of the symlink at `path` in `root`, whose parent directory is `directory`.
#[cfg(unix)]
fn read_link_entry(_root: &Arc<Dir>, directory: &Dir, path: &WirePath) -> io::Result<Link> {
    let name = path.name();
    let stat = || {
        let metadata = directory.symlink_metadata(name)?;
        io::Result::Ok(Stat {
            size: metadata.len(),
            modified: nanoseconds(metadata.modified()?.into_std()),
        })
    };

    let before = stat()?;
    let target = match directory.read_link_contents(name) {
        // The entry is not a symlink.
        Err(error) if error.kind() == ErrorKind::InvalidInput => return Ok(Link::Changing),
        target => target?,
    };
    if stat()? != before {
        return Ok(Link::Changing);
    }

    let target = target.into_os_string().into_encoded_bytes();
    Ok(Link::Target(target, before))
}

/// Reads the target of the symlink at `path` in `root`, whose parent directory is `directory`.
#[cfg(windows)]
fn read_link_entry(root: &Arc<Dir>, directory: &Dir, path: &WirePath) -> io::Result<Link> {
    let link = open_entry(directory, path.name(), false)?;
    let metadata = link.metadata()?;
    if !metadata.is_symlink() {
        return Ok(Link::Changing);
    }

    let target = match winx::file::read_link(&link) {
        // `winx` knows only symlinks and junctions.
        Err(error) if error.kind() == ErrorKind::Other => {
            return Ok(Link::Unusable(
                "a special kind of link, such as one made by the Windows Subsystem for Linux",
            ));
        }
        target => target?,
    };

    // `winx` returns the target `\\server\share` as `UNC\server\share`, which looks relative. The standard
    // library returns it unchanged, but reads a path, where another link can be by now.
    let target_at_path = std::fs::read_link(winx::file::get_file_path(&link)?)?;
    if !is_relative(&target_at_path) {
        return Ok(Link::Unusable(
            "a junction or a symlink to an absolute path. Yonder copies a symlink only if its target \
             is relative",
        ));
    }
    // `.yonderignore` can exclude a symlink that Windows finds under `path` in other capitals.
    if target_at_path != target || !leads_to(root, path, &link)? {
        return Ok(Link::Changing);
    }

    let Some(target) = target.to_str() else {
        return Ok(Link::Unusable(
            "a symlink whose target is not valid Unicode",
        ));
    };
    let target = target.replace('\\', "/").into_bytes();
    Ok(Link::Target(target, Stat::of(&metadata)?))
}

/// Returns whether a non-link file is a reparse point whose content is stored externally.
#[cfg(windows)]
pub fn has_replaced_content(metadata: &Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;

    use winsafe::co::FILE_ATTRIBUTE;

    metadata.file_attributes() & FILE_ATTRIBUTE::REPARSE_POINT.raw() != 0
}

/// Returns an error for a file whose content a Windows filter driver stores externally, such as with
/// deduplication. Because we open files with `OPEN_REPARSE_POINT` to detect links, the driver does not
/// supply the file's content.
#[cfg(windows)]
fn refuse_replaced_content(metadata: &Metadata) -> io::Result<()> {
    if has_replaced_content(metadata) {
        let message = "Windows stores this file's content externally, for example due to \
                       deduplication, so Yonder cannot read it. Exclude it with `.yonderignore`";
        return Err(io::Error::new(ErrorKind::Unsupported, message));
    }

    Ok(())
}

/// Returns whether `error` indicates that nothing exists at a path, even if something other than a directory
/// is above it now.
pub fn is_gone(error: &io::Error) -> bool {
    is_not_found(error) || error.kind() == ErrorKind::NotADirectory
}

/// Returns whether `error` indicates that a path or a directory above it does not exist.
pub fn is_not_found(error: &io::Error) -> bool {
    // Rust also returns `NotFound` when Windows cannot reach the drive or the network share, so only
    // `ERROR_FILE_NOT_FOUND` (2) and `ERROR_PATH_NOT_FOUND` (3) count there.
    #[cfg(windows)]
    if let Some(code) = error.raw_os_error() {
        return matches!(code, 2 | 3);
    }

    error.kind() == ErrorKind::NotFound
}

/// Returns `time` in nanoseconds since the Unix epoch (negative for earlier times).
pub fn nanoseconds(time: SystemTime) -> i128 {
    let nanoseconds = |duration: Duration| i128::try_from(duration.as_nanos()).unwrap_or(i128::MAX);
    match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(after) => nanoseconds(after),
        Err(before) => -nanoseconds(before.duration()),
    }
}
