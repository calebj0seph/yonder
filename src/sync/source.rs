//! Opening the files of a synced directory, which other programs change at the same time.
//!
//! A program can put a link in the place of any directory after we have listed it, and so lead us to a file
//! that the program may not read itself. We therefore open each directory by its name in its parent, and
//! follow no link.

use std::{
    collections::VecDeque,
    ffi::OsString,
    fs::{File, Metadata},
    io::{self, ErrorKind},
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

/// What shows without reading a file that its content is probably the same.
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

    /// Whether the content that was read from a file, up to the size that it had at first, was there at one
    /// moment. `self` is how the file looked at first, and `now` how it looks after that.
    ///
    /// A program can add to the file all the time, for example to a log. When the file has only grown, the
    /// same part must be the same again, for which `is_same_again` reads it a second time. Otherwise the
    /// program could also have changed it while we read.
    pub fn is_steady(
        self,
        now: Self,
        is_same_again: impl FnOnce() -> io::Result<bool>,
    ) -> io::Result<bool> {
        Ok(now == self || now.size > self.size && is_same_again()?)
    }
}

/// Returns whether the file system says that a file can be run, for which only `0o100` counts.
#[cfg(unix)]
pub fn executable(metadata: &Metadata) -> Executable {
    use std::os::unix::fs::PermissionsExt;

    if metadata.permissions().mode() & 0o100 != 0 {
        Executable::Yes
    } else {
        Executable::No
    }
}

/// Windows has no such bit.
#[cfg(not(unix))]
pub fn executable(_metadata: &Metadata) -> Executable {
    Executable::NotSpecified
}

/// What is at the path of a file that we want to read.
pub enum Opened {
    File(File, Stat),
    /// Nothing is there.
    Gone,
    /// Something else is there now, such as a link, which we do not follow.
    OtherKind,
}

/// How many directories an [`Opener`] keeps open. In a deep tree, the threads of a scan could otherwise
/// reach the limit for the open files of a process, which is often 1,024.
const MAX_OPEN: usize = 4;

/// Opens the files of a synced directory.
///
/// The last directories on the way to the last file stay open for the next one, because opening them for
/// each file takes several times as long as reading small files. On Windows, nobody can rename a directory
/// while one inside it is open, so [`close`](Self::close) them before anything that takes long. The root
/// itself stays open, because its path can lead to another directory later.
pub struct Opener {
    root: Arc<Dir>,
    /// The names of the directories that lead to the last file, from the root down.
    names: Vec<String>,
    /// The last directories in `names`.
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

    /// Closes the directories below the root.
    pub fn close(&mut self) {
        self.names.clear();
        self.open.clear();
    }

    /// Opens a file for reading.
    ///
    /// A link in the place of a directory above the file gives [`OtherKind`](Opened::OtherKind), even when
    /// it stays in the root, because it can lead to a file that `.yonderignore` leaves out.
    pub fn open(&mut self, path: &WirePath) -> io::Result<Opened> {
        let is_file = |opened: &Opened| matches!(opened, Opened::File(..));
        self.find(|opener| opener.try_open(path), is_file)
    }

    fn try_open(&mut self, path: &WirePath) -> io::Result<Opened> {
        let parent = match self.open_parent(path) {
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Opened::Gone),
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
            // The error for something that is not a file differs between the systems.
            Err(error) => match parent.symlink_metadata(path.name()) {
                Ok(metadata) if !metadata.is_file() => Ok(Opened::OtherKind),
                Err(error) if is_gone(&error) => Ok(Opened::Gone),
                _ => Err(error),
            },
            opened => opened,
        }
    }

    /// Whether a directory is at a path, and no link in the place of one above it. Gives
    /// [`NotFound`](ErrorKind::NotFound) when nothing is there.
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

    /// Returns the names in the directory that holds a path.
    pub fn names_beside(&mut self, path: &WirePath) -> io::Result<Vec<OsString>> {
        let entries = self.open_parent(path)?.entries()?;
        entries.map(|entry| Ok(entry?.file_name())).collect()
    }

    /// Reads the target of a symlink. Gives [`InvalidInput`](ErrorKind::InvalidInput) when something else
    /// is there, or a link in the place of a directory above it.
    pub fn read_link(&mut self, path: &WirePath) -> io::Result<(Vec<u8>, Stat)> {
        self.find(|opener| opener.try_read_link(path), |_| true)
    }

    fn try_read_link(&mut self, path: &WirePath) -> io::Result<(Vec<u8>, Stat)> {
        let parent = self.open_parent(path).map_err(|error| match error.kind() {
            ErrorKind::NotADirectory => ErrorKind::InvalidInput.into(),
            _ => error,
        })?;
        let stat = || {
            let metadata = parent.symlink_metadata(path.name())?;
            io::Result::Ok(Stat {
                size: metadata.len(),
                modified: nanoseconds(metadata.modified()?.into_std()),
            })
        };
        let before = stat()?;
        let target = parent.read_link_contents(path.name())?;
        if stat()? != before {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok((target.into_os_string().into_encoded_bytes(), before))
    }

    /// Looks for something, and looks again from the root when it is not in the open directories. Another
    /// directory can have taken the place of one of them, and have it.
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

    /// Opens the directory that holds a path.
    fn open_parent(&mut self, path: &WirePath) -> io::Result<&Dir> {
        let mut names: Vec<_> = path.as_str().split('/').collect();
        names.pop();
        let shared = self.names.iter().zip(&names);
        let shared = shared.take_while(|(open, name)| open == *name).count();
        let left = self.names.len() - shared;
        self.names.truncate(shared);
        self.open.truncate(self.open.len().saturating_sub(left));
        if self.open.is_empty() {
            // The way starts at the root again.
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

/// Whether a path in the synced directory still leads to an open file, also in its capitalisation. Otherwise
/// the file can be where `.yonderignore` leaves it out.
#[cfg(windows)]
pub fn leads_to(root: &Arc<Dir>, path: &WirePath, file: &File) -> io::Result<bool> {
    // Windows writes the paths of both handles in the same way, whatever paths led to them.
    let mut expected = winx::file::get_file_path(&root.try_clone()?.into_std_file())?;
    expected.extend(path.as_str().split('/'));
    // `==` would also be true for different forms of a path.
    Ok(winx::file::get_file_path(file)?.as_os_str() == expected.as_os_str())
}

/// Whether a path in the synced directory still leads to an open file. Otherwise the file can be where
/// `.yonderignore` leaves it out.
#[cfg(unix)]
pub fn leads_to(root: &Arc<Dir>, path: &WirePath, file: &File) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt;

    use cap_std::fs::MetadataExt as _;

    // A directory that is open already can have moved with the file.
    let mut opener = Opener::new(root);
    let found = opener
        .open_parent(path)
        .and_then(|parent| parent.symlink_metadata(path.name()));
    match found {
        Err(error) if is_gone(&error) => Ok(false),
        found => {
            let (found, file) = (found?, file.metadata()?);
            Ok((found.dev(), found.ino()) == (file.dev(), file.ino()))
        }
    }
}

/// Opens a directory. Anything else gives [`NotADirectory`](ErrorKind::NotADirectory), even a link to a
/// directory.
#[cfg(unix)]
pub fn open_directory(parent: &Dir, name: &str) -> io::Result<Dir> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let directory = openat(parent, name, flags, Mode::empty())?;
    Ok(Dir::from_std_file(directory.into()))
}

/// Opens a directory. Anything else gives [`NotADirectory`](ErrorKind::NotADirectory), even a link to a
/// directory.
#[cfg(windows)]
pub fn open_directory(parent: &Dir, name: &str) -> io::Result<Dir> {
    let directory = open_entry(parent, name, true)?;
    if !directory.metadata()?.is_dir() {
        return Err(ErrorKind::NotADirectory.into());
    }
    Ok(Dir::from_std_file(directory))
}

/// Opens what has a name in a directory. A link gives an error.
#[cfg(unix)]
pub fn open_entry(directory: &Dir, name: &str, _reads: bool) -> io::Result<File> {
    // Without `NONBLOCK`, opening a named pipe waits for its other end.
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    Ok(openat(directory, name, flags, Mode::empty())?.into())
}

/// Opens what has a name in a directory. A link is opened itself, and leads nowhere. Without `reads`, the user
/// needs no rights for what is there, and can use it only to open something in it.
#[cfg(windows)]
pub fn open_entry(directory: &Dir, name: &str, reads: bool) -> io::Result<File> {
    use cap_std::fs::{OpenOptions, OpenOptionsExt};
    use winsafe::co::FILE_FLAG;

    // Windows opens a directory only with `BACKUP_SEMANTICS`.
    let flags = FILE_FLAG::OPEN_REPARSE_POINT | FILE_FLAG::BACKUP_SEMANTICS;
    let mut options = OpenOptions::new();
    options.read(true).custom_flags(flags.raw());
    if !reads {
        options.access_mode(0);
    }
    let opened = match directory.open_with(name, &options) {
        // `cap-std` reports each name that was a device once, such as `aux.c`, as missing, although
        // Windows has files with these names. It accepts them in a path that ends in `..`, which leads to
        // the same file.
        Err(error) if error.kind() == ErrorKind::NotFound => {
            directory.open_with(format!("{name}/_/.."), &options)
        }
        opened => opened,
    };
    Ok(opened?.into_std())
}

/// Whether a file that is no link has its content elsewhere.
#[cfg(windows)]
pub fn has_replaced_content(metadata: &Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;

    use winsafe::co::FILE_ATTRIBUTE;

    metadata.file_attributes() & FILE_ATTRIBUTE::REPARSE_POINT.raw() != 0
}

/// Gives an error for a file whose content a driver of Windows keeps elsewhere, as deduplication does. We
/// open a file in a way that shows links, and the driver does not provide the content then.
#[cfg(windows)]
fn refuse_replaced_content(metadata: &Metadata) -> io::Result<()> {
    if has_replaced_content(metadata) {
        let message = "Windows keeps its content in another place, for example because of \
                       deduplication, and Yonder cannot read it there. Leave it out with \
                       `.yonderignore`";
        return Err(io::Error::new(ErrorKind::Unsupported, message));
    }
    Ok(())
}

/// Whether an error says that nothing is at a path.
pub fn is_gone(error: &io::Error) -> bool {
    matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

/// Returns the time since 1970, which is negative for an earlier time.
pub fn nanoseconds(time: SystemTime) -> i128 {
    let nanoseconds = |duration: Duration| i128::try_from(duration.as_nanos()).unwrap_or(i128::MAX);
    match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(after) => nanoseconds(after),
        Err(before) => -nanoseconds(before.duration()),
    }
}
