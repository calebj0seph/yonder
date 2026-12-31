//! Safe traversal of a sync's directory on the server while other programs work in it concurrently.
//!
//! Any path component can have become a link, a file or a mount point since Yonder created it. We therefore
//! open each directory by name from its parent without following links, and only use it if it is a real
//! directory on the same mount as the data root.

use std::{
    collections::VecDeque,
    fs::File,
    io::{self, Read, Seek},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use cap_std::fs::Dir;
use rayon::ThreadPool;

use super::system::{self, Kind, Status};
use crate::sync::{
    blocks::{BlockList, block_length, turn_for},
    index::{ContentId, Entry},
    name::SyncName,
    path::WirePath,
};

#[cfg(test)]
mod tests;

#[cfg(test)]
thread_local! {
    /// Callback run by tests after the next read of a file in a sync's directory.
    pub static DURING_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Counts progress steps while working in a directory. As long as this counter increases, a slow request is
/// making progress rather than stuck, for example on an unresponsive disk.
#[derive(Default)]
pub struct Steps(AtomicU64);

impl Steps {
    pub fn add(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    pub fn count(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

pub struct SyncDirectory {
    pub directory: Dir,
    pub steps: Arc<Steps>,
    /// Mount ID of the data root.
    mount: u64,
    #[cfg(test)]
    pub name: SyncName,
}

impl SyncDirectory {
    pub fn open(root: &Dir, name: &SyncName, steps: Arc<Steps>) -> io::Result<Self> {
        let mount = system::mount_of(root)?;

        let directory = system::open_directory(root, name.as_str())
            .map_err(|error| directory_unavailable(name, &error))?;

        if system::mount_of(&directory)? != mount {
            return Err(io::Error::other(format!(
                "something is mounted on `{name}` in the data root, and Yonder never modifies \
                 what is mounted. Unmount it on the server and run the command again"
            )));
        }

        Ok(Self {
            directory,
            steps,
            mount,
            #[cfg(test)]
            name: name.clone(),
        })
    }

    /// Returns a [`Position`] in this directory. Visiting paths in order opens most directories only once.
    pub fn position(&self) -> Position<'_> {
        Position {
            sync: self,
            names: Vec::new(),
            open: VecDeque::new(),
        }
    }
}

fn directory_unavailable(name: &SyncName, error: &io::Error) -> io::Error {
    let message = match error.kind() {
        io::ErrorKind::NotFound => format!(
            "the directory `{name}` in the data root is missing. Run `yonder sync create` \
             again with the same directory, name and servers to recreate it"
        ),
        io::ErrorKind::NotADirectory => format!(
            "`{name}` in the data root is no longer a directory. Move it out of the way \
             on the server, then run `yonder sync create` again with the same directory, \
             name and servers"
        ),
        _ => format!("could not open the directory `{name}` in the data root: {error}"),
    };
    io::Error::new(error.kind(), message)
}

/// Maximum number of subdirectories that a [`Position`] keeps open. In a deep tree, several threads could
/// otherwise reach the limit of open files for a process, which is often 1,024.
const MAX_OPEN: usize = 16;

pub struct Position<'a> {
    sync: &'a SyncDirectory,
    /// Names of the directories along the path to the last visited entry.
    names: Vec<String>,
    /// Open handles for the last directories in `names`.
    open: VecDeque<Dir>,
}

/// Result of looking up a path inside a [`SyncDirectory`].
pub struct Place<'a> {
    pub parent: &'a Dir,
    steps: &'a Steps,
    /// Metadata of the entry at the path, or `None` if nothing exists there.
    pub found: Option<Status>,
    /// Whether something is mounted at the found entry.
    pub is_mount_point: bool,
}

/// Reason a path could not be reached or inspected.
pub struct Obstacle {
    /// First ancestor directory that could not be entered, or the target path itself if inspecting it failed.
    pub path: WirePath,
    pub kind: ObstacleKind,
}

pub enum ObstacleKind {
    Missing,
    /// A symlink, a file or another non-directory entry is in the way.
    NotADirectory,
    MountPoint,
    Error(io::Error),
}

impl Position<'_> {
    /// Looks up `path`, whose final component can be any kind of entry.
    pub fn find(&mut self, path: &WirePath) -> Result<Place<'_>, Obstacle> {
        let SyncDirectory { mount, steps, .. } = self.sync;
        steps.add();

        let parent = self.enter_parent(path)?;
        let found = system::status(parent, path.name()).map_err(|error| Obstacle {
            path: path.clone(),
            kind: ObstacleKind::Error(error),
        })?;

        Ok(Place {
            parent,
            steps,
            found,
            is_mount_point: found.is_some_and(|found| found.mount != *mount),
        })
    }

    /// Opens the parent directory of `path`, reusing open handles along the shared prefix.
    fn enter_parent(&mut self, path: &WirePath) -> Result<&Dir, Obstacle> {
        let depth = path.as_str().matches('/').count();
        let names = path.as_str().split('/').take(depth);
        let shared = self
            .names
            .iter()
            .zip(names.clone())
            .take_while(|(open_name, name)| open_name == name)
            .count();
        let unshared = self.names.len() - shared;
        self.names.truncate(shared);
        self.open.truncate(self.open.len().saturating_sub(unshared));
        if self.open.is_empty() {
            // No handle is left, so start again from the sync's directory.
            self.names.clear();
        }

        for (name, parent) in names.zip(path.with_parents()).skip(self.names.len()) {
            let directory = self.open(name).map_err(|kind| Obstacle {
                path: WirePath::try_from(parent.to_owned()).expect("a part of a path is a path"),
                kind,
            })?;
            if self.open.len() == MAX_OPEN {
                self.open.pop_front();
            }
            self.names.push(name.to_owned());
            self.open.push_back(directory);
        }

        Ok(self.current())
    }

    fn current(&self) -> &Dir {
        self.open.back().unwrap_or(&self.sync.directory)
    }

    fn open(&self, name: &str) -> Result<Dir, ObstacleKind> {
        let opened = system::open_directory(self.current(), name)
            .and_then(|directory| Ok((system::mount_of(&directory)?, directory)));
        match opened {
            Ok((mount, directory)) if mount == self.sync.mount => Ok(directory),
            Ok(_) => Err(ObstacleKind::MountPoint),
            Err(error) => Err(match error.kind() {
                io::ErrorKind::NotFound => ObstacleKind::Missing,
                io::ErrorKind::NotADirectory => ObstacleKind::NotADirectory,
                _ => ObstacleKind::Error(error),
            }),
        }
    }
}

impl Place<'_> {
    /// Reads `name` (the final component of the path) as an entry of `kind`, returning the entry and its
    /// status before reading. Returns `None` for directories, special files such as sockets, a missing
    /// symlink, or a path that is no longer a regular file when opened.
    pub fn read(&self, name: &str, kind: Kind) -> io::Result<Option<(Entry, Status)>> {
        match kind {
            Kind::File => {
                let Some((file, before)) = self.open_file(name)? else {
                    return Ok(None);
                };
                Ok(Some((Entry::file(file.hash()?), before)))
            }
            Kind::Symlink => {
                let Some(before) = system::status(self.parent, name)? else {
                    return Ok(None);
                };
                let content = ContentId::of(&system::read_link(self.parent, name)?);
                Ok(Some((Entry::Symlink(content), before)))
            }
            Kind::Directory | Kind::Special => Ok(None),
        }
    }

    /// Opens `name` for reading and returns it with its status, or `None` if it is not a regular file
    /// (another program can have replaced it since `find`).
    pub fn open_file(&self, name: &str) -> io::Result<Option<(Counted<'_>, Status)>> {
        let file = system::open_file(self.parent, name)?;
        let status = system::status_of_open(&file)?;
        let file = Counted {
            file,
            steps: self.steps,
        };
        Ok((status.kind == Kind::File).then_some((file, status)))
    }
}

/// A file whose reads each count as a progress step in [`Steps`].
pub struct Counted<'a> {
    pub file: File,
    pub steps: &'a Steps,
}

impl Counted<'_> {
    pub fn hash(self) -> io::Result<ContentId> {
        let turn = turn_for(self.file.metadata()?.len());
        self.hash_with(turn.as_ref().map(|turn| &turn.pool))
    }

    /// Hashes the file with the threads of `pool`, or on the current thread.
    fn hash_with(mut self, pool: Option<&ThreadPool>) -> io::Result<ContentId> {
        if pool.is_some() {
            let size = self.file.metadata()?.len();
            #[cfg(test)]
            if let Some(action) = DURING_READ.take() {
                action();
            }

            let count_step = || {
                self.steps.add();
                Ok(())
            };
            match BlockList::read(&self.file, size, block_length(size), pool, count_step) {
                Err(error) if error.kind() != io::ErrorKind::UnexpectedEof => return Err(error),
                Ok((content, _)) if self.file.metadata()?.len() == size => return Ok(content),
                // Another program has just changed the length, and we have to read everything that is there
                // now.
                _ => self.file.rewind()?,
            }
        }

        let mut hasher = blake3::Hasher::new();
        hasher.update_reader(self)?;
        Ok(ContentId(hasher.finalize().into()))
    }
}

impl Read for Counted<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.steps.add();
        let read = self.file.read(buffer);

        #[cfg(test)]
        if let Some(action) = DURING_READ.take() {
            action();
        }

        read
    }
}
