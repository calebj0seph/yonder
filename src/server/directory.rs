//! The directory of a sync on the server, in which other programs also work.
//!
//! Any part of a path can have become a link, a file or a mount point since Yonder created it. We
//! therefore open each directory by its name in its parent, and only use it when it is a real
//! directory in the mount that holds the data root.

use std::{
    fs::File,
    io::{self, Read},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use cap_std::fs::Dir;

use super::system::{self, Kind, Status};
use crate::sync::{
    index::{ContentId, Entry},
    name::SyncName,
    path::WirePath,
};

/// Counts the steps of the work in a directory. As long as the number grows, a request that takes long
/// is not stuck, for example on a disk that does not answer.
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
    /// The mount that holds the data root.
    mount: u64,
    #[cfg(test)]
    pub name: SyncName,
}

impl SyncDirectory {
    pub fn open(root: &Dir, name: &SyncName, steps: Arc<Steps>) -> io::Result<Self> {
        let mount = system::mount_of(root).map_err(|error| {
            let message = format!("{error}. Without that, Yonder does not change files there");
            io::Error::new(error.kind(), message)
        })?;
        let directory = system::open_directory(root, name.as_str()).map_err(|error| {
            let message = match error.kind() {
                io::ErrorKind::NotFound => format!(
                    "the directory `{name}` in the data root is missing. Run `yonder sync create` \
                     again with the same directory, name and servers, which makes it again"
                ),
                io::ErrorKind::NotADirectory => format!(
                    "`{name}` in the data root is not a directory any more. Move it away on the \
                     server, and run `yonder sync create` again with the same directory, name and \
                     servers"
                ),
                _ => format!("could not open the directory `{name}` in the data root: {error}"),
            };
            io::Error::new(error.kind(), message)
        })?;
        if system::mount_of(&directory)? != mount {
            return Err(io::Error::other(format!(
                "something is mounted on the directory `{name}` in the data root, and Yonder never \
                 changes what is mounted. Unmount it on the server, and run the same command again"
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

    /// Returns a position in the directory. One that visits the paths in order opens each directory
    /// only once.
    pub fn position(&self) -> Position<'_> {
        Position {
            sync: self,
            open: Vec::new(),
        }
    }
}

pub struct Position<'a> {
    sync: &'a SyncDirectory,
    /// The directories from the root to the last path, with their names.
    open: Vec<(String, Dir)>,
}

/// What a path leads to.
pub struct Place<'a> {
    pub parent: &'a Dir,
    steps: &'a Steps,
    /// `None` when nothing has the name.
    pub found: Option<Status>,
    /// Whether something is mounted on what was found.
    pub is_mount_point: bool,
}

/// The reason that the directory of a path cannot be used.
pub struct Obstacle {
    /// The first directory on the way that cannot be used.
    pub path: WirePath,
    pub kind: ObstacleKind,
}

pub enum ObstacleKind {
    Missing,
    /// There is a link, a file or something else that is no directory.
    NotADirectory,
    MountPoint,
    Error(io::Error),
}

impl Position<'_> {
    /// Finds out what is at a path, whose last part can be anything.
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

    /// Opens the directory that holds a path.
    fn enter_parent(&mut self, path: &WirePath) -> Result<&Dir, Obstacle> {
        let mut directories: Vec<_> = path.with_parents().collect();
        directories.pop();
        let names = path.as_str().split('/');
        let open = self.open.iter().map(|(name, _)| name.as_str());
        let shared = open.zip(names.clone().take(directories.len()));
        let shared = shared.take_while(|(open, name)| open == name).count();
        self.open.truncate(shared);
        for (name, path) in names.zip(directories).skip(shared) {
            let directory = self.open(name).map_err(|kind| Obstacle {
                path: WirePath::try_from(path.to_owned()).expect("a part of a path is a path"),
                kind,
            })?;
            self.open.push((name.to_owned(), directory));
        }
        Ok(self.current())
    }

    fn current(&self) -> &Dir {
        let last = self.open.last();
        last.map_or(&self.sync.directory, |(_, directory)| directory)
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
    /// Reads what is there as something of this kind, and returns its entry together with the status that
    /// it had before that. `name` is the last part of the path. Returns `None` for something that Yonder
    /// never makes, such as a socket.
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

    /// Opens what is there, and returns it with its status. Returns `None` when it is no file, which another
    /// program can have changed since we found it.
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

/// A file of which each part that is read counts as a step.
pub struct Counted<'a> {
    pub file: File,
    pub steps: &'a Steps,
}

impl Counted<'_> {
    pub fn hash(self) -> io::Result<ContentId> {
        let mut hasher = blake3::Hasher::new();
        hasher.update_reader(self)?;
        Ok(ContentId(hasher.finalize().into()))
    }
}

impl Read for Counted<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.steps.add();
        self.file.read(buffer)
    }
}
