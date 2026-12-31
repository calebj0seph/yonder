//! Listing all directories of a synced directory and comparing their files with the cache.

use std::{borrow::Cow, io, path::Path, sync::Mutex};

use rayon::ThreadPool;

use super::{
    LeftOut, Reads, Reason, Walk,
    cache::{Cache, CachedFile, find_unchanged},
    directory, missed,
};
use crate::{
    sync::{
        path::WirePath,
        source::{self, Kind},
    },
    threads::visit_all,
};

#[cfg(test)]
use crate::test_moments::{self, Moment};

/// What the walk has found in one directory.
pub struct Visited<'a> {
    /// Path of the directory, which is an empty string for the root.
    pub path: String,
    /// Status before the walk listed the directory, or `None` if it could not.
    pub status: Option<missed::Status>,
    /// Files that the cache has with the same size and modification time. [`Walk::read_files`] adds the others.
    pub files: Vec<Cow<'a, CachedFile>>,
    pub unread: Vec<UnreadFile>,
    pub left_out: Vec<LeftOut>,
}

/// File or symlink that the cache does not have with the present size and modification time.
pub struct UnreadFile {
    pub path: WirePath,
    pub is_symlink: bool,
    /// Size when the walk listed the file, in bytes.
    pub size: u64,
}

/// What the walk has found out about an entry.
enum Found<'a> {
    Directory(WirePath),
    Unchanged(Cow<'a, CachedFile>),
    Unread(UnreadFile),
    LeftOut(LeftOut),
}

impl Walk<'_> {
    /// Lists all directories, without reading a file. Fails if the root cannot be listed.
    pub fn visit_directories<'c>(
        &self,
        pool: Option<&ThreadPool>,
        cache: &'c Cache,
    ) -> io::Result<Vec<Visited<'c>>> {
        let visited = Mutex::new(Vec::new());
        visit_all(pool, vec![String::new()], |path| {
            if self.stop.is_cancelled() {
                return Vec::new();
            }

            let (directory, subdirectories) = self.visit_directory(path, cache);
            visited.lock().unwrap().push(directory);
            subdirectories
        });
        visited.into_inner().unwrap().into_iter().collect()
    }

    /// Lists the directory at `path` and returns its subdirectories too. Fails only for the root, because any
    /// other directory that cannot be listed is left out.
    fn visit_directory<'c>(
        &self,
        path: String,
        cache: &'c Cache,
    ) -> (io::Result<Visited<'c>>, Vec<String>) {
        let cached = match self.reads {
            Reads::Changed => cache.files_in(&path).unwrap_or_default(),
            Reads::All => &[],
        };

        let (mut files, mut unread, mut left_out) = (Vec::new(), Vec::new(), Vec::new());
        let mut subdirectories = Vec::new();
        let mut status = missed::Status::of(&self.place.join(&path)).ok();
        #[cfg(test)]
        test_moments::reach(self.root.path, Moment::Between);

        let listed = directory::list(self.root, &path, |entry| {
            // Skipping the rest of even a huge directory takes only a moment.
            if self.stop.is_cancelled() {
                return;
            }

            match self.visit_entry(&path, entry, cached) {
                Some(Found::Directory(path)) => subdirectories.push(path.into_string()),
                Some(Found::Unchanged(file)) => files.push(file),
                Some(Found::Unread(file)) => unread.push(file),
                Some(Found::LeftOut(one)) => left_out.push(one),
                None => {}
            }
        });

        if let Err(error) = listed {
            // The directory can be back in a moment.
            status = None;
            if path.is_empty() {
                return (Err(error), subdirectories);
            }
            if !source::is_not_found(&error) {
                left_out.push(LeftOut {
                    path: path.clone(),
                    reason: Reason::Unreadable,
                    message: error.to_string(),
                });
            }
        }

        let visited = Visited {
            path,
            status,
            files,
            unread,
            left_out,
        };
        (Ok(visited), subdirectories)
    }

    /// Inspects an entry of `directory`, whose files in the cache are `cached`. Returns `None` if
    /// `.yonderignore` excludes the entry or if it has disappeared in the meantime.
    fn visit_entry<'c>(
        &self,
        directory: &str,
        entry: &directory::Entry,
        cached: &'c [CachedFile],
    ) -> Option<Found<'c>> {
        let leave_out = |reason, message: String| {
            Some(Found::LeftOut(LeftOut {
                path: join(directory, &entry.name().to_string_lossy()),
                reason,
                message,
            }))
        };
        let leave_out_unless_gone = |error: io::Error| {
            if source::is_not_found(&error) {
                return None;
            }
            leave_out(Reason::Unreadable, error.to_string())
        };

        let kind = match entry.kind() {
            Ok(kind) => kind,
            Err(error) => return leave_out_unless_gone(error),
        };
        let is_excluded = self.patterns.is_some_and(|patterns| {
            let path = Path::new(directory).join(entry.name());
            patterns.leaves_out_entry(&path, kind == Kind::Directory)
        });
        if is_excluded {
            return None;
        }

        let Some(name) = entry.name().to_str() else {
            let message = "the name is not valid Unicode".to_owned();
            return leave_out(Reason::UnsupportedName, message);
        };

        let is_symlink = kind == Kind::Symlink;
        let mut size = 0;
        if is_symlink || kind == Kind::File {
            let (stat, executable) = match entry.metadata() {
                Ok(metadata) => metadata,
                Err(error) => return leave_out_unless_gone(error),
            };
            if let Some(file) = find_unchanged(cached, name, is_symlink, stat, executable) {
                return Some(Found::Unchanged(file));
            }
            size = stat.size;
        }

        let path = match WirePath::try_from(join(directory, name)) {
            Ok(path) => path,
            Err(error) => return leave_out(Reason::UnsupportedName, error.to_string()),
        };
        match kind {
            Kind::Directory => Some(Found::Directory(path)),
            Kind::File | Kind::Symlink => Some(Found::Unread(UnreadFile {
                path,
                is_symlink,
                size,
            })),
            Kind::Special => {
                let message = "a socket, named pipe or device".to_owned();
                leave_out(Reason::SpecialFile, message)
            }
        }
    }
}

/// Returns the path of the entry `name` in `directory`, which is an empty string for the root.
pub fn join(directory: &str, name: &str) -> String {
    if directory.is_empty() {
        name.to_owned()
    } else {
        format!("{directory}/{name}")
    }
}

/// Converts the path of an entry that this scan or the one that wrote the cache has checked.
pub fn checked_path(path: String) -> WirePath {
    WirePath::try_from(path).expect("a scan has checked the path")
}
