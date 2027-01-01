//! Persistent scan cache recording previously hashed files of a synced directory.
//!
//! The files on disk are the source of truth. If the cache is missing, damaged or unwritable, the next scan
//! only takes longer, so we log the problem and continue.
//!
//! Entries must never be out of date, because a file can get back the size and the modification time of an
//! earlier version with another content, for example from `cp -p`. So a scan saves every change before anyone
//! uses its result, and we delete an unwritable cache. If even that fails, the scan does too.

use std::{
    borrow::Cow,
    collections::HashMap,
    fs, io,
    path::{Path, PathBuf},
};

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use tracing::warn;

use super::{ScanError, walk::join};
use crate::sync::{
    index::{Entry, Executable},
    path::WirePath,
    source::{Stat, is_gone},
};

#[cfg(test)]
mod tests;

/// Maps each path to its `postcard`-encoded [`Known`] entry.
const FILES: TableDefinition<&str, &[u8]> = TableDefinition::new("known_files");

/// Metadata and index entry of a file or symlink at the time a scan read it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Known {
    pub stat: Stat,
    pub entry: Entry,
    /// Whether the content of a file is a symlink's target. Only a scan on Windows looks.
    pub is_link_target: bool,
}

impl Known {
    /// Returns a copy with an updated executable bit, because changing permissions alone changes neither
    /// file size nor modification time.
    pub fn with_executable(mut self, now: Executable) -> Self {
        self.entry.set_executable(now);
        self
    }
}

/// File or symlink in a directory that a scan has listed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CachedFile {
    pub name: Box<str>,
    pub known: Known,
}

/// Returns the file called `name` from `files`, which are sorted by name, unless it can have changed since a
/// scan read it.
pub fn find_unchanged<'a>(
    files: &'a [CachedFile],
    name: &str,
    is_symlink: bool,
    stat: Stat,
    executable: Executable,
) -> Option<Cow<'a, CachedFile>> {
    let position = files.binary_search_by(|file| (*file.name).cmp(name)).ok()?;
    let file = &files[position];
    let was_symlink = matches!(file.known.entry, Entry::Symlink(_));
    if file.known.stat != stat || was_symlink != is_symlink {
        return None;
    }

    let known = file.known.with_executable(executable);
    if known == file.known {
        return Some(Cow::Borrowed(file));
    }
    Some(Cow::Owned(CachedFile {
        known,
        ..file.clone()
    }))
}

pub struct Cache {
    path: PathBuf,
    /// `None` when the cache database could not be opened.
    database: Option<Database>,
    directories: Directories,
}

/// The files of each directory by its path, sorted by name. The path of the root is an empty string.
type Directories = HashMap<String, Vec<CachedFile>>;

/// What the cache has to record for a path, or `None` to remove the path.
type Change<'a> = (String, Option<&'a Known>);

impl Cache {
    /// Opens the scan cache, creating an empty one if missing or replacing it if damaged.
    pub fn open(path: &Path) -> Result<Self, ScanError> {
        let opened = match load(path) {
            Ok(opened) => Ok(opened),
            Err(error) => {
                delete(path, &error)?;
                load(path)
            }
        };

        let (database, directories) = match opened {
            Ok((database, directories)) => (Some(database), directories),
            Err(error) => {
                warn!("could not use scan cache `{}`: {error}", path.display());
                (None, HashMap::new())
            }
        };

        Ok(Self {
            path: path.to_owned(),
            database,
            directories,
        })
    }

    /// Returns the files of a directory sorted by name, or `None` if the cache does not have it.
    pub fn files_in(&self, directory: &str) -> Option<&[CachedFile]> {
        self.directories.get(directory).map(Vec::as_slice)
    }

    /// Replaces the cache contents with the files of each directory, writing only additions, updates and
    /// removals. The paths of the directories and the names in each have to be sorted.
    pub fn save(&self, directories: &[(&str, Vec<&CachedFile>)]) -> Result<(), ScanError> {
        let Some(database) = &self.database else {
            return Ok(());
        };

        let changes = self.find_changes(directories);
        if changes.is_empty() {
            return Ok(());
        }
        write(database, &changes).or_else(|error| delete(&self.path, &error))
    }

    fn find_changes<'a>(&self, directories: &[(&str, Vec<&'a CachedFile>)]) -> Vec<Change<'a>> {
        let mut changes = Vec::new();
        for (path, files) in directories {
            let old = self.files_in(path).unwrap_or_default();
            add_changes(path, old, files, &mut changes);
        }
        for (path, old) in &self.directories {
            let position = directories.binary_search_by(|(other, _)| (*other).cmp(path));
            if position.is_err() {
                add_changes(path, old, &[], &mut changes);
            }
        }
        changes
    }
}

/// Adds how the files `new` of `directory` differ from `old` to `changes`. Both have to be sorted by name.
fn add_changes<'a>(
    directory: &str,
    old: &[CachedFile],
    new: &[&'a CachedFile],
    changes: &mut Vec<Change<'a>>,
) {
    let mut old = old.iter().peekable();
    for file in new {
        while let Some(gone) = old.next_if(|old| old.name < file.name) {
            changes.push((join(directory, &gone.name), None));
        }
        if old.next_if(|old| old.name == file.name) != Some(file) {
            changes.push((join(directory, &file.name), Some(&file.known)));
        }
    }
    changes.extend(old.map(|gone| (join(directory, &gone.name), None)));
}

/// Removes `files` from the scan cache at `path` so the next scan hashes them again. Callers must ensure no
/// other operation accesses the cache concurrently.
pub fn forget_in_cache(path: &Path, files: &[WirePath]) -> Result<(), ScanError> {
    let changes: Vec<_> = files
        .iter()
        .map(|path| (path.as_str().to_owned(), None))
        .collect();
    open_database(path)
        .and_then(|database| write(&database, &changes))
        .or_else(|error| delete(path, &error))
}

/// Deletes a cache that could not be read or updated, because a later scan would trust the old hash of a
/// file that was edited without changing its size or modification time.
fn delete(path: &Path, error: &redb::Error) -> Result<(), ScanError> {
    warn!(
        "deleting scan cache `{}` because using it failed: {error}",
        path.display()
    );
    match fs::remove_file(path) {
        Err(error) if !is_gone(&error) => Err(ScanError::CacheStays(path.to_owned(), error)),
        _ => Ok(()),
    }
}

fn load(path: &Path) -> Result<(Database, Directories), redb::Error> {
    let database = open_database(path)?;
    let mut directories = Directories::new();
    match database.begin_read()?.open_table(FILES) {
        Err(redb::TableError::TableDoesNotExist(_)) => {}
        table => {
            for file in table?.iter()? {
                let (path, known) = file?;
                let path = path.value();
                let (directory, name) = path.rsplit_once('/').unwrap_or(("", path));
                let file = CachedFile {
                    name: name.into(),
                    known: postcard::from_bytes(known.value()).map_err(io::Error::other)?,
                };
                // The table is sorted by path, so the files of each directory are sorted by name.
                match directories.get_mut(directory) {
                    Some(files) => files.push(file),
                    None => {
                        directories.insert(directory.to_owned(), vec![file]);
                    }
                }
            }
        }
    }

    Ok((database, directories))
}

fn open_database(path: &Path) -> Result<Database, redb::Error> {
    let directory = path.parent().expect("the cache is in a directory");
    fs::create_dir_all(directory)?;

    // Without an integrity check on open, a corrupted database file can cause `redb` to panic.
    let database = Database::builder()
        .set_check_integrity_on_open(true)
        .create(path)?;
    Ok(database)
}

fn write(database: &Database, changes: &[Change<'_>]) -> Result<(), redb::Error> {
    let transaction = database.begin_write()?;
    {
        let mut table = transaction.open_table(FILES)?;
        for (path, known) in changes {
            if let Some(known) = known {
                let known = postcard::to_stdvec(known).expect("the value has a fixed shape");
                table.insert(path.as_str(), known.as_slice())?;
            } else {
                table.remove(path.as_str())?;
            }
        }
    }

    transaction.commit()?;
    Ok(())
}
