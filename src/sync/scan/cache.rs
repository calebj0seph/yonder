//! Persistent scan cache recording previously hashed files of a synced directory.
//!
//! The files on disk are the source of truth. If the cache is missing, damaged or unwritable, the next scan
//! only takes longer, so we log the problem and continue. We delete an unwritable cache, because its entries
//! can be out of date.

use std::{
    collections::HashMap,
    fs, io,
    path::{Path, PathBuf},
};

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::sync::{
    index::{Entry, Executable},
    path::WirePath,
    source::Stat,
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

pub struct Cache {
    path: PathBuf,
    /// `None` when the cache database could not be opened.
    database: Option<Database>,
    files: HashMap<WirePath, Known>,
}

impl Cache {
    /// Opens the scan cache, creating an empty one if missing or replacing it if damaged.
    pub fn open(path: &Path) -> Self {
        let opened = load(path).or_else(|error| {
            warn!(
                "replacing scan cache `{}` because loading it failed: {error}",
                path.display()
            );
            fs::remove_file(path)?;
            load(path)
        });

        let (database, files) = match opened {
            Ok((database, files)) => (Some(database), files),
            Err(error) => {
                warn!("could not use scan cache `{}`: {error}", path.display());
                (None, HashMap::new())
            }
        };

        Self {
            path: path.to_owned(),
            database,
            files,
        }
    }

    /// Returns the cached entry if its `stat` and kind (file vs symlink) still match.
    pub fn get(&self, path: &WirePath, stat: Stat, is_symlink: bool) -> Option<Known> {
        self.files.get(path).copied().filter(|known| {
            known.stat == stat && matches!(known.entry, Entry::Symlink(_)) == is_symlink
        })
    }

    /// Replaces the cache contents with `files`, writing only additions, updates and removals.
    pub fn save<'a>(mut self, files: impl Iterator<Item = &'a (WirePath, Known)>) {
        let changed: Vec<_> = files
            .filter(|(path, known)| self.files.remove(path).as_ref() != Some(known))
            .collect();

        // Entries still remaining in `self.files` were absent from `files` and must be removed.
        let Some(database) = self.database.take() else {
            return;
        };

        if changed.is_empty() && self.files.is_empty() {
            return;
        }

        let written = write(&database, self.files.keys(), &changed);
        drop(database);
        if let Err(error) = written {
            delete(&self.path, &error);
        }
    }
}

/// Removes `files` from the scan cache at `path` so the next scan hashes them again. Callers must ensure no
/// other operation accesses the cache concurrently.
pub fn forget_in_cache(path: &Path, files: &[WirePath]) {
    let forgotten = open_database(path).and_then(|database| write(&database, files.iter(), &[]));
    if let Err(error) = forgotten {
        delete(path, &error);
    }
}

/// Deletes a cache that could not be updated, because a later scan would trust the old hash of a file that
/// was edited without changing its size or modification time.
fn delete(path: &Path, error: &redb::Error) {
    warn!(
        "deleting scan cache `{}` because writing it failed: {error}",
        path.display()
    );
    if let Err(error) = fs::remove_file(path) {
        warn!("could not delete scan cache `{}`: {error}", path.display());
    }
}

fn load(path: &Path) -> Result<(Database, HashMap<WirePath, Known>), redb::Error> {
    let database = open_database(path)?;
    let files = match database.begin_read()?.open_table(FILES) {
        Err(redb::TableError::TableDoesNotExist(_)) => HashMap::new(),
        table => {
            let mut files = HashMap::new();
            for file in table?.iter()? {
                let (path, known) = file?;
                let invalid = |error| io::Error::new(io::ErrorKind::InvalidData, error);
                let path = WirePath::try_from(path.value().to_owned())
                    .map_err(|error| invalid(error.to_string()))?;
                let known = postcard::from_bytes(known.value())
                    .map_err(|error| invalid(error.to_string()))?;
                files.insert(path, known);
            }
            files
        }
    };

    Ok((database, files))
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

fn write<'a>(
    database: &Database,
    removed: impl Iterator<Item = &'a WirePath>,
    changed: &[&(WirePath, Known)],
) -> Result<(), redb::Error> {
    let transaction = database.begin_write()?;
    {
        let mut table = transaction.open_table(FILES)?;
        for path in removed {
            table.remove(path.as_str())?;
        }

        for (path, known) in changed {
            let known = postcard::to_stdvec(known).expect("the value has a fixed shape");
            table.insert(path.as_str(), known.as_slice())?;
        }
    }

    transaction.commit()?;
    Ok(())
}
