//! What earlier scans learned about the files of a synced directory.
//!
//! The files themselves are the truth. When the cache is lost, damaged or cannot be written, the
//! next scan only takes longer, so we log such problems and go on.

use std::{
    collections::HashMap,
    fs, io,
    path::{Path, PathBuf},
};

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::sync::{index::Entry, path::WirePath};

#[cfg(test)]
mod tests;

/// Each path with its [`Known`], encoded with `postcard`.
const FILES: TableDefinition<&str, &[u8]> = TableDefinition::new("known_files");

/// A file or a symlink as it was when a scan read it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Known {
    pub stat: Stat,
    pub entry: Entry,
}

/// What shows without reading a file that its content is probably the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stat {
    pub size: u64,
    /// The modification time in nanoseconds since 1970.
    pub modified: i128,
}

pub struct Cache {
    path: PathBuf,
    /// `None` when the file cannot be used.
    database: Option<Database>,
    files: HashMap<WirePath, Known>,
}

impl Cache {
    /// Opens the cache. A file that is missing or damaged is replaced by an empty one.
    pub fn open(path: &Path) -> Self {
        let opened = load(path).or_else(|error| {
            warn!("replacing the cache `{}`: {error}", path.display());
            fs::remove_file(path)?;
            load(path)
        });
        let (database, files) = match opened {
            Ok((database, files)) => (Some(database), files),
            Err(error) => {
                warn!("could not use the cache `{}`: {error}", path.display());
                (None, HashMap::new())
            }
        };
        Self {
            path: path.to_owned(),
            database,
            files,
        }
    }

    /// Returns what is known about a file that has not changed.
    pub fn get(&self, path: &WirePath, stat: Stat, is_symlink: bool) -> Option<Known> {
        let known = self.files.get(path).copied();
        known.filter(|known| {
            known.stat == stat && matches!(known.entry, Entry::Symlink(_)) == is_symlink
        })
    }

    /// Replaces the content with `files`.
    pub fn save<'a>(mut self, files: impl Iterator<Item = &'a (WirePath, Known)>) {
        let changed: Vec<_> = files
            .filter(|(path, known)| self.files.remove(path).as_ref() != Some(known))
            .collect();
        // What `files` did not have is left.
        let Some(database) = &self.database else {
            return;
        };
        if changed.is_empty() && self.files.is_empty() {
            return;
        }
        if let Err(error) = write(database, self.files.keys(), &changed) {
            warn!(
                "could not write the cache `{}`: {error}",
                self.path.display()
            );
        }
    }
}

fn load(path: &Path) -> Result<(Database, HashMap<WirePath, Known>), redb::Error> {
    let directory = path.parent().expect("the cache is in a directory");
    fs::create_dir_all(directory)?;
    // Without the check, a damaged file can cause a panic.
    let database = Database::builder()
        .set_check_integrity_on_open(true)
        .create(path)?;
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
