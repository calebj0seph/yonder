//! Server-side index of a sync, recording every entry Yonder owns in the sync directory.
//!
//! Nothing else distinguishes Yonder's entries from other entries in the same directory, so we never
//! replace a missing or damaged index with an empty one.

use std::{collections::BTreeSet, fmt::Display, io, iter};

use cap_std::fs::{Dir, OpenOptions};
use redb::{
    Builder, Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, Table,
    TableDefinition, WriteTransaction, backends::FileBackend,
};
use serde::{Deserialize, Serialize};

use super::system::{self, Status, flush_directory, status_of_open};
use crate::sync::{
    id::Id,
    index::{Digest, Digester, Entry},
    path::WirePath,
};

#[cfg(test)]
use crate::test_moments::{self, Moment};
#[cfg(test)]
use std::path::Path;

#[cfg(test)]
pub mod tests;

/// Subdirectory of `.yonder` holding one index file per sync.
const DIRECTORY: &str = "indexes";

/// Maps each path to its `postcard`-encoded [`Record`]. Uses a different table name from the client's
/// cache so neither database can be mistaken for the other.
const ENTRIES: TableDefinition<&str, &[u8]> = TableDefinition::new("entries");

/// Paths excluded by a pattern on the client, mapped to the [`Record`] they had before being forgotten.
/// Those entries stay on the server, and Yonder may replace them if the paths are synced again. Index
/// comparisons ignore this table.
///
/// A path can remain here even while present in `ENTRIES`, in which case `ENTRIES` takes precedence.
const FORGOTTEN: TableDefinition<&str, &[u8]> = TableDefinition::new("forgotten");

/// `postcard`-encoded list of [`Unplaced`] files from the last index update.
const UNPLACED: TableDefinition<(), &[u8]> = TableDefinition::new("unplaced");

/// Maximum memory `redb` may use to cache an open index, regardless of index size.
const CACHE_SIZE: usize = 16 * 1024 * 1024;

/// Byte threshold for flushing a reply batch. Leaves room for one more path within
/// [`MAX_FRAME_LENGTH`](crate::protocol::frame::MAX_FRAME_LENGTH).
pub const PART_SIZE: usize = 256 * 1024;

/// Consecutive entries of an index.
pub type Batch = Vec<(WirePath, Record)>;

/// Number of entries in every [`Batch`] except the last.
pub const BATCH_LENGTH: usize = 1024;

/// What the server knows about a path.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub entry: Entry,

    /// Metadata observed when we last read this file or symlink and confirmed it matched `entry`. `None`
    /// for directories, unread entries, or when a subsequent change might not show in metadata.
    pub seen: Option<Seen>,
}

impl Record {
    /// Returns a record for an entry that has not been read back since Yonder wrote it.
    pub fn unread(entry: Entry) -> Self {
        Self { entry, seen: None }
    }
}

/// File metadata compared to detect external changes. Never sent to the client.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seen {
    pub size: u64,
    /// The modification time in nanoseconds since 1970.
    pub modified: i128,
    pub inode: u64,
}

impl From<&Status> for Seen {
    fn from(status: &Status) -> Self {
        Self {
            size: status.size,
            modified: status.modified,
            inode: status.inode,
        }
    }
}

/// A staged file or symlink already recorded in the index before being moved into place. While the
/// staged file still exists in the staging directory, the move has not completed.
#[derive(Serialize, Deserialize)]
pub struct Unplaced {
    /// The name of the staged file.
    pub staged: String,
    pub path: WirePath,
    /// Previous index record to restore if moving the staged file fails, or `None` to remove it.
    pub previous: Option<Record>,
}

/// Open handle to a sync's index database. Only one handle can open the file at a time.
///
/// After an error, `redb` rejects all further operations, so drop this handle and open the index again.
pub struct ServerIndex {
    /// Relative path of the index file inside `.yonder`.
    place: String,
    inode: u64,
    database: Database,
}

#[cfg(test)]
impl Drop for ServerIndex {
    /// Reaches the test moment before `database` is dropped and closed.
    fn drop(&mut self) {
        test_moments::reach(Path::new(&self.place), Moment::Between);
    }
}

#[derive(Debug, thiserror::Error)]
pub enum IndexError {
    #[error("{0}")]
    Lost(String),
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Creates an empty index for a new sync, replacing any leftover file from an interrupted creation.
pub fn create(private: &Dir, id: &Id) -> io::Result<()> {
    private.create_dir_all(DIRECTORY)?;

    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(true);
    let file = private.open_with(path(id), &options)?.into_std();

    let write = || -> Result<(), redb::Error> {
        let database = Builder::new().create_with_backend(FileBackend::new(file))?;
        let transaction = begin_write(&database)?;
        transaction.open_table(ENTRIES)?;
        transaction.open_table(FORGOTTEN)?;
        transaction.open_table(UNPLACED)?;
        transaction.commit()?;
        Ok(database.close()?)
    };

    write().map_err(|error| match unusable(&path(id), error) {
        IndexError::Io(error) => error,
        IndexError::Lost(reason) => io::Error::other(reason),
    })?;

    flush_directory(&private.open_dir(DIRECTORY)?)
}

/// Deletes a sync's index file if it exists.
pub fn remove(private: &Dir, id: &Id) -> io::Result<()> {
    match private.remove_file(path(id)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => {
            removed?;
            flush_directory(&private.open_dir(DIRECTORY)?)
        }
    }
}

pub(super) fn path(id: &Id) -> String {
    format!("{DIRECTORY}/{}.redb", id.as_str())
}

/// Starts a write transaction with two-phase commit so `redb` flushes data to disk before marking it
/// valid.
///
/// Without two-phase commit, `redb` writes both together and can mistake later corruption for a
/// crash-interrupted write, silently rolling back to an earlier state and losing records of files Yonder
/// already wrote. Two-phase commit makes `redb` report the damage instead.
fn begin_write(database: &Database) -> Result<WriteTransaction, redb::Error> {
    let mut transaction = database.begin_write()?;
    transaction.set_two_phase_commit(true);
    Ok(transaction)
}

impl ServerIndex {
    pub fn open(private: &Dir, id: &Id) -> Result<Self, IndexError> {
        let place = path(id);
        let mut options = OpenOptions::new();
        options.read(true).write(true);
        let file = match private.open_with(&place, &options) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let message = format!("the file `.yonder/{place}` in the data root is missing");
                return Err(IndexError::Lost(message));
            }
            file => file.map_err(|error| {
                let message = format!("could not open `.yonder/{place}`: {error}");
                io::Error::new(error.kind(), message)
            })?,
        };

        let file = file.into_std();
        let inode = status_of_open(&file)?.inode;

        let open = || -> Result<_, redb::Error> {
            let database = Builder::new()
                .set_cache_size(CACHE_SIZE)
                // Without the check, a damaged file can cause a panic.
                .set_check_integrity_on_open(true)
                .create_with_backend(FileBackend::new(file))?;

            // `redb` treats an empty file as a new database, which lacks the `ENTRIES` table.
            database.begin_read()?.open_table(ENTRIES)?;
            Ok(database)
        };

        let database = open().map_err(|error| unusable(&place, error))?;
        Ok(Self {
            place,
            inode,
            database,
        })
    }

    /// Returns whether the index path still refers to the file we opened. Records written to an unlinked
    /// file would be lost when the connection closes.
    pub fn is_in_place(&self, private: &Dir) -> bool {
        let (directory, name) = self.place.split_once('/').expect("it is in a directory");
        let status = private
            .open_dir(directory)
            .and_then(|directory| system::status(&directory, name));
        status.is_ok_and(|status| status.is_some_and(|status| status.inode == self.inode))
    }

    /// Applies changes in a single transaction and returns once they are durable on disk. If `change` fails,
    /// the index is unchanged.
    ///
    /// Clears any [`Unplaced`] list from the previous transaction, because restoring those earlier records
    /// could undo this update.
    pub fn change<T>(
        &self,
        change: impl FnOnce(&mut Entries<'_>) -> Result<T, IndexError>,
    ) -> Result<T, IndexError> {
        #[cfg(test)]
        test_moments::fail_if_requested(&self.place)?;

        let unusable = |error| unusable(&self.place, error);
        let transaction = begin_write(&self.database).map_err(unusable)?;

        let changed = {
            let open = |table| {
                transaction
                    .open_table(table)
                    .map_err(|error| unusable(error.into()))
            };

            let mut entries = Entries {
                place: &self.place,
                table: open(ENTRIES)?,
                forgotten: open(FORGOTTEN)?,
                unplaced: transaction
                    .open_table(UNPLACED)
                    .map_err(|error| unusable(error.into()))?,
            };

            entries
                .unplaced
                .remove(())
                .map(drop)
                .map_err(|error| unusable(error.into()))?;

            change(&mut entries)?
        };

        transaction
            .commit()
            .map_err(|error| unusable(error.into()))?;

        Ok(changed)
    }

    /// Applies record corrections for paths passed in ascending order.
    pub fn set_all(&self, records: &[(WirePath, Option<Record>)]) -> Result<(), IndexError> {
        if records.is_empty() {
            return Ok(());
        }

        self.change(|entries| {
            // Iterate in reverse so entries inside a directory are updated before the directory itself.
            for (path, record) in records.iter().rev() {
                entries.correct(path, record.as_ref())?;
            }
            Ok(())
        })
    }

    pub fn get(&self, path: &WirePath) -> Result<Option<Record>, IndexError> {
        self.get_from(ENTRIES, path)
    }

    /// Returns the record a path had in the index before it was forgotten.
    pub fn get_forgotten(&self, path: &WirePath) -> Result<Option<Record>, IndexError> {
        self.get_from(FORGOTTEN, path)
    }

    fn get_from(
        &self,
        table: TableDefinition<&str, &[u8]>,
        path: &WirePath,
    ) -> Result<Option<Record>, IndexError> {
        let read = || -> Result<_, redb::Error> {
            let table = self.database.begin_read()?.open_table(table)?;
            Ok(table
                .get(path.as_str())?
                .map(|record| record.value().to_vec()))
        };

        let bytes = read().map_err(|error| unusable(&self.place, error))?;
        bytes.map(|bytes| decode(&self.place, &bytes)).transpose()
    }

    /// Returns the list stored by [`Entries::set_unplaced`], or an empty vector if none is stored.
    pub fn unplaced(&self) -> Result<Vec<Unplaced>, IndexError> {
        let read = || -> Result<_, redb::Error> {
            let table = self.database.begin_read()?.open_table(UNPLACED)?;
            Ok(table.get(())?.map(|unplaced| unplaced.value().to_vec()))
        };

        let bytes = read().map_err(|error| unusable(&self.place, error))?;
        bytes.map_or(Ok(Vec::new()), |bytes| decode(&self.place, &bytes))
    }

    pub fn digest(&self) -> Result<Digest, IndexError> {
        let mut digester = Digester::default();
        self.for_each(|path, record| {
            digester.add(path, &record.entry);
            Ok(true)
        })?;
        Ok(digester.finish())
    }

    /// Streams all entries to `send` in batches that each fit in a frame, stopping if `send` returns false.
    pub fn send_parts(
        &self,
        mut send: impl FnMut(Vec<(WirePath, Entry)>) -> bool,
    ) -> Result<(), IndexError> {
        let mut part = Vec::new();
        let mut size = 0;

        self.for_each(|path, record| {
            size += path.as_str().len() + size_of::<Entry>();
            part.push((path.clone(), record.entry));
            if size < PART_SIZE {
                return Ok(true);
            }

            size = 0;
            Ok(send(std::mem::take(&mut part)))
        })?;

        if !part.is_empty() {
            send(part);
        }

        Ok(())
    }

    /// Returns every path Yonder has recorded in the sync, including forgotten paths.
    pub fn all_paths(&self) -> Result<BTreeSet<String>, IndexError> {
        let read = || -> Result<_, redb::Error> {
            let transaction = self.database.begin_read()?;
            let mut paths = BTreeSet::new();
            for table in [ENTRIES, FORGOTTEN] {
                for item in transaction.open_table(table)?.iter()? {
                    paths.insert(item?.0.value().to_owned());
                }
            }
            Ok(paths)
        };

        read().map_err(|error| unusable(&self.place, error))
    }

    /// Visits all entries in ascending path order, stopping if `visit` returns false.
    pub fn for_each(
        &self,
        mut visit: impl FnMut(&WirePath, Record) -> Result<bool, IndexError>,
    ) -> Result<(), IndexError> {
        for batch in self.batches()? {
            for (path, record) in batch? {
                if !visit(&path, record)? {
                    return Ok(());
                }
            }
        }

        Ok(())
    }

    /// Returns the number of entries.
    pub fn length(&self) -> Result<usize, IndexError> {
        let read = || -> Result<_, redb::Error> {
            Ok(self.database.begin_read()?.open_table(ENTRIES)?.len()?)
        };
        let length = read().map_err(|error| unusable(&self.place, error))?;
        Ok(length.try_into().unwrap_or(usize::MAX))
    }

    /// Reads all entries in ascending path order.
    pub fn batches(&self) -> Result<impl Iterator<Item = Result<Batch, IndexError>>, IndexError> {
        let read = || -> Result<_, redb::Error> {
            let table = self.database.begin_read()?.open_table(ENTRIES)?;
            Ok(table.range_owned(..)?)
        };
        let entries = read().map_err(|error| unusable(&self.place, error))?;
        let mut entries = entries.map(|entry| {
            let (path, record) = entry.map_err(|error| unusable(&self.place, error.into()))?;
            let path = WirePath::try_from(path.value().to_owned())
                .map_err(|error| damaged(&self.place, &error))?;
            Ok((path, decode(&self.place, record.value())?))
        });

        Ok(iter::from_fn(move || {
            let batch: Result<Batch, _> = entries.by_ref().take(BATCH_LENGTH).collect();
            let is_end = batch.as_ref().is_ok_and(Vec::is_empty);
            (!is_end).then_some(batch)
        }))
    }
}

/// Mutable view of an index inside a write transaction.
pub struct Entries<'a> {
    place: &'a str,
    table: Table<'a, &'static str, &'static [u8]>,
    forgotten: Table<'a, &'static str, &'static [u8]>,
    unplaced: Table<'a, (), &'static [u8]>,
}

impl Entries<'_> {
    pub fn get(&self, path: &WirePath) -> Result<Option<Record>, IndexError> {
        self.get_from(&self.table, path)
    }

    /// Like [`ServerIndex::get_forgotten`], within the current transaction.
    pub fn get_forgotten(&self, path: &WirePath) -> Result<Option<Record>, IndexError> {
        self.get_from(&self.forgotten, path)
    }

    fn get_from(
        &self,
        table: &Table<'_, &'static str, &'static [u8]>,
        path: &WirePath,
    ) -> Result<Option<Record>, IndexError> {
        let record = table
            .get(path.as_str())
            .map_err(|error| unusable(self.place, error.into()))?;
        record
            .map(|record| decode(self.place, record.value()))
            .transpose()
    }

    /// Stores a path's [`Record`] in the forgotten table, or removes it when `record` is `None`.
    pub fn set_forgotten(
        &mut self,
        path: &WirePath,
        record: Option<&Record>,
    ) -> Result<(), IndexError> {
        set(self.place, &mut self.forgotten, path, record)
    }

    /// Records the staged files to be moved into place after this transaction commits.
    pub fn set_unplaced(&mut self, unplaced: &[Unplaced]) -> Result<(), IndexError> {
        let bytes = postcard::to_stdvec(unplaced).expect("the value has a fixed shape");
        self.unplaced
            .insert((), bytes.as_slice())
            .map(drop)
            .map_err(|error| unusable(self.place, error.into()))
    }

    /// Returns whether `directory` contains any recorded path.
    pub fn has_any_in(&self, directory: &WirePath) -> Result<bool, IndexError> {
        let [start, end] = inside(directory);
        let mut range = self
            .table
            .range(start.as_str()..end.as_str())
            .map_err(|error| unusable(self.place, error.into()))?;
        let first = range
            .next()
            .transpose()
            .map_err(|error| unusable(self.place, error.into()))?;
        Ok(first.is_some())
    }

    /// Updates a path's record. Passing `None` removes the path's record and every record below it.
    pub fn correct(&mut self, path: &WirePath, record: Option<&Record>) -> Result<(), IndexError> {
        self.set(path, record)?;
        if record.is_some() {
            return Ok(());
        }

        let [start, end] = inside(path);
        self.table
            .retain_in(start.as_str()..end.as_str(), |_, _| false)
            .map_err(|error| unusable(self.place, error.into()))
    }

    pub fn set(&mut self, path: &WirePath, record: Option<&Record>) -> Result<(), IndexError> {
        set(self.place, &mut self.table, path, record)
    }
}

fn set(
    place: &str,
    table: &mut Table<'_, &'static str, &'static [u8]>,
    path: &WirePath,
    record: Option<&Record>,
) -> Result<(), IndexError> {
    let changed = match record {
        Some(record) => {
            let bytes = postcard::to_stdvec(record).expect("the value has a fixed shape");
            table.insert(path.as_str(), bytes.as_slice()).map(drop)
        }
        None => table.remove(path.as_str()).map(drop),
    };
    changed.map_err(|error| unusable(place, error.into()))
}

/// Returns the inclusive start and exclusive end keys covering all paths inside `directory`.
fn inside(directory: &WirePath) -> [String; 2] {
    // `0` is the character after `/`.
    ["/", "0"].map(|next| format!("{}{next}", directory.as_str()))
}

fn decode<'a, T: Deserialize<'a>>(place: &str, value: &'a [u8]) -> Result<T, IndexError> {
    postcard::from_bytes(value).map_err(|error| damaged(place, &error))
}

/// Distinguishes a damaged index from an I/O or usage error such as a full disk.
fn unusable(place: &str, error: redb::Error) -> IndexError {
    match error {
        redb::Error::Io(error)
            if !matches!(
                error.kind(),
                io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof
            ) =>
        {
            let message = format!("could not use `.yonder/{place}`: {error}");
            IndexError::Io(io::Error::new(error.kind(), message))
        }
        redb::Error::PreviousIo | redb::Error::DatabaseAlreadyOpen => IndexError::Io(
            io::Error::other(format!("could not use `.yonder/{place}`: {error}")),
        ),
        error => damaged(place, &error),
    }
}

fn damaged(place: &str, error: &dyn Display) -> IndexError {
    IndexError::Lost(format!(
        "the file `.yonder/{place}` in the data root is damaged ({error})"
    ))
}
