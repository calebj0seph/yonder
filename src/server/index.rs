//! The index of a sync on the server, which is the record of the files that Yonder wrote there.
//!
//! Nothing else tells those files from others in the same directory. We therefore never replace an
//! index that is missing or damaged by an empty one.

use std::{collections::BTreeSet, fmt::Display, io};

use cap_std::fs::{Dir, OpenOptions};
use redb::{
    Builder, Database, ReadableDatabase, ReadableTable, Table, TableDefinition, WriteTransaction,
    backends::FileBackend,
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

/// The directory in `.yonder` with a file for each sync.
const DIRECTORY: &str = "indexes";

/// Each path with its [`Record`], encoded with `postcard`. The table has another name than that in a
/// client's cache, so that neither file can be taken for the other.
const ENTRIES: TableDefinition<&str, &[u8]> = TableDefinition::new("entries");

/// The paths that a pattern on the client leaves out now, with what the index said about them. They stay on the
/// server, and Yonder may replace them if they come back. A comparison does not see them.
///
/// A path can also be here while the index has it. The index counts then.
const FORGOTTEN: TableDefinition<&str, &[u8]> = TableDefinition::new("forgotten");

/// The list of [`Unplaced`] files of the last change, encoded with `postcard`.
const UNPLACED: TableDefinition<(), &[u8]> = TableDefinition::new("unplaced");

/// The memory that an open index can take, however large the index is.
const CACHE_SIZE: usize = 16 * 1024 * 1024;

/// The size after which a part is complete. It leaves room for one more path within
/// [`MAX_FRAME_LENGTH`](crate::protocol::frame::MAX_FRAME_LENGTH).
pub const PART_SIZE: usize = 256 * 1024;

/// What the server knows about a path.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub entry: Entry,
    /// How a file or a link looked when we last read it and found what the entry says. `None` for a
    /// directory, and when a change since then may not show.
    pub seen: Option<Seen>,
}

impl Record {
    /// Returns the record of something that nobody has read since Yonder wrote it.
    pub fn unread(entry: Entry) -> Self {
        Self { entry, seen: None }
    }
}

/// What changes when another program changes a file. A client never gets it.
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

/// A new file or link that has a record, and that we then move into its place. While its staged file is there,
/// this has not happened.
#[derive(Serialize, Deserialize)]
pub struct Unplaced {
    /// The name of the staged file.
    pub staged: String,
    pub path: WirePath,
    /// The record to go back to if the file does not get its place.
    pub previous: Option<Record>,
}

/// An index that is open. Nobody else can open the file at the same time.
///
/// After an error, `redb` refuses every other operation. Drop the index then, and open it again.
pub struct ServerIndex {
    /// The place of the file in `.yonder`.
    place: String,
    inode: u64,
    database: Database,
}

#[cfg(test)]
impl Drop for ServerIndex {
    /// The database closes after this.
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

/// Creates an empty index for a new sync, and replaces what an interrupted creation left.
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

/// Deletes the index of a sync that is being deleted.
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

/// Starts a change that `redb` writes to the disk before it marks it as valid.
///
/// By default `redb` does both at once. When it finds a damaged state later, it then takes that for a
/// change that a crash interrupted, and goes back to the state before it without saying so. We would
/// lose the records of files that Yonder wrote. This way it reports the damage.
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
            // `redb` makes a new database out of an empty file, which does not have the table.
            database.begin_read()?.open_table(ENTRIES)?;
            Ok(database)
        };
        match open() {
            Ok(database) => Ok(Self {
                place,
                inode,
                database,
            }),
            Err(error) => Err(unusable(&place, error)),
        }
    }

    /// Whether the path still leads to the file that we opened. Records in a file that someone has
    /// deleted would be gone with the connection.
    pub fn is_in_place(&self, private: &Dir) -> bool {
        let (directory, name) = self.place.split_once('/').expect("it is in a directory");
        let directory = private.open_dir(directory);
        let found = directory.and_then(|directory| system::status(&directory, name));
        found.is_ok_and(|found| found.is_some_and(|found| found.inode == self.inode))
    }

    /// Makes several changes in one step, and returns when they would survive a power cut. When
    /// `change` fails, nothing changes.
    ///
    /// This forgets the [`Unplaced`] files of the change before, because their earlier records could undo this one.
    pub fn change<T>(
        &self,
        change: impl FnOnce(&mut Entries<'_>) -> Result<T, IndexError>,
    ) -> Result<T, IndexError> {
        let unusable = |error| unusable(&self.place, error);
        let transaction = begin_write(&self.database).map_err(unusable)?;
        let changed = {
            let open = |table| {
                let table = transaction.open_table(table);
                table.map_err(|error| unusable(error.into()))
            };
            let mut entries = Entries {
                place: &self.place,
                table: open(ENTRIES)?,
                forgotten: open(FORGOTTEN)?,
                unplaced: transaction
                    .open_table(UNPLACED)
                    .map_err(|error| unusable(error.into()))?,
            };
            let removed = entries.unplaced.remove(()).map(drop);
            removed.map_err(|error| unusable(error.into()))?;
            change(&mut entries)?
        };
        transaction
            .commit()
            .map_err(|error| unusable(error.into()))?;
        Ok(changed)
    }

    /// Corrects the records of several paths, which come in their order.
    pub fn set_all(&self, records: &[(WirePath, Option<Record>)]) -> Result<(), IndexError> {
        if records.is_empty() {
            return Ok(());
        }
        self.change(|entries| {
            // From the end, what is in a directory comes before the directory.
            for (path, record) in records.iter().rev() {
                entries.correct(path, record.as_ref())?;
            }
            Ok(())
        })
    }

    pub fn get(&self, path: &WirePath) -> Result<Option<Record>, IndexError> {
        self.get_from(ENTRIES, path)
    }

    /// Returns what the index said about a path before it was forgotten.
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
        let record = read().map_err(|error| unusable(&self.place, error))?;
        record
            .map(|record| decode(&self.place, &record))
            .transpose()
    }

    /// Returns what [`Entries::set_unplaced`] has stored.
    pub fn unplaced(&self) -> Result<Vec<Unplaced>, IndexError> {
        let read = || -> Result<_, redb::Error> {
            let table = self.database.begin_read()?.open_table(UNPLACED)?;
            Ok(table.get(())?.map(|unplaced| unplaced.value().to_vec()))
        };
        let unplaced = read().map_err(|error| unusable(&self.place, error))?;
        unplaced.map_or(Ok(Vec::new()), |unplaced| decode(&self.place, &unplaced))
    }

    pub fn digest(&self) -> Result<Digest, IndexError> {
        let mut digester = Digester::default();
        self.for_each(|path, record| {
            digester.add(&path, &record.entry);
            Ok(true)
        })?;
        Ok(digester.finish())
    }

    /// Passes all entries on in parts that each fit into a frame, until `send` returns false.
    pub fn send_parts(
        &self,
        mut send: impl FnMut(Vec<(WirePath, Entry)>) -> bool,
    ) -> Result<(), IndexError> {
        let mut part = Vec::new();
        let mut size = 0;
        self.for_each(|path, record| {
            size += path.as_str().len() + size_of::<Entry>();
            part.push((path, record.entry));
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

    /// Returns the paths of everything that Yonder has put there, also of what was forgotten.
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

    /// Visits the paths in their order, until `visit` returns false.
    pub fn for_each(
        &self,
        mut visit: impl FnMut(WirePath, Record) -> Result<bool, IndexError>,
    ) -> Result<(), IndexError> {
        let unusable = |error| unusable(&self.place, error);
        let read =
            || -> Result<_, redb::Error> { Ok(self.database.begin_read()?.open_table(ENTRIES)?) };
        let table = read().map_err(unusable)?;
        for item in table.iter().map_err(|error| unusable(error.into()))? {
            let (path, record) = item.map_err(|error| unusable(error.into()))?;
            let path = WirePath::try_from(path.value().to_owned())
                .map_err(|error| damaged(&self.place, &error))?;
            if !visit(path, decode(&self.place, record.value())?)? {
                break;
            }
        }
        Ok(())
    }
}

/// The records of an index during a change.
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

    /// As [`ServerIndex::get_forgotten`].
    pub fn get_forgotten(&self, path: &WirePath) -> Result<Option<Record>, IndexError> {
        self.get_from(&self.forgotten, path)
    }

    fn get_from(
        &self,
        table: &Table<'_, &'static str, &'static [u8]>,
        path: &WirePath,
    ) -> Result<Option<Record>, IndexError> {
        let record = table.get(path.as_str());
        let record = record.map_err(|error| unusable(self.place, error.into()))?;
        record
            .map(|record| decode(self.place, record.value()))
            .transpose()
    }

    /// Keeps what the index says about a path that a pattern leaves out now, or with `None` nothing, because what
    /// was there has gone.
    pub fn set_forgotten(
        &mut self,
        path: &WirePath,
        record: Option<&Record>,
    ) -> Result<(), IndexError> {
        set(self.place, &mut self.forgotten, path, record)
    }

    /// Notes the files that get their places after this change.
    pub fn set_unplaced(&mut self, unplaced: &[Unplaced]) -> Result<(), IndexError> {
        let unplaced = postcard::to_stdvec(unplaced).expect("the value has a fixed shape");
        let set = self.unplaced.insert((), unplaced.as_slice()).map(drop);
        set.map_err(|error| unusable(self.place, error.into()))
    }

    /// Whether a directory holds a path that has a record.
    pub fn has_any_in(&self, directory: &WirePath) -> Result<bool, IndexError> {
        let [start, end] = inside(directory);
        let mut range = self
            .table
            .range(start.as_str()..end.as_str())
            .map_err(|error| unusable(self.place, error.into()))?;
        let first = range.next().transpose();
        Ok(first
            .map_err(|error| unusable(self.place, error.into()))?
            .is_some())
    }

    /// Sets the record of a path. With `None`, the path loses its record and those of everything below it.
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
            let record = postcard::to_stdvec(record).expect("the value has a fixed shape");
            table.insert(path.as_str(), record.as_slice()).map(drop)
        }
        None => table.remove(path.as_str()).map(drop),
    };
    changed.map_err(|error| unusable(place, error.into()))
}

/// Returns the start and the end of the range that has every path in a directory.
fn inside(directory: &WirePath) -> [String; 2] {
    // `0` is the character after `/`.
    ["/", "0"].map(|next| format!("{}{next}", directory.as_str()))
}

fn decode<'a, T: Deserialize<'a>>(place: &str, value: &'a [u8]) -> Result<T, IndexError> {
    postcard::from_bytes(value).map_err(|error| damaged(place, &error))
}

/// Tells an index that is lost from one that cannot be used now, for example because the disk is full.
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
