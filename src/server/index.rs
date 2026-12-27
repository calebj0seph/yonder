//! The index of a sync on the server, which is the record of the files that Yonder wrote there.
//!
//! Nothing else tells those files from others in the same directory. We therefore never replace an
//! index that is missing or damaged by an empty one.

use std::io;

use cap_std::fs::{Dir, OpenOptions};
use redb::{
    Builder, ReadOnlyTable, ReadableDatabase, ReadableTable, TableDefinition, backends::FileBackend,
};

use crate::sync::{
    id::Id,
    index::{Digest, Digester, Entry},
    path::WirePath,
};

#[cfg(test)]
pub mod tests;

/// The directory in `.yonder` with a file for each sync.
const DIRECTORY: &str = "indexes";

/// Each path with its [`Entry`], encoded with `postcard`. The table has another name than that in a
/// client's cache, so that neither file can be taken for the other.
const ENTRIES: TableDefinition<&str, &[u8]> = TableDefinition::new("entries");

/// The memory that reading an index can take, however large the index is.
const CACHE_SIZE: usize = 16 * 1024 * 1024;

/// The size after which a part is complete. It leaves room for one more path within
/// [`MAX_FRAME_LENGTH`](crate::protocol::frame::MAX_FRAME_LENGTH).
const PART_SIZE: usize = 256 * 1024;

/// An index that is open for reading.
pub struct ServerIndex {
    /// The place of the file in `.yonder`.
    place: String,
    files: ReadOnlyTable<&'static str, &'static [u8]>,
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
        let transaction = database.begin_write()?;
        transaction.open_table(ENTRIES)?;
        transaction.commit()?;
        Ok(database.close()?)
    };
    write().map_err(io::Error::other)?;
    super::records::flush_directory(&private.open_dir(DIRECTORY)?)
}

/// Deletes the index of a sync that has no files any more.
pub fn remove(private: &Dir, id: &Id) -> io::Result<()> {
    match private.remove_file(path(id)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}

fn path(id: &Id) -> String {
    format!("{DIRECTORY}/{}.redb", id.as_str())
}

impl ServerIndex {
    pub fn open(private: &Dir, id: &Id) -> Result<Self, IndexError> {
        let place = path(id);
        let file = match private.open(&place) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let message = format!("the file `.yonder/{place}` in the data root is missing");
                return Err(IndexError::Lost(message));
            }
            file => file.map_err(|error| {
                let message = format!("could not open `.yonder/{place}`: {error}");
                io::Error::new(error.kind(), message)
            })?,
        };
        let open = || -> Result<_, redb::Error> {
            let database = Builder::new()
                .set_cache_size(CACHE_SIZE)
                // Without the check, a damaged file can cause a panic.
                .set_check_integrity_on_open(true)
                .open_read_only_with_backend(FileBackend::new(file.into_std()))?;
            Ok(database.begin_read()?.open_table(ENTRIES)?)
        };
        match open() {
            Ok(files) => Ok(Self { place, files }),
            Err(error) => Err(unusable(&place, error)),
        }
    }

    pub fn digest(&self) -> Result<Digest, IndexError> {
        let mut digester = Digester::default();
        self.for_each(|path, entry| {
            digester.add(&path, &entry);
            true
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
        self.for_each(|path, entry| {
            size += path.as_str().len() + size_of::<Entry>();
            part.push((path, entry));
            if size < PART_SIZE {
                return true;
            }
            size = 0;
            send(std::mem::take(&mut part))
        })?;
        if !part.is_empty() {
            send(part);
        }
        Ok(())
    }

    /// Visits the entries in the order of their paths, until `visit` returns false.
    fn for_each(&self, mut visit: impl FnMut(WirePath, Entry) -> bool) -> Result<(), IndexError> {
        let unusable = |error: redb::StorageError| unusable(&self.place, error.into());
        for file in self.files.iter().map_err(unusable)? {
            let (path, entry) = file.map_err(unusable)?;
            let path = WirePath::try_from(path.value().to_owned())
                .map_err(|error| damaged(&self.place, &error))?;
            let entry = postcard::from_bytes(entry.value())
                .map_err(|error| damaged(&self.place, &error))?;
            if !visit(path, entry) {
                break;
            }
        }
        Ok(())
    }
}

/// Tells an index that is lost from one that cannot be read now, for example because the disk fails.
fn unusable(place: &str, error: redb::Error) -> IndexError {
    match error {
        redb::Error::Io(error)
            if !matches!(
                error.kind(),
                io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof
            ) =>
        {
            let message = format!("could not read `.yonder/{place}`: {error}");
            IndexError::Io(io::Error::new(error.kind(), message))
        }
        error => damaged(place, &error),
    }
}

fn damaged(place: &str, error: &dyn std::error::Error) -> IndexError {
    IndexError::Lost(format!(
        "the file `.yonder/{place}` in the data root is damaged ({error})"
    ))
}
