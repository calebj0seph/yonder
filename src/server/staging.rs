//! Staged files and links held in `.yonder` until they are ready to be moved into place.
//!
//! Because `.yonder` sits outside the sync directories, other programs on the server see either the old file
//! or the new one, never a half-written file.

use std::{
    collections::HashSet,
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
};

use cap_std::{ambient_authority, fs::Dir};

use super::{
    directory::Counted,
    system::{self, Status},
    tree,
};
use crate::{
    protocol::message::FilePart,
    sync::{
        id::Id,
        index::{ContentId, Entry},
        path::WirePath,
    },
};

#[cfg(test)]
use crate::test_moments::{self, Moment};

#[cfg(test)]
mod tests;

/// Subdirectory inside `.yonder` containing one staging directory per sync.
const DIRECTORY: &str = "staging";

/// Free disk space reserved for the index, in bytes. Without this reserve, staged files from a message could
/// consume the space the index needs to record them, preventing any change in the message from landing.
///
/// The largest message grows an index by up to 10 MiB in our measurements. A file-system quota not reflected
/// in reported free space can still be exhausted by staged files. `DISK_FULL_HINT` names this size.
const RESERVE: u64 = 16 * 1024 * 1024;

/// File inside `.yonder` used by tests to override reported free space for staged files.
#[cfg(test)]
pub const ROOM: &str = "test-room";

#[cfg(test)]
thread_local! {
    /// Callback run by tests after the first read of the next [`Staging::copy`].
    pub static DURING_COPY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Failure reason when a staged file's hash does not match its announced entry.
pub const OTHER_CONTENT: &str = "the content does not match what the client announced";

/// Maximum buffer size in bytes held in memory while copying a file into staging.
const COPY_BUFFER: u64 = 256 * 1024;

/// Bytes of a file assembled from parts that may wait to be written to disk. Without a limit, the final flush
/// on a slow disk could take so long that the client gives up waiting for the reply.
const MAX_UNFLUSHED: u64 = 64 * 1024 * 1024;

/// Staging directory for one sync.
pub struct Staging {
    pub directory: Dir,

    /// Combined with `count` to give each staged file a name that has not been used before. The index can
    /// still record names from an earlier message.
    prefix: String,

    count: u64,
    #[cfg(test)]
    private: Dir,

    /// Key identifying this sync to [`test_moments`].
    #[cfg(test)]
    pub id: String,
}

/// A file or symlink in the staging directory.
#[derive(Debug)]
pub struct Staged {
    pub name: String,
    pub size: u64,
}

impl Staging {
    /// Opens the sync's staging directory, creating it if needed.
    pub fn open(private: &Dir, id: &Id) -> io::Result<Self> {
        private.create_dir_all(DIRECTORY)?;
        let all = private.open_dir(DIRECTORY)?;
        if system::status(&all, id.as_str())?.is_none() {
            all.create_dir(id.as_str())?;
        }

        Self::find(private, id)
    }

    /// Opens an existing staging directory for a sync.
    fn find(private: &Dir, id: &Id) -> io::Result<Self> {
        let all = system::open_directory(private, DIRECTORY)?;
        let directory = system::open_directory(&all, id.as_str())?;

        Ok(Self {
            directory,
            prefix: Id::random().as_str()[..16].to_owned(),
            count: 0,
            #[cfg(test)]
            private: private.try_clone()?,
            #[cfg(test)]
            id: id.as_str().to_owned(),
        })
    }

    pub fn names(&self) -> io::Result<HashSet<String>> {
        self.directory
            .entries()?
            .map(|file| Ok(file?.file_name().to_string_lossy().into_owned()))
            .collect()
    }

    /// Deletes everything in the staging directory.
    pub fn clear(&self) -> io::Result<()> {
        for file in self.directory.entries()? {
            tree::remove(&self.directory, file?.file_name().as_ref())?;
            #[cfg(test)]
            test_moments::reach(Path::new(&self.id), Moment::Between);
        }
        Ok(())
    }

    /// Stages a file or symlink whose content has already been verified.
    pub fn add(&mut self, entry: &Entry, content: &[u8]) -> io::Result<Staged> {
        let size = content.len() as u64;
        if let Entry::Symlink(_) = entry {
            self.check_room(size)?;
            let name = self.next_name();
            system::create_symlink(content, &self.directory, &name)?;
            return Ok(Staged { name, size });
        }

        let (mut file, staged) = self.create(size)?;
        let written = file.write_all(content);
        drop(file);

        if written.is_err() {
            // The disk can be full, and a subsequent file may be smaller.
            self.discard(&staged);
        }

        written.map(|()| staged)
    }

    /// Copies an open file into staging if its content matches `entry`, applying `mode` if given and
    /// preserving its modification time if `keeps_time` is true. Returns `None` and discards the staged file
    /// if the content differs or the file cannot be read.
    pub fn copy(
        &mut self,
        mut from: Counted<'_>,
        status: &Status,
        entry: &Entry,
        mode: Option<u32>,
        keeps_time: bool,
    ) -> io::Result<Option<Staged>> {
        let Ok(modified) = from.file.metadata().and_then(|file| file.modified()) else {
            return Ok(None);
        };

        let (mut file, staged) = self.create(status.size)?;

        let copied = (|| {
            let Some(content) = self.copy_and_hash(&mut from, &mut file, status.size)? else {
                return Ok(false);
            };
            if !entry.has_content_of(&Entry::file(content)) {
                return Ok(false);
            }

            if let Some(mode) = mode {
                system::set_mode(&self.directory, &staged.name, mode)?;
            }

            if keeps_time {
                // Set the modification time last, once nothing else will write to the copy.
                file.set_modified(modified)?;
            }

            Ok(true)
        })();

        drop(file);
        if !matches!(copied, Ok(true)) {
            self.discard(&staged);
        }

        copied.map(|is_copied| is_copied.then_some(staged))
    }

    /// Copies at most `size` bytes of `from` into the staged `file` and returns the hash of the copied bytes,
    /// or `None` if reading `from` fails.
    fn copy_and_hash(
        &self,
        from: &mut Counted<'_>,
        file: &mut File,
        size: u64,
    ) -> io::Result<Option<ContentId>> {
        let mut hasher = blake3::Hasher::new();
        let mut buffer = vec![0; size.clamp(1, COPY_BUFFER) as usize];

        // Cap reads at the initial size because another program can append faster than we read.
        let mut rest = from.take(size);
        loop {
            let Ok(length) = rest.read(&mut buffer) else {
                return Ok(None);
            };
            if length == 0 {
                break;
            }

            hasher.update(&buffer[..length]);
            self.write(file, &buffer[..length])?;

            #[cfg(test)]
            if let Some(action) = DURING_COPY.take() {
                action();
            }
        }

        Ok(Some(ContentId(hasher.finalize().into())))
    }

    /// Removes a staged file that will not be placed. A failure only leaves it taking space until the next
    /// connection, so ignore errors.
    pub fn discard(&self, staged: &Staged) {
        let _ = self.directory.remove_file(&staged.name);
    }

    /// Starts staging a large file that arrives sequentially in parts.
    pub fn receive(&mut self, path: WirePath, size: u64) -> io::Result<Incoming> {
        let (file, staged) = self.create(size)?;
        Ok(Incoming {
            path,
            file,
            hasher: blake3::Hasher::new(),
            missing: size,
            staged,
        })
    }

    /// Creates an empty staged file expected to grow to `size` bytes.
    pub fn create(&mut self, size: u64) -> io::Result<(File, Staged)> {
        let name = self.next_name();
        self.create_as(name, size)
    }

    /// Like [`create`](Self::create), using a caller-supplied unique `name`.
    pub fn create_as(&mut self, name: String, size: u64) -> io::Result<(File, Staged)> {
        self.check_room(size)?;
        let file = system::create_file(&self.directory, &name)?;
        Ok((file, Staged { name, size }))
    }

    /// Writes a part of a large file, re-checking free space because other uploads can have used it since
    /// the transfer started.
    pub fn write(&self, file: &mut File, part: &[u8]) -> io::Result<()> {
        self.check_room(part.len() as u64)?;
        file.write_all(part)
    }

    /// Writes a part of a file whose parts can arrive in any order. Flushes to disk whenever a part crosses
    /// a multiple of [`MAX_UNFLUSHED`] in the file.
    pub fn write_at(&self, file: &mut File, offset: u64, part: &[u8]) -> io::Result<()> {
        file.seek(SeekFrom::Start(offset))?;
        self.write(file, part)?;

        let end = offset + part.len() as u64;
        if offset / MAX_UNFLUSHED != end / MAX_UNFLUSHED {
            file.sync_data()?;
        }

        Ok(())
    }

    /// Returns a `StorageFull` error if writing `size` bytes would leave less than [`RESERVE`] bytes free.
    pub fn check_room(&self, size: u64) -> io::Result<()> {
        let room = system::free_space(&self.directory)?.saturating_sub(RESERVE);
        #[cfg(test)]
        let room = match self.private.read_to_string(ROOM) {
            Ok(room) => room.parse().unwrap(),
            Err(_) => room,
        };

        if size > room {
            return Err(io::ErrorKind::StorageFull.into());
        }

        Ok(())
    }

    fn next_name(&mut self) -> String {
        self.count += 1;
        format!("{}-{}", self.prefix, self.count)
    }
}

/// A large file arriving sequentially as a single stream of parts.
pub struct Incoming {
    pub path: WirePath,
    file: File,
    hasher: blake3::Hasher,
    /// Number of bytes still expected from the client.
    missing: u64,
    staged: Staged,
}

impl Incoming {
    /// Appends `part` to the staged file, failing if it would exceed the size the client announced.
    pub fn add(&mut self, part: &[u8], staging: &Staging) -> io::Result<()> {
        let Some(missing) = self.missing.checked_sub(part.len() as u64) else {
            return Err(io::Error::other("the client sent more than it announced"));
        };

        staging.write(&mut self.file, part)?;
        self.hasher.update(part);
        self.missing = missing;
        Ok(())
    }

    /// Verifies that all announced bytes arrived and that the content hash matches `entry`.
    pub fn check(&self, entry: &Entry) -> Result<(), &'static str> {
        if self.missing > 0 {
            return Err("the client did not send the complete file");
        }

        let content = ContentId(self.hasher.finalize().into());
        if !entry.has_content_of(&Entry::file(content)) {
            return Err(OTHER_CONTENT);
        }

        Ok(())
    }

    /// Closes the open file handle and returns the path and [`Staged`] entry.
    pub fn into_staged(self) -> (WirePath, Staged) {
        (self.path, self.staged)
    }
}

/// Writes a part of a file that another process created in a sync's staging directory. Because that other
/// process alone decides whether to move the file into place, no lock is needed here. This never creates a
/// file, because the caller may be a client that does not own the data root.
pub fn store(root: &Path, part: &FilePart) -> io::Result<()> {
    let root = Dir::open_ambient_dir(root, ambient_authority())?;
    let staging = Staging::find(&root.open_dir(".yonder")?, &part.key.id)?;

    let content = part.content.decompress().map_err(io::Error::other)?;
    let mut file = system::open_for_writing(&staging.directory, part.name.as_str())?;
    staging.write_at(&mut file, part.offset, &content)
}

/// Returns the sync IDs that currently have a staging directory.
pub fn syncs(private: &Dir) -> io::Result<Vec<Id>> {
    let all = match private.read_dir(DIRECTORY) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        all => all?,
    };

    let mut syncs = Vec::new();
    for entry in all {
        let name = entry?.file_name().into_string();
        syncs.extend(name.ok().and_then(|name| Id::try_from(name).ok()));
    }

    Ok(syncs)
}

/// Deletes a sync's staging directory if it exists.
pub fn remove(private: &Dir, id: &Id) -> io::Result<()> {
    match private.remove_dir_all(format!("{DIRECTORY}/{}", id.as_str())) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}
