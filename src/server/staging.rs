//! New files before they are in their place.
//!
//! They are in `.yonder`, where no program looks for the files of a sync. A program on the server
//! therefore sees the old file or the new one, and never a part of one.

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

/// The directory in `.yonder` with a directory for each sync.
const DIRECTORY: &str = "staging";

/// The free space on the disk that new files leave to the index, in bytes. Without it, the new files of a
/// message could take the space in which the index notes them, and then nothing in the message would arrive.
///
/// The largest message lets an index grow by up to 10 MiB in our measurements. A quota that the file system
/// does not show in its free space can still be used up by new files. `DISK_FULL_HINT` names this size.
const RESERVE: u64 = 16 * 1024 * 1024;

/// The file in `.yonder` with which a test limits the size of new files.
#[cfg(test)]
pub const ROOM: &str = "test-room";

#[cfg(test)]
thread_local! {
    /// What another program does after the first read of the next copy.
    pub static DURING_COPY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// The reason to refuse a file with another hash than its entry has.
pub const OTHER_CONTENT: &str = "the content is not what the client announced";

/// The most bytes of a file that a copy holds in memory.
const COPY_BUFFER: u64 = 256 * 1024;

/// How much of a file that is put together from parts can wait for the disk, in bytes. On a slow disk, the client would
/// otherwise get no answer for so long at the end of the file that it gives up.
const MAX_UNFLUSHED: u64 = 64 * 1024 * 1024;

/// The staged files of one sync.
pub struct Staging {
    pub directory: Dir,
    /// Together with `count`, this gives each file a name that no other file has had. The index can still note
    /// the names of an earlier message.
    prefix: String,
    count: u64,
    #[cfg(test)]
    private: Dir,
    /// By which [`test_moments`] knows a moment.
    #[cfg(test)]
    pub id: String,
}

/// A file or a link in the staging directory.
#[derive(Debug)]
pub struct Staged {
    pub name: String,
    pub size: u64,
}

impl Staging {
    /// Opens the staging directory of a sync.
    pub fn open(private: &Dir, id: &Id) -> io::Result<Self> {
        private.create_dir_all(DIRECTORY)?;
        let all = private.open_dir(DIRECTORY)?;
        if system::status(&all, id.as_str())?.is_none() {
            all.create_dir(id.as_str())?;
        }
        Self::find(private, id)
    }

    /// Opens the staging directory of a sync, if there is one.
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
        let files = self.directory.entries()?;
        files
            .map(|file| Ok(file?.file_name().to_string_lossy().into_owned()))
            .collect()
    }

    /// Deletes everything that is staged.
    pub fn clear(&self) -> io::Result<()> {
        for file in self.directory.entries()? {
            tree::remove(&self.directory, file?.file_name().as_ref())?;
            #[cfg(test)]
            test_moments::reach(Path::new(&self.id), Moment::Between);
        }
        Ok(())
    }

    /// Writes a file or a link whose content has been checked.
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
            // The disk can be full, and the next file smaller.
            self.discard(&staged);
        }
        written.map(|()| staged)
    }

    /// Copies an open file that has the content of `entry`, with these permissions if there are any, and with its
    /// modification time if `keeps_time` is set. Returns `None`, and keeps nothing, when it has other content or
    /// cannot be read.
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
            let mut hasher = blake3::Hasher::new();
            let mut buffer = vec![0; status.size.clamp(1, COPY_BUFFER) as usize];
            // Another program can write to the file faster than we read it.
            let mut rest = from.by_ref().take(status.size);
            loop {
                let Ok(length) = rest.read(&mut buffer) else {
                    return Ok(false);
                };
                if length == 0 {
                    break;
                }
                hasher.update(&buffer[..length]);
                self.write(&mut file, &buffer[..length])?;
                #[cfg(test)]
                if let Some(action) = DURING_COPY.take() {
                    action();
                }
            }
            let content = ContentId(hasher.finalize().into());
            if !entry.has_content_of(&Entry::file(content)) {
                return Ok(false);
            }
            if let Some(mode) = mode {
                system::set_mode(&self.directory, &staged.name, mode)?;
            }
            if keeps_time {
                // After this, nothing writes to the copy any more.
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

    /// Deletes a file that gets no place. One that is left takes up space until the next
    /// connection, which is no reason to fail.
    pub fn discard(&self, staged: &Staged) {
        let _ = self.directory.remove_file(&staged.name);
    }

    /// Starts a file that arrives in parts.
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

    /// Creates an empty file, which will have this size.
    pub fn create(&mut self, size: u64) -> io::Result<(File, Staged)> {
        let name = self.next_name();
        self.create_as(name, size)
    }

    /// As [`create`](Self::create), with a name that no other file has.
    pub fn create_as(&mut self, name: String, size: u64) -> io::Result<(File, Staged)> {
        self.check_room(size)?;
        let file = system::create_file(&self.directory, &name)?;
        Ok((file, Staged { name, size }))
    }

    /// Writes a part of a large file. Other uploads can have taken the space that was free at its start.
    pub fn write(&self, file: &mut File, part: &[u8]) -> io::Result<()> {
        self.check_room(part.len() as u64)?;
        file.write_all(part)
    }

    /// Writes a part of a file whose parts come in any order.
    pub fn write_at(&self, file: &mut File, offset: u64, part: &[u8]) -> io::Result<()> {
        file.seek(SeekFrom::Start(offset))?;
        self.write(file, part)?;
        let end = offset + part.len() as u64;
        if offset / MAX_UNFLUSHED != end / MAX_UNFLUSHED {
            file.sync_data()?;
        }
        Ok(())
    }

    /// Fails as on a full disk if new content of this size would not leave the [`RESERVE`].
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

/// A large file that arrives as a whole, in parts one after the other.
pub struct Incoming {
    pub path: WirePath,
    file: File,
    hasher: blake3::Hasher,
    /// The number of bytes that have not arrived yet.
    missing: u64,
    staged: Staged,
}

impl Incoming {
    /// Adds a part, unless it goes beyond the size that the client announced.
    pub fn add(&mut self, part: &[u8], staging: &Staging) -> io::Result<()> {
        let Some(missing) = self.missing.checked_sub(part.len() as u64) else {
            return Err(io::Error::other("the client sent more than it announced"));
        };
        staging.write(&mut self.file, part)?;
        self.hasher.update(part);
        self.missing = missing;
        Ok(())
    }

    /// Checks that the file is complete and has the content that `entry` says.
    pub fn check(&self, entry: &Entry) -> Result<(), &'static str> {
        let content = ContentId(self.hasher.finalize().into());
        if self.missing > 0 {
            Err("the client did not send all of it")
        } else if !entry.has_content_of(&Entry::file(content)) {
            Err(OTHER_CONTENT)
        } else {
            Ok(())
        }
    }

    /// Closes the file, which is complete.
    pub fn into_staged(self) -> (WirePath, Staged) {
        (self.path, self.staged)
    }
}

/// Writes a part of a file that another process has created in the staging directory of a sync. That process alone
/// decides whether the file gets a place, so this needs no lock. It creates nothing, because the client can be one
/// to which the data root does not belong.
pub fn store(root: &Path, part: &FilePart) -> io::Result<()> {
    let root = Dir::open_ambient_dir(root, ambient_authority())?;
    let staging = Staging::find(&root.open_dir(".yonder")?, &part.key.id)?;
    let content = part.content.decompress().map_err(io::Error::other)?;
    let mut file = system::open_for_writing(&staging.directory, part.name.as_str())?;
    staging.write_at(&mut file, part.offset, &content)
}

/// Returns the syncs that have a staging directory.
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

/// Deletes the staging directory of a sync.
pub fn remove(private: &Dir, id: &Id) -> io::Result<()> {
    match private.remove_dir_all(format!("{DIRECTORY}/{}", id.as_str())) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}
