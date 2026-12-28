//! New files before they are in their place.
//!
//! They are in `.yonder`, where no program looks for the files of a sync. A program on the server
//! therefore sees the old file or the new one, and never a part of one.

use std::{
    fs::File,
    io::{self, Write},
};

use cap_std::fs::Dir;

use super::system;
use crate::sync::{
    id::Id,
    index::{ContentId, Entry},
    path::WirePath,
};

#[cfg(test)]
mod tests;

/// The directory in `.yonder` with a directory for each sync.
const DIRECTORY: &str = "staging";

/// The reason to refuse a file with another hash than its entry has.
pub const OTHER_CONTENT: &str = "the content is not what the client announced";

/// The staged files of one sync.
pub struct Staging {
    pub directory: Dir,
    /// The number of files so far, which gives each one a name of its own.
    count: u64,
}

/// A file or a link in the staging directory.
#[derive(Debug)]
pub struct Staged {
    pub name: String,
    pub size: u64,
}

impl Staging {
    /// Opens the staging directory of a sync, which is empty.
    pub fn open(private: &Dir, id: &Id) -> io::Result<Self> {
        private.create_dir_all(DIRECTORY)?;
        let all = private.open_dir(DIRECTORY)?;
        if system::status(&all, id.as_str())?.is_none() {
            all.create_dir(id.as_str())?;
        }
        let directory = system::open_directory(&all, id.as_str())?;
        Ok(Self {
            directory,
            count: 0,
        })
    }

    /// Deletes every staged file.
    pub fn clear(&self) -> io::Result<()> {
        for file in self.directory.entries()? {
            self.directory.remove_file(file?.file_name())?;
        }
        Ok(())
    }

    /// Writes a file or a link whose content has been checked.
    pub fn add(&mut self, entry: &Entry, content: &[u8]) -> io::Result<Staged> {
        let name = self.next_name();
        match entry {
            Entry::Symlink(_) => system::create_symlink(content, &self.directory, &name)?,
            _ => system::create_file(&self.directory, &name)?.write_all(content)?,
        }
        Ok(Staged {
            name,
            size: content.len() as u64,
        })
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
        let file = system::create_file(&self.directory, &name)?;
        Ok((file, Staged { name, size }))
    }

    fn next_name(&mut self) -> String {
        self.count += 1;
        self.count.to_string()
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
    pub fn add(&mut self, part: &[u8]) -> io::Result<()> {
        let Some(missing) = self.missing.checked_sub(part.len() as u64) else {
            return Err(io::Error::other("the client sent more than it announced"));
        };
        self.file.write_all(part)?;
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

/// Deletes what earlier connections left in the staging directories of all syncs.
pub fn remove_all(private: &Dir) -> io::Result<()> {
    remove_directory(private, DIRECTORY)
}

/// Deletes the staging directory of a sync.
pub fn remove(private: &Dir, id: &Id) -> io::Result<()> {
    remove_directory(private, &format!("{DIRECTORY}/{}", id.as_str()))
}

fn remove_directory(private: &Dir, path: &str) -> io::Result<()> {
    match private.remove_dir_all(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}
