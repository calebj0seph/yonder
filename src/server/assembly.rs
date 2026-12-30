//! Putting a large file together from the version that the server has and the chunks that this lacks.
//!
//! The new file grows in the staging directory. The old one is only read, so whatever happens to either of
//! them, the old one stays as it is until the new one is complete.

use std::{
    collections::HashMap,
    fs::File,
    io::{self, Read},
    vec,
};

use tokio::sync::OwnedSemaphorePermit;

use super::{
    directory::{Counted, Steps},
    staging::{OTHER_CONTENT, Staged, Staging},
    system,
};
use crate::{
    protocol::recipe::{Chunk, ChunkSet},
    sync::{chunks, id::Id, index::Entry, path::WirePath},
};

#[cfg(test)]
mod tests;

/// The recipe of a file that arrives in parts.
pub struct Recipe {
    pub path: WirePath,
    /// The size of the file, as the client announced it.
    size: u64,
    /// The name of the new file for other connections, if they send the chunks.
    name: Option<Id>,
    /// The length of all chunks so far.
    length: u64,
    chunk_count: usize,
    places: HashMap<Chunk, Places>,
    /// The room for the chunks that the client announced.
    room: OwnedSemaphorePermit,
}

/// Where a chunk comes in a file. A file can repeat one chunk very often.
struct Places {
    first_position: usize,
    offsets: Vec<u64>,
}

impl Recipe {
    pub fn new(path: WirePath, size: u64, name: Option<Id>, room: OwnedSemaphorePermit) -> Self {
        Self {
            path,
            size,
            name,
            length: 0,
            chunk_count: 0,
            places: HashMap::new(),
            room,
        }
    }

    pub fn add(&mut self, chunks: &[Chunk]) -> io::Result<()> {
        if chunks.len() > self.room.num_permits() - self.chunk_count {
            return Err(io::Error::other(
                "the client sent more chunks than it announced",
            ));
        }
        for chunk in chunks {
            let places = self.places.entry(*chunk).or_insert_with(|| Places {
                first_position: self.chunk_count,
                offsets: Vec::new(),
            });
            places.offsets.push(self.length);
            self.chunk_count += 1;
            self.length += u64::from(chunk.length);
        }
        if self.length > self.size {
            let message = "the chunks are longer than the size that the client announced";
            return Err(io::Error::other(message));
        }
        Ok(())
    }

    pub fn is_complete(&self) -> bool {
        self.length == self.size
    }
}

/// A new version of a file, some chunks of which are still missing.
pub struct Assembly {
    pub path: WirePath,
    file: File,
    staged: Staged,
    /// In the order in which they first come in the file.
    missing: vec::IntoIter<(Chunk, Places)>,
    _room: OwnedSemaphorePermit,
}

impl Assembly {
    /// Starts a file with the chunks that `old` also has, and returns it with those that are missing. An
    /// `old` that changes meanwhile, or that cannot be read to its end, only has fewer of them.
    pub fn start(
        recipe: Recipe,
        old: Option<impl Read>,
        staging: &mut Staging,
        steps: &Steps,
    ) -> io::Result<(Self, ChunkSet)> {
        let Recipe {
            path,
            size,
            name,
            mut places,
            room,
            ..
        } = recipe;
        let (mut file, staged) = match name {
            Some(name) => staging.create_as(name.as_str().to_owned(), size)?,
            None => staging.create(size)?,
        };
        for content in old.into_iter().flat_map(chunks::split) {
            let Ok(content) = content else { break };
            if let Some(places) = places.remove(&Chunk::of(&content))
                && let Err(error) = write(&mut file, &content, &places, staging, steps)
            {
                drop(file);
                staging.discard(&staged);
                return Err(error);
            }
            if places.is_empty() {
                break;
            }
        }
        let mut missing: Vec<_> = places.into_iter().collect();
        missing.sort_unstable_by_key(|(_, places)| places.first_position);
        let mut set = ChunkSet::default();
        for (_, places) in &missing {
            set.insert(places.first_position);
        }
        let assembly = Self {
            path,
            file,
            staged,
            missing: missing.into_iter(),
            _room: room,
        };
        Ok((assembly, set))
    }

    /// Adds the next of the missing chunks.
    pub fn add(&mut self, mut content: &[u8], staging: &Staging, steps: &Steps) -> io::Result<()> {
        while !content.is_empty() {
            let Some((chunk, places)) = self.missing.next() else {
                return Err(io::Error::other("the client sent more than was missing"));
            };
            let Some(content) = content.split_off(..chunk.length as usize) else {
                return Err(io::Error::other("the client sent only a part of a chunk"));
            };
            write(&mut self.file, content, &places, staging, steps)?;
        }
        Ok(())
    }

    /// Reads the whole file, and checks that it has the content that `entry` says.
    pub fn check(
        &self,
        entry: &Entry,
        staging: &Staging,
        steps: &Steps,
    ) -> io::Result<Result<(), &'static str>> {
        let file = system::open_file(&staging.directory, &self.staged.name)?;
        // Another connection can have written far behind the end, and reading that would take very long.
        if file.metadata()?.len() != self.staged.size {
            return Ok(Err(OTHER_CONTENT));
        }
        let content = Counted { file, steps }.hash()?;
        if !entry.has_content_of(&Entry::file(content)) {
            return Ok(Err(OTHER_CONTENT));
        }
        // After a power cut, the file could otherwise have its full size and miss parts in the middle, which only
        // `yonder verify` would find.
        self.file.sync_data()?;
        Ok(Ok(()))
    }

    /// Closes the file.
    pub fn into_staged(self) -> (WirePath, Staged) {
        (self.path, self.staged)
    }
}

/// Writes a chunk to all of its places. Each one counts as a step, because there can be a million.
fn write(
    file: &mut File,
    content: &[u8],
    places: &Places,
    staging: &Staging,
    steps: &Steps,
) -> io::Result<()> {
    for offset in &places.offsets {
        steps.add();
        staging.write_at(file, *offset, content)?;
    }
    Ok(())
}
