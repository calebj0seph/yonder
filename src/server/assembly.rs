//! Reassembling a large file from the server's existing version and the chunks it is missing.
//!
//! The new file is written in the staging directory while the old file is only read, so whatever happens to
//! either file, the old file stays untouched until the new one is complete.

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

/// Chunk recipe for a large file arriving in parts.
pub struct Recipe {
    pub path: WirePath,
    /// Expected file size announced by the client.
    size: u64,
    /// Staged filename shared with other connections when they send the chunks.
    name: Option<Id>,
    /// Total byte length of the chunks added to the recipe so far.
    length: u64,
    chunk_count: usize,
    places: HashMap<Chunk, Places>,
    /// Permit reservation covering the chunk count the client announced.
    room: OwnedSemaphorePermit,
}

/// Positions where a chunk appears in the file. A single chunk can repeat many times.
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
            let message = "the chunks exceed the file size announced by the client";
            return Err(io::Error::other(message));
        }

        Ok(())
    }

    pub fn is_complete(&self) -> bool {
        self.length == self.size
    }
}

/// A staged file being assembled, with some chunks still missing.
pub struct Assembly {
    pub path: WirePath,
    file: File,
    staged: Staged,
    /// Missing chunks in the order they first appear in the file.
    missing: vec::IntoIter<(Chunk, Places)>,
    _room: OwnedSemaphorePermit,
}

impl Assembly {
    /// Creates the staged file populated with matching chunks from `old`, returning the assembly and the set
    /// of missing chunks. If `old` changes concurrently or cannot be read to the end, fewer chunks are
    /// reused.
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
            places: mut missing,
            room,
            ..
        } = recipe;

        let (mut file, staged) = match name {
            Some(name) => staging.create_as(name.as_str().to_owned(), size)?,
            None => staging.create(size)?,
        };

        for content in old.into_iter().flat_map(chunks::split) {
            let Ok(content) = content else { break };
            if let Some(places) = missing.remove(&Chunk::of(&content))
                && let Err(error) = write(&mut file, &content, &places, staging, steps)
            {
                drop(file);
                staging.discard(&staged);
                return Err(error);
            }

            if missing.is_empty() {
                break;
            }
        }

        let mut missing: Vec<_> = missing.into_iter().collect();
        missing.sort_unstable_by_key(|(_, places)| places.first_position);

        let mut missing_positions = ChunkSet::default();
        for (_, places) in &missing {
            missing_positions.insert(places.first_position);
        }

        let assembly = Self {
            path,
            file,
            staged,
            missing: missing.into_iter(),
            _room: room,
        };

        Ok((assembly, missing_positions))
    }

    /// Writes the next missing chunks from `content` into the staged file.
    pub fn add(&mut self, mut content: &[u8], staging: &Staging, steps: &Steps) -> io::Result<()> {
        while !content.is_empty() {
            let Some((chunk, places)) = self.missing.next() else {
                return Err(io::Error::other(
                    "the client sent more data than the missing chunks require",
                ));
            };
            let Some(content) = content.split_off(..chunk.length as usize) else {
                return Err(io::Error::other("the client sent an incomplete chunk"));
            };

            write(&mut self.file, content, &places, staging, steps)?;
        }
        Ok(())
    }

    /// Verifies that the assembled file has the announced size and the content hash in `entry`.
    pub fn check(
        &self,
        entry: &Entry,
        staging: &Staging,
        steps: &Steps,
    ) -> io::Result<Result<(), &'static str>> {
        let file = system::open_file(&staging.directory, &self.staged.name)?;

        // Another connection could have written far past the end, and hashing all of it would take too long.
        if file.metadata()?.len() != self.staged.size {
            return Ok(Err(OTHER_CONTENT));
        }

        let content = Counted { file, steps }.hash()?;
        if !entry.has_content_of(&Entry::file(content)) {
            return Ok(Err(OTHER_CONTENT));
        }

        // Otherwise, a power cut could leave the file with its full size but without some parts in the
        // middle, which only `yonder verify` would find.
        self.file.sync_data()?;
        Ok(Ok(()))
    }

    /// Closes the open file handle and returns the path and [`Staged`] entry.
    pub fn into_staged(self) -> (WirePath, Staged) {
        (self.path, self.staged)
    }
}

/// Writes a chunk to all of its offsets in `file`. Each write counts as a step because there can be a million
/// of them.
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
