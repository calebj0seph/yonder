//! Sending only the chunks of a changed file that the server does not have.

use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
};

use super::{Failure, Interrupted, PlannedPut, Sender, Step};
use crate::{
    protocol::{
        content::MAX_CONTENT_LENGTH,
        message::{Request, Transfer},
        recipe::{Chunk, ChunkSet, MAX_CHUNKS},
    },
    sync::{
        chunks,
        index::{ContentId, Entry},
        source::Stat,
    },
};

#[cfg(test)]
mod tests;

/// The number of chunks that one message with a part of a recipe has. It keeps the message far below the
/// largest frame.
const CHUNKS_PER_MESSAGE: usize = if cfg!(test) { 2 } else { 1000 };

/// What reading a file for its recipe gave.
pub(super) enum Reading {
    Complete(Recipe),
    /// The file changed meanwhile.
    Changed,
    /// The file has more chunks than a recipe can have.
    TooMany,
}

/// The chunks of one version of a file.
pub(super) struct Recipe {
    chunks: Vec<Chunk>,
    entry: Entry,
}

impl Recipe {
    /// Reads the whole file, which can take long on a slow disk. Do it before the server hears of the file,
    /// because the server then keeps room for the recipe. `is_wanted` says between two chunks whether to go
    /// on.
    pub(super) fn read(
        file: &mut File,
        before: Stat,
        is_wanted: impl Fn() -> bool,
    ) -> Result<Reading, Failure> {
        let mut hasher = blake3::Hasher::new();
        let mut chunks = Vec::new();
        let mut length = 0;
        for content in chunks::split(file.by_ref().take(before.size)) {
            let content = content?;
            if !is_wanted() {
                return Err(Interrupted::Closed.into());
            }
            if chunks.len() == MAX_CHUNKS {
                return Ok(Reading::TooMany);
            }
            hasher.update(&content);
            length += content.len() as u64;
            chunks.push(Chunk::of(&content));
        }
        if length != before.size || Stat::of(&file.metadata()?)? != before {
            return Ok(Reading::Changed);
        }
        let entry = Entry::file(ContentId(hasher.finalize().into()));
        Ok(Reading::Complete(Self { chunks, entry }))
    }
}

impl Sender {
    /// Sends the recipe of a file, and then the chunks that the server says it needs. Returns the entry that
    /// was sent, or `None` when the file has changed since its recipe was read.
    pub(super) fn send_parts(
        &mut self,
        put: &PlannedPut,
        file: &mut File,
        size: u64,
        recipe: &Recipe,
    ) -> Result<Option<Entry>, Failure> {
        let chunks = &recipe.chunks;
        let transfer = Transfer::Missing {
            chunk_count: chunks.len() as u32,
        };
        let number = self.start_file(put, size, transfer)?;
        let last_start = (chunks.len() - 1) / CHUNKS_PER_MESSAGE * CHUNKS_PER_MESSAGE;
        let (first, last) = chunks.split_at(last_start);
        for part in first.chunks(CHUNKS_PER_MESSAGE) {
            if self.is_refused(number) {
                // The answer to the start of the file has the reason.
                return Ok(Some(put.entry));
            }
            self.send_recipe(part, Step::FilePart)?;
        }
        self.send_recipe(last, Step::EndRecipe)?;
        let missing = self.missing.blocking_recv().ok_or(Interrupted::Closed)?;
        if self.is_refused(number) {
            return Ok(Some(put.entry));
        }
        if !self.send_chunks(file, chunks, &missing)? {
            return Ok(None);
        }
        self.end_file(number, recipe.entry)?;
        Ok(Some(recipe.entry))
    }

    fn send_recipe(&mut self, chunks: &[Chunk], step: Step) -> Result<(), Interrupted> {
        let request = Request::AddToRecipe {
            key: self.key.clone(),
            chunks: chunks.to_vec(),
        };
        self.queue(request, step)
    }

    /// Reads the chunks again and sends them. Returns whether the file still has all of them.
    fn send_chunks(
        &mut self,
        file: &mut File,
        chunks: &[Chunk],
        missing: &ChunkSet,
    ) -> Result<bool, Failure> {
        let mut part = Vec::new();
        let mut offset = 0;
        for (position, chunk) in chunks.iter().enumerate() {
            let start = offset;
            let length = u64::from(chunk.length);
            offset += length;
            if !missing.contains(position) {
                continue;
            }
            if part.len() + chunk.length as usize > MAX_CONTENT_LENGTH {
                self.send_data(&part)?;
                part.clear();
            }
            let part_length = part.len();
            file.seek(SeekFrom::Start(start))?;
            file.by_ref().take(length).read_to_end(&mut part)?;
            if Chunk::of(&part[part_length..]) != *chunk {
                return Ok(false);
            }
        }
        if !part.is_empty() {
            self.send_data(&part)?;
        }
        Ok(true)
    }
}
