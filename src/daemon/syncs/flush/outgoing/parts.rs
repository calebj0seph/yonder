//! Sending a large file by recipe, transferring only the chunks the server does not have.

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
    sync::{chunks, index::Entry},
};

#[cfg(test)]
mod tests;

/// Maximum number of chunks sent in one recipe message, kept well below the maximum frame size.
const CHUNKS_PER_MESSAGE: usize = if cfg!(test) { 2 } else { 1000 };

/// Result of reading a file to build its recipe.
pub(super) enum Reading {
    Complete(Recipe),
    /// The file's content no longer matches what the scan saw.
    Changed,
    /// The file has more chunks than a recipe can hold.
    TooMany,
}

/// The chunks of a file as the scan saw it.
pub(super) struct Recipe {
    chunks: Vec<Chunk>,
}

impl Recipe {
    /// Splits the first `size` bytes of `file` into chunks and checks them against the scan's hash.
    ///
    /// Run this before announcing the file to the server, because reading can take a long time on a slow
    /// disk and the server reserves recipe room as soon as the file is announced. `is_wanted` is checked
    /// after each chunk to decide whether to continue.
    pub(super) fn read(
        put: &PlannedPut,
        file: &mut File,
        size: u64,
        is_wanted: impl Fn() -> bool,
    ) -> Result<Reading, Failure> {
        let mut hasher = blake3::Hasher::new();
        let mut chunks = Vec::new();
        for content in chunks::split(file.by_ref().take(size)) {
            let content = content?;

            if !is_wanted() {
                return Err(Interrupted::Closed.into());
            }
            if chunks.len() == MAX_CHUNKS {
                return Ok(Reading::TooMany);
            }

            hasher.update(&content);
            chunks.push(Chunk::of(&content));
        }

        if !put.has_hash(&hasher) {
            return Ok(Reading::Changed);
        }

        Ok(Reading::Complete(Self { chunks }))
    }
}

impl Sender {
    /// Sends a file's recipe and then the chunks the server asks for. Returns the sent entry, or `None` if
    /// rereading the requested chunks finds that the file changed or moved.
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

        let mut recipe_parts = chunks.chunks(CHUNKS_PER_MESSAGE);
        let last_part = recipe_parts.next_back().unwrap_or_default();
        for part in recipe_parts {
            if self.is_refused(number) {
                // The reply to `StartFile` already carries the failure reason.
                return Ok(Some(put.entry));
            }

            self.send_recipe(part, Step::FilePart)?;
        }

        self.send_recipe(last_part, Step::EndRecipe)?;
        let missing = self.missing.blocking_recv().ok_or(Interrupted::Closed)?;

        let has_all = self.send_chunks(number, put, file, chunks, &missing)?;

        if self.is_refused(number) {
            return Ok(Some(put.entry));
        }

        if !has_all {
            return Ok(None);
        }

        let entry = put.entry_with(&file.metadata()?);
        self.end_file(entry)?;
        Ok(Some(entry))
    }

    fn send_recipe(&mut self, chunks: &[Chunk], step: Step) -> Result<(), Interrupted> {
        let request = Request::AddToRecipe {
            key: self.key.clone(),
            chunks: chunks.to_vec(),
        };
        self.queue(request, step)
    }

    /// Reads the requested chunks again and sends them, stopping early if the server refuses the file.
    /// Returns `false` if a changed chunk or moved file is detected while sending.
    fn send_chunks(
        &mut self,
        number: u64,
        put: &PlannedPut,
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

            if self.is_refused(number) {
                return Ok(true);
            }

            if !missing.contains(position) {
                continue;
            }

            if part.len() + chunk.length as usize > MAX_CONTENT_LENGTH {
                if !self.send_data(put, file, &part)? {
                    return Ok(false);
                }
                part.clear();
            }

            let previous_length = part.len();
            file.seek(SeekFrom::Start(start))?;
            file.by_ref().take(length).read_to_end(&mut part)?;
            if Chunk::of(&part[previous_length..]) != *chunk {
                return Ok(false);
            }
        }

        Ok(part.is_empty() || self.send_data(put, file, &part)?)
    }
}
