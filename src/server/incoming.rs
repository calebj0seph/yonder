//! Receiving a large file, whose blocks come from the client or from the server's own version.
//!
//! The new file is written in the staging directory while the old file is only read, so whatever happens to
//! either file, the old file stays untouched until the new one is complete. Each block is hashed on its way
//! into the new file, so the finished file need not be read again.

use std::{fs::File, io, ops::Range, vec};

use super::{
    directory::Steps,
    staging::{MAX_UNFLUSHED, OTHER_CONTENT, Staged, Staging},
    system::{self, Status},
};
use crate::{
    sync::{
        blocks::{
            BlockHashes, CopiedBlocks, MIN_PARALLEL_SIZE, READ_LENGTH, block_length,
            map_with_buffers,
            tree::{BlockHash, combine},
        },
        index::Entry,
        path::WirePath,
        positional::{read_exact_at, write_all_at},
    },
    threads::ThreadTurn,
};

#[cfg(test)]
use crate::test_moments::{self, Moment};
#[cfg(test)]
use std::path::Path;

#[cfg(test)]
mod tests;

/// What to receive.
pub struct Announced {
    pub path: WirePath,
    pub size: u64,
    /// Length of all blocks except the last.
    pub block_length: u64,
    /// Blocks to copy from the server's version, in order. The client sends all others.
    pub copies: Vec<CopiedBlocks>,
}

/// A staged file that still lacks blocks from the client.
pub struct Incoming {
    pub path: WirePath,
    size: u64,
    block_length: u64,
    file: File,
    staged: Staged,

    /// Hashes of the blocks that the server copied.
    copied: Vec<(u64, BlockHash)>,
    /// Blocks that the client sent.
    sent: BlockHashes,

    /// Ranges of the file that the client still has to send after `current`.
    missing: vec::IntoIter<Range<u64>>,
    /// Rest of the range that the client is sending.
    current: Range<u64>,

    /// Whether the content has to be on disk before the file gets into its place.
    needs_flush: bool,
}

/// Why a file cannot be received.
pub enum NotStarted {
    /// The server's version does not have the blocks to copy, or cannot be read.
    OtherVersion,
    Failed(io::Error),
}

impl From<io::Error> for NotStarted {
    fn from(error: io::Error) -> Self {
        Self::Failed(error)
    }
}

impl Incoming {
    /// Creates the staged file with the copied blocks from `old`, the server's version of the file.
    pub fn start(
        announced: Announced,
        needs_flush: bool,
        old: Option<&File>,
        staging: &mut Staging,
        steps: &Steps,
    ) -> Result<Self, NotStarted> {
        let Announced {
            path,
            size,
            block_length: length,
            copies,
        } = announced;
        // No file can be longer, and the offsets computed below cannot overflow then.
        if i64::try_from(size).is_err() {
            let message = "the client announced a file that is too large for any file system";
            return Err(io::Error::other(message).into());
        }

        // Longer files have longer blocks, so that the number of blocks has a limit.
        if !length.is_power_of_two() || length < block_length(size) {
            return Err(io::Error::other("the client announced blocks of a wrong length").into());
        }

        let block_count = size.div_ceil(length);
        let missing: Vec<_> = find_missing(&copies, block_count)?
            .into_iter()
            .map(|blocks| blocks.start * length..size.min(blocks.end * length))
            .collect();

        let (file, staged) = staging.create(size)?;
        let mut incoming = Self {
            path,
            size,
            block_length: length,
            file,
            staged,
            copied: Vec::new(),
            sent: BlockHashes::new(size, length),
            missing: missing.into_iter(),
            current: 0..0,
            needs_flush,
        };

        if let Err(error) = incoming.copy(&copies, old, staging, steps) {
            let (_, staged) = incoming.into_staged();
            staging.discard(&staged);
            return Err(error);
        }
        Ok(incoming)
    }

    /// Copies blocks from `old` into the new file.
    fn copy(
        &mut self,
        copies: &[CopiedBlocks],
        old: Option<&File>,
        staging: &Staging,
        steps: &Steps,
    ) -> Result<(), NotStarted> {
        if copies.is_empty() {
            return Ok(());
        }
        let old = old.ok_or(NotStarted::OtherVersion)?;

        // Each thread copies one run at a time.
        let run_length = self.block_length.max(READ_LENGTH);
        let run_blocks = (run_length / self.block_length) as u32;
        let runs: Vec<_> = copies
            .iter()
            .flat_map(|copy| divide(copy, run_blocks, run_length))
            .collect();

        let length_of = |runs: &[CopiedBlocks]| -> u64 {
            let ranges = runs.iter().map(|run| self.range(run));
            ranges.map(|range| range.end - range.start).sum()
        };

        let is_parallel = length_of(&runs) >= MIN_PARALLEL_SIZE;
        let turn = is_parallel.then(ThreadTurn::take).flatten();
        let pool = turn.as_ref().map(|turn| &turn.pool);

        let mut copied = Vec::new();
        let mut unflushed = 0;
        for runs in runs.chunks((MAX_UNFLUSHED / run_length).max(1) as usize) {
            #[cfg(test)]
            test_moments::reach(Path::new(&staging.id), Moment::Between);

            let length = length_of(runs);
            staging.check_room(length)?;
            if self.needs_flush && unflushed + length > MAX_UNFLUSHED {
                self.file.sync_data()?;
                unflushed = 0;
            }
            unflushed += length;

            let copy_run = |run, buffer: &mut [u8]| self.copy_run(&run, old, buffer, steps);
            let hashes = map_with_buffers(pool, runs.to_vec(), READ_LENGTH as usize, copy_run)?;
            copied.extend(hashes.into_iter().flatten());
        }

        self.copied = copied;
        Ok(())
    }

    /// Returns where the blocks are in the new file.
    fn range(&self, blocks: &CopiedBlocks) -> Range<u64> {
        let start = u64::from(blocks.first) * self.block_length;
        let end = start + u64::from(blocks.count) * self.block_length;
        start..end.min(self.size)
    }

    /// Copies consecutive blocks and returns their numbers and hashes.
    fn copy_run(
        &self,
        run: &CopiedBlocks,
        old: &File,
        buffer: &mut [u8],
        steps: &Steps,
    ) -> Result<Vec<(u64, BlockHash)>, NotStarted> {
        let Range { start, end } = self.range(run);

        let mut hashes = BlockHashes::new(self.size, self.block_length);
        for offset in (start..end).step_by(READ_LENGTH as usize) {
            steps.add();
            let content = &mut buffer[..(end - offset).min(READ_LENGTH) as usize];
            read_exact_at(old, content, run.from + (offset - start))
                .map_err(|_| NotStarted::OtherVersion)?;
            write_all_at(&self.file, content, offset)?;
            hashes.add(content, offset);
        }
        Ok(hashes.finished)
    }

    /// Writes the next content that the client sent into the missing blocks.
    pub fn add(&mut self, mut content: &[u8], staging: &Staging, steps: &Steps) -> io::Result<()> {
        while !content.is_empty() {
            if self.current.is_empty() {
                self.current = self.missing.next().ok_or_else(|| {
                    io::Error::other("the client sent more data than the missing blocks require")
                })?;
            }

            let offset = self.current.start;
            let length = (self.current.end - offset).min(content.len() as u64);
            let part = content
                .split_off(..length as usize)
                .expect("the part is not longer than the content");

            steps.add();
            staging.check_room(length)?;
            write_all_at(&self.file, part, offset)?;
            self.sent.add(part, offset);

            self.current.start += length;
            if self.needs_flush && offset / MAX_UNFLUSHED != self.current.start / MAX_UNFLUSHED {
                self.file.sync_data()?;
            }
        }
        Ok(())
    }

    /// Verifies that the file is complete and has the content of `entry`. Flushes it to disk if that was
    /// announced, and then returns its status.
    pub fn check(&self, entry: &Entry) -> io::Result<Result<Option<Status>, &'static str>> {
        let mut hashes = [&*self.copied, &self.sent.finished].concat();
        // The blocks that arrived would combine to a hash as well.
        if hashes.len() as u64 != self.size.div_ceil(self.block_length) {
            return Ok(Err("the client did not send the complete file"));
        }

        hashes.sort_unstable_by_key(|(number, _)| *number);
        let hashes: Vec<_> = hashes.into_iter().map(|(_, hash)| hash).collect();
        if !entry.has_content_of(&Entry::file(combine(&hashes))) {
            return Ok(Err(OTHER_CONTENT));
        }

        if !self.needs_flush {
            return Ok(Ok(None));
        }

        // Otherwise, a power cut could leave the file with its full size but without some parts in the
        // middle, which only `yonder verify` would find.
        let status = system::status_of_open(&self.file)?;
        self.file.sync_data()?;
        Ok(Ok(Some(status)))
    }

    /// Closes the open file handle and returns the path and [`Staged`] entry.
    pub fn into_staged(self) -> (WirePath, Staged) {
        (self.path, self.staged)
    }
}

/// Returns the blocks that `copies` leave out of a file with `block_count` blocks. A client can send
/// anything, so this fails if the copies are not in order or do not fit into the file.
fn find_missing(copies: &[CopiedBlocks], block_count: u64) -> io::Result<Vec<Range<u64>>> {
    let mut missing = Vec::new();
    let mut next = 0;
    for copy in copies {
        let first = u64::from(copy.first);
        let end = first + u64::from(copy.count);
        if first < next || copy.count == 0 || end > block_count {
            let message = "the client sent blocks to copy that do not fit the file";
            return Err(io::Error::other(message));
        }

        if first > next {
            missing.push(next..first);
        }
        next = end;
    }

    if next < block_count {
        missing.push(next..block_count);
    }
    Ok(missing)
}

/// Divides `copy` into runs of at most `run_blocks` blocks, which are `run_length` bytes long.
fn divide(
    copy: &CopiedBlocks,
    run_blocks: u32,
    run_length: u64,
) -> impl Iterator<Item = CopiedBlocks> {
    let CopiedBlocks { first, count, from } = *copy;
    let starts = (0..count).step_by(run_blocks as usize);
    starts.zip(0..).map(move |(start, number)| CopiedBlocks {
        first: first + start,
        count: run_blocks.min(count - start),
        // An offset beyond the end of any file fails when we read there.
        from: from.saturating_add(number * run_length),
    })
}
