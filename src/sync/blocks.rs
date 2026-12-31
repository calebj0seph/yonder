//! Comparing two versions of a large file by their blocks.
//!
//! A [`BlockList`] describes one version. With the list of the version that a server has, the client can tell
//! which blocks the server can copy from there, and sends only the others. A list is only a hint, because the
//! server checks the hash of the whole file at the end.
//!
//! The client gets the list of the server's version from an earlier read or with `ListBlocks`. It names the
//! blocks to copy in `StartFile`, sends the others as `FileData`, and ends the file with `EndFile`.
//! `PlaceFiles` then moves all finished files into place.

use std::{fs::File, io, iter, ops::Range, sync::Mutex};

use rayon::ThreadPool;
use serde::{Deserialize, Serialize};

use super::{index::ContentId, positional::read_exact_at};
use crate::threads::{MIN_PARALLEL, ThreadTurn, map_all};
use checksum::Checksum;
use tree::{BlockHash, BlockHasher};

pub use search::find_copied_blocks;

mod checksum;
pub mod recent;
mod search;
#[cfg(test)]
pub mod tests;
pub mod tree;

/// Smallest file whose versions we compare. Asking a server about its version takes a round trip, in which a
/// smaller file often finishes arriving anyway.
pub const MIN_COMPARED: u64 = if cfg!(test) { 96 * 1024 } else { 1024 * 1024 };

/// Smallest file that is worth reading with several threads, in bytes.
pub const MIN_PARALLEL_SIZE: u64 = MIN_PARALLEL as u64 * READ_LENGTH;

const MIN_BLOCK_LENGTH: u64 = 8 * 1024;

/// Maximum number of blocks in a file, so that a list fits into one frame.
pub const MAX_BLOCKS: u64 = 16 * 1024;

/// Bytes that a thread reads at once.
pub const READ_LENGTH: u64 = 256 * 1024;

/// Returns the length of all blocks except the last in a file of `size` bytes. It is always a power of two.
pub fn block_length(size: u64) -> u64 {
    let needed = size.div_ceil(MAX_BLOCKS).next_power_of_two();
    needed.max(MIN_BLOCK_LENGTH)
}

/// The blocks of one version of a file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockList {
    /// Size of the file.
    size: u64,
    block_length: u64,
    blocks: Vec<Block>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Block {
    checksum: u32,
    /// Start of the [`BlockHash`].
    hash: [u8; 16],
}

/// Consecutive blocks of a new version whose content an old version has too.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopiedBlocks {
    /// Number of the first block in the new version.
    pub first: u32,
    pub count: u32,
    /// Offset of the content in the old version.
    pub from: u64,
}

/// Returns the ranges of a file of `size` bytes that `copies` leave out, or `None` if the copies are not in
/// order or do not fit into the file.
pub fn missing_ranges(
    copies: &[CopiedBlocks],
    size: u64,
    block_length: u64,
) -> Option<Vec<Range<u64>>> {
    let block_count = size.div_ceil(block_length);
    let offset = |block: u64| size.min(block * block_length);

    let mut missing = Vec::new();
    let mut next = 0;
    for copy in copies {
        let first = u64::from(copy.first);
        let end = first + u64::from(copy.count);
        if first < next || copy.count == 0 || end > block_count {
            return None;
        }

        if first > next {
            missing.push(offset(next)..offset(first));
        }
        next = end;
    }

    if next < block_count {
        missing.push(offset(next)..size);
    }
    Some(missing)
}

impl BlockList {
    /// Reads the first `size` bytes of `file` and returns their hash and blocks. Calls `on_read` before each
    /// read, and fails if that call does. Returns [`UnexpectedEof`](io::ErrorKind::UnexpectedEof) if the file
    /// is shorter.
    ///
    /// `block_length` is the result of [`block_length`](fn@block_length) for a file of at least this size.
    pub fn read(
        file: &File,
        size: u64,
        block_length: u64,
        pool: Option<&ThreadPool>,
        on_read: impl Fn() -> io::Result<()> + Sync,
    ) -> io::Result<(ContentId, Self)> {
        let run_length = block_length.max(READ_LENGTH);
        let starts = (0..size).step_by(run_length as usize).collect();
        let read_run = |start: u64, buffer: &mut [u8]| -> io::Result<_> {
            let end = size.min(start + run_length);

            let mut hashes = BlockHashes::new(size, block_length);
            let mut checksums: Vec<Checksum> = Vec::new();
            for offset in (start..end).step_by(READ_LENGTH as usize) {
                on_read()?;
                let content = &mut buffer[..(end - offset).min(READ_LENGTH) as usize];
                read_exact_at(file, content, offset)?;
                hashes.add(content, offset);

                if offset % block_length == 0 {
                    let blocks = content.chunks(block_length as usize);
                    checksums.extend(blocks.map(Checksum::of));
                } else if let Some(checksum) = checksums.last_mut() {
                    // The block is longer than one read.
                    checksum.extend(content);
                }
            }

            let hashes = hashes.finished.into_iter().map(|(_, hash)| hash);
            Ok(hashes.zip(checksums).collect::<Vec<_>>())
        };
        let blocks = map_with_buffers(pool, starts, READ_LENGTH as usize, read_run)?.concat();

        let hashes: Vec<_> = blocks.iter().map(|(hash, _)| *hash).collect();
        let list = Self {
            size,
            block_length,
            blocks: blocks
                .iter()
                .map(|(hash, checksum)| Block::new(hash, *checksum))
                .collect(),
        };
        Ok((tree::combine(&hashes), list))
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn block_length(&self) -> u64 {
        self.block_length
    }

    /// Returns whether the block with this number has this hash.
    pub fn has(&self, number: u64, hash: &BlockHash) -> bool {
        let block = self.blocks.get(number as usize);
        block.is_some_and(|block| block.hash == short(hash))
    }

    /// Returns whether the numbers fit together, which a list from a server might not.
    pub fn is_valid(&self) -> bool {
        self.block_length.is_power_of_two()
            && self.block_length >= block_length(self.size)
            && self.blocks.len() as u64 == self.size.div_ceil(self.block_length)
    }

    /// Returns the memory that the list takes up, in bytes.
    pub fn memory(&self) -> usize {
        size_of::<Self>() + self.blocks.capacity() * size_of::<Block>()
    }
}

impl Block {
    fn new(hash: &BlockHash, checksum: Checksum) -> Self {
        Self {
            checksum: checksum.value(),
            hash: short(hash),
        }
    }
}

/// Takes the turn to use several threads if that is worth it for a file of `size` bytes.
pub fn turn_for(size: u64) -> Option<ThreadTurn> {
    (size >= MIN_PARALLEL_SIZE).then(ThreadTurn::take).flatten()
}

/// Calls `work` with each of `items` like [`map_all`], and lends it a buffer of `length` bytes with arbitrary
/// content. Returns an error of one of the calls if there is any.
pub fn map_with_buffers<T: Send, R: Send, E: Send>(
    pool: Option<&ThreadPool>,
    items: Vec<T>,
    length: usize,
    work: impl Fn(T, &mut [u8]) -> Result<R, E> + Sync,
) -> Result<Vec<R>, E> {
    let thread_count = pool.map_or(1, ThreadPool::current_num_threads);
    let buffers: Vec<_> = iter::repeat_with(|| Mutex::new(vec![0; length]))
        .take(thread_count)
        .collect();
    map_all(pool, items, |item, thread| {
        work(item, &mut buffers[thread].lock().unwrap())
    })
}

fn short(hash: &BlockHash) -> [u8; 16] {
    *hash.0.first_chunk().expect("the hash is longer")
}

/// Hashes consecutive blocks of a file whose content arrives in parts.
pub struct BlockHashes {
    file_size: u64,
    block_length: u64,
    /// Number and hash of each complete block.
    pub finished: Vec<(u64, BlockHash)>,
    /// The block whose content has arrived only in part.
    current: Option<BlockHasher>,
}

impl BlockHashes {
    pub fn new(file_size: u64, block_length: u64) -> Self {
        Self {
            file_size,
            block_length,
            finished: Vec::new(),
            current: None,
        }
    }

    /// Adds content that continues the current block, or starts one.
    pub fn add(&mut self, mut content: &[u8], mut offset: u64) {
        while !content.is_empty() {
            let number = offset / self.block_length;
            let block_end = self.file_size.min((number + 1) * self.block_length);
            let length = (block_end - offset).min(content.len() as u64);
            let (part, rest) = content.split_at(length as usize);

            let block = self
                .current
                .get_or_insert_with(|| BlockHasher::new(offset, self.file_size));
            block.update(part);

            (content, offset) = (rest, offset + length);
            if offset == block_end {
                self.finished.push((number, block.finish()));
                self.current = None;
            }
        }
    }
}
