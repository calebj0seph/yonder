//! Finding the blocks of an old version in a new one, like `rsync`.
//!
//! Blocks that stayed in place have equal hashes in both lists. Elsewhere, a window moves through the new
//! version byte by byte. Where its [`Checksum`] is that of an old block, the hash decides whether the content
//! is the same. This also finds what several insertions and deletions have moved.

use std::{collections::HashMap, fs::File, io, ops::Range};

use rayon::ThreadPool;

use super::{
    BlockList, CopiedBlocks, checksum::Checksum, map_with_buffers, missing_ranges, read_exact_at,
    tree::BlockHash,
};

#[cfg(test)]
mod tests;

/// Returns the number of offsets at which a thread looks for old blocks before it takes the next ones. It
/// holds that much content and one block in memory.
fn segment_length(block_length: u64) -> u64 {
    (1024 * 1024).max(4 * block_length)
}

/// Longest blocks that we search for, because longer ones would take too much memory. This is the block
/// length of a 16 GiB file.
const MAX_SEARCHED_LENGTH: u64 = 1024 * 1024;

/// Content that both versions have, at an offset of its own in each.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Shared {
    to: u64,
    from: u64,
    length: u64,
}

/// Returns the blocks of `file` that the old version has too, in order. `file` starts with the version of the
/// list `new`. Both lists have the same block length.
///
/// Calls `on_read` before each read, and fails if that call does.
pub fn find_copied_blocks(
    file: &File,
    new: &BlockList,
    old: &BlockList,
    pool: Option<&ThreadPool>,
    on_read: impl Fn() -> io::Result<()> + Sync,
) -> io::Result<Vec<CopiedBlocks>> {
    assert_eq!(
        new.block_length, old.block_length,
        "the hashes would never match"
    );

    let mut shared = compare_in_place(new, old);
    let lookup = Lookup::new(old);
    if new.block_length <= MAX_SEARCHED_LENGTH && !lookup.numbers.is_empty() {
        let in_place = whole_blocks(&join(&shared), new);
        let gaps =
            missing_ranges(&in_place, new.size, new.block_length).expect("the blocks are in order");

        let segment_length = segment_length(new.block_length);
        let segments: Vec<_> = gaps
            .iter()
            .flat_map(|gap| {
                let starts = gap.clone().step_by(segment_length as usize);
                starts
                    .map(|start| start..gap.end.min(start + segment_length + new.block_length - 1))
            })
            .collect();

        let buffer_length = segments
            .iter()
            .map(|segment| segment.end - segment.start)
            .max();
        let search_segment = |segment: Range<u64>, buffer: &mut [u8]| -> io::Result<_> {
            on_read()?;
            let content = &mut buffer[..(segment.end - segment.start) as usize];
            read_exact_at(file, content, segment.start)?;

            let found = lookup.search(content, |number, content| {
                let number = u64::from(number);
                let hash = BlockHash::of(content, number * old.block_length, old.size);
                old.has(number, &hash)
            });
            let shared = found.into_iter().map(|(offset, number)| Shared {
                to: segment.start + offset as u64,
                from: u64::from(number) * old.block_length,
                length: old.block_length,
            });
            Ok(shared.collect::<Vec<_>>())
        };
        let buffer_length = buffer_length.unwrap_or_default() as usize;
        let found = map_with_buffers(pool, segments, buffer_length, search_segment)?;
        shared.extend(found.into_iter().flatten());
        shared.sort_unstable_by_key(|shared| shared.to);
    }

    Ok(whole_blocks(&join(&shared), new))
}

/// Returns the blocks that are the same in both versions.
fn compare_in_place(new: &BlockList, old: &BlockList) -> Vec<Shared> {
    let starts = (0..).step_by(new.block_length as usize);
    let blocks = new.blocks.iter().zip(&old.blocks).zip(starts);
    let same = blocks.filter(|((new, old), _)| new.hash == old.hash);
    let shared = same.map(|(_, start)| Shared {
        to: start,
        from: start,
        length: new.block_length.min(new.size - start),
    });
    shared.collect()
}

/// The blocks of the old version by their checksum.
struct Lookup {
    block_length: usize,
    /// The first block with each checksum. The last block of a file is missing if it is shorter than the
    /// others.
    numbers: HashMap<u32, u32>,
    checksums: Vec<u32>,
    /// One bit for each value of the upper bits of a checksum, because most checksums belong to no block.
    filter: Vec<u64>,
}

impl Lookup {
    const FILTER_BITS: u32 = 22;

    fn new(old: &BlockList) -> Self {
        let full_count = (old.size / old.block_length) as usize;
        let checksums: Vec<_> = old.blocks[..full_count]
            .iter()
            .map(|block| block.checksum)
            .collect();

        let mut numbers = HashMap::with_capacity(full_count);
        let mut filter = vec![0; 1 << (Self::FILTER_BITS - 6)];
        for (number, checksum) in checksums.iter().enumerate() {
            numbers.entry(*checksum).or_insert(number as u32);
            let (word, bit) = Self::filter_place(*checksum);
            filter[word] |= bit;
        }

        Self {
            block_length: old.block_length as usize,
            numbers,
            checksums,
            filter,
        }
    }

    /// Returns the word of the filter for this checksum, and the bit in it.
    fn filter_place(checksum: u32) -> (usize, u64) {
        let place = checksum >> (32 - Self::FILTER_BITS);
        ((place / 64) as usize, 1 << (place % 64))
    }

    /// Returns the offsets in `content` where an old block is, with the number of that block. `is_block`
    /// compares the content with the block of this number by the hash.
    ///
    /// Many blocks with the checksum of other content, by chance or from a malicious server, would make us
    /// hash a block at every offset. So the search ends when the blocks hashed in vain are longer than
    /// `content`.
    fn search(
        &self,
        content: &[u8],
        mut is_block: impl FnMut(u32, &[u8]) -> bool,
    ) -> Vec<(usize, u32)> {
        let mut found = Vec::new();
        let mut hashed_in_vain = 0;
        // After a match, the content usually continues with the next old block.
        let mut expected = u32::MAX;

        let mut start = 0;
        while let Some(window) = content.get(start..start + self.block_length) {
            let mut checksum = Checksum::of(window);
            loop {
                let window = &content[start..start + self.block_length];
                if let Some(number) = self.find(checksum.value(), expected) {
                    if is_block(number, window) {
                        found.push((start, number));
                        expected = number + 1;
                        start += self.block_length;
                        break;
                    }

                    hashed_in_vain += self.block_length;
                    if hashed_in_vain > content.len() {
                        return found;
                    }
                }

                let Some(next) = content.get(start + self.block_length) else {
                    return found;
                };
                checksum.roll(content[start], *next, self.block_length as u32);
                start += 1;
            }
        }

        found
    }

    /// Returns the number of an old block with this checksum, preferably `expected`.
    fn find(&self, checksum: u32, expected: u32) -> Option<u32> {
        let (word, bit) = Self::filter_place(checksum);
        if self.filter[word] & bit == 0 {
            return None;
        }

        if self.checksums.get(expected as usize) == Some(&checksum) {
            return Some(expected);
        }
        self.numbers.get(&checksum).copied()
    }
}

/// Joins ranges that continue each other in both versions.
fn join(shared: &[Shared]) -> Vec<Shared> {
    let mut joined: Vec<Shared> = Vec::new();
    for one in shared {
        match joined.last_mut() {
            Some(last)
                if one.to == last.to + last.length && one.from == last.from + last.length =>
            {
                last.length += one.length;
            }
            _ => joined.push(*one),
        }
    }
    joined
}

/// Returns the blocks of the new version that lie completely in one of the `shared` ranges.
///
/// The last match in one segment can overlap the first in the next, but always by less than a block.
fn whole_blocks(shared: &[Shared], new: &BlockList) -> Vec<CopiedBlocks> {
    let length = new.block_length;
    let copies = shared.iter().filter_map(|shared| {
        let first = shared.to.div_ceil(length);
        let end = shared.to + shared.length;
        let end_block = if end == new.size {
            new.size.div_ceil(length)
        } else {
            end / length
        };

        let count = end_block.checked_sub(first).filter(|count| *count > 0)?;
        Some(CopiedBlocks {
            first: first as u32,
            count: count as u32,
            from: shared.from + (first * length - shared.to),
        })
    });
    copies.collect()
}
