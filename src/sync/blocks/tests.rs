use std::{
    io::Write,
    sync::atomic::{AtomicUsize, Ordering},
};

use super::*;
use crate::threads::start_threads;

/// Returns deterministic pseudo-random bytes for `seed`.
pub fn noise(seed: u64, length: usize) -> Vec<u8> {
    let mut noise = vec![0; length];
    let mut hasher = blake3::Hasher::new();
    hasher.update(&seed.to_le_bytes());
    hasher.finalize_xof().fill(&mut noise);
    noise
}

pub fn file_with(content: &[u8]) -> File {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(content).unwrap();
    file
}

/// Returns the list of a file that holds `content`, with blocks of at least `block_length`.
pub fn list_of(content: &[u8], block_length: u64) -> BlockList {
    let size = content.len() as u64;
    BlockList::read(&file_with(content), size, block_length, None, || Ok(()))
        .unwrap()
        .1
}

impl BlockList {
    /// Removes the last block, which makes the list invalid.
    pub fn cut(&mut self) {
        self.blocks.pop();
    }
}

#[test]
fn block_lengths_keep_a_list_short() {
    const KIB: u64 = 1024;
    const GIB: u64 = 1024 * 1024 * KIB;
    let expected = [
        (0, 8 * KIB),
        (128 * 1024 * KIB, 8 * KIB),
        (128 * 1024 * KIB + 1, 16 * KIB),
        (GIB, 64 * KIB),
        (GIB + 1, 128 * KIB),
        (1024 * GIB, 64 * 1024 * KIB),
    ];
    for (size, length) in expected {
        assert_eq!(block_length(size), length, "{size}");
        assert!(size.div_ceil(length) <= MAX_BLOCKS);
    }
}

#[test]
fn the_longest_list_fits_into_a_frame() {
    let block = Block {
        checksum: u32::MAX,
        hash: [u8::MAX; 16],
    };
    let list = BlockList {
        size: u64::MAX,
        block_length: 1 << 63,
        blocks: vec![block; MAX_BLOCKS as usize],
    };
    let encoded = postcard::to_stdvec(&list).unwrap();
    assert!(encoded.len() < crate::protocol::frame::MAX_FRAME_LENGTH / 2);
}

mod reading {
    use super::*;

    #[test]
    fn gives_the_hash_and_the_blocks_of_the_file() {
        let threads = start_threads();
        for size in [0, 1, 8191, 8192, 8193, 262_144, 262_145, 1_000_000] {
            let content = noise(1, size);
            let file = file_with(&content);
            // The longer blocks need several reads.
            for block_length in [8192, 524_288] {
                let expected: Vec<_> = content
                    .chunks(block_length)
                    .zip((0..).step_by(block_length))
                    .map(|(block, offset)| {
                        Block::new(
                            &BlockHash::of(block, offset, size as u64),
                            Checksum::of(block),
                        )
                    })
                    .collect();

                for pool in [None, threads.as_ref()] {
                    let read =
                        BlockList::read(&file, size as u64, block_length as u64, pool, || Ok(()));
                    let (content_id, list) = read.unwrap();
                    assert_eq!(content_id, ContentId::of(&content));
                    assert_eq!(list.blocks, expected);
                    assert!(list.is_valid());
                }
            }
        }
    }

    /// Another program can append to a log while we read it.
    #[test]
    fn ignores_what_comes_after_the_size() {
        let content = noise(1, 100_000);
        let read = BlockList::read(&file_with(&content), 50_000, 8192, None, || Ok(()));
        assert_eq!(read.unwrap().0, ContentId::of(&content[..50_000]));
    }

    #[test]
    fn fails_when_the_file_is_shorter() {
        let read = BlockList::read(&file_with(&[1; 100]), 101, 8192, None, || Ok(()));
        assert_eq!(read.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn stops_when_asked() {
        let read_count = AtomicUsize::new(0);
        let on_read = || {
            if read_count.fetch_add(1, Ordering::Relaxed) == 1 {
                return Err(io::ErrorKind::Interrupted.into());
            }
            Ok(())
        };
        let file = file_with(&noise(1, 1_000_000));
        let read = BlockList::read(&file, 1_000_000, 8192, None, on_read);
        assert_eq!(read.unwrap_err().kind(), io::ErrorKind::Interrupted);
        assert_eq!(read_count.into_inner(), 2);
    }
}

/// A server chooses the list that it sends.
#[test]
fn a_list_whose_numbers_do_not_fit_is_invalid() {
    let list = list_of(&noise(1, 100_000), 8192);
    let changes: [fn(&mut BlockList); 6] = [
        |list| list.block_length = 0,
        |list| list.block_length = 4096,
        |list| list.block_length = 12_288,
        |list| list.blocks.truncate(12),
        |list| list.blocks.push(list.blocks[0]),
        |list| list.size = u64::MAX,
    ];
    for change in changes {
        let mut changed = list.clone();
        change(&mut changed);
        assert!(!changed.is_valid(), "{changed:?}");
    }

    let too_long = BlockList {
        size: (MAX_BLOCKS + 1) * 8192,
        block_length: 8192,
        blocks: vec![list.blocks[0]; MAX_BLOCKS as usize + 1],
    };
    assert!(!too_long.is_valid());
}
