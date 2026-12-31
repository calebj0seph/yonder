//! BLAKE3 hashes of the blocks of a file, which combine to the hash of the whole file.
//!
//! BLAKE3 hashes a file as a binary tree, and each block is a subtree of it. Only this module uses the
//! `hazmat` functions that give access to subtrees, because a wrong offset or order produces a hash that
//! matches nothing.

use blake3::{
    Hasher,
    hazmat::{HasherExt, Mode, left_subtree_len, merge_subtrees_non_root, merge_subtrees_root},
};

use crate::sync::index::ContentId;

#[cfg(test)]
mod tests;

/// Hash of one block at its position in a file. The same content has another hash at another position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockHash(pub [u8; 32]);

/// Hashes the content of one block, which can arrive in parts.
pub struct BlockHasher {
    hasher: Hasher,
    file_size: u64,
}

impl BlockHasher {
    /// Starts the block at `offset`, which must be a multiple of the block length. Every block of a file
    /// except the last must have the same length, a power of two of at least 1 KiB.
    pub fn new(offset: u64, file_size: u64) -> Self {
        let mut hasher = Hasher::new();
        hasher.set_input_offset(offset);
        Self { hasher, file_size }
    }

    pub fn update(&mut self, content: &[u8]) {
        self.hasher.update(content);
    }

    pub fn finish(&self) -> BlockHash {
        // BLAKE3 hashes the root of a tree differently, and the only block of a file is its root.
        BlockHash(if self.hasher.count() == self.file_size {
            self.hasher.finalize().into()
        } else {
            self.hasher.finalize_non_root()
        })
    }
}

impl BlockHash {
    /// Hashes a complete block. See [`BlockHasher::new`] for the requirements.
    pub fn of(content: &[u8], offset: u64, file_size: u64) -> Self {
        let mut hasher = BlockHasher::new(offset, file_size);
        hasher.update(content);
        hasher.finish()
    }
}

/// Returns the hash of the file that consists of `blocks`.
pub fn combine(blocks: &[BlockHash]) -> ContentId {
    match blocks {
        [] => ContentId::of(b""),
        [only] => ContentId(only.0),
        _ => {
            let [left, right] = halves(blocks).map(merge);
            ContentId(merge_subtrees_root(&left, &right, Mode::Hash).into())
        }
    }
}

fn merge(blocks: &[BlockHash]) -> [u8; 32] {
    if let [only] = blocks {
        return only.0;
    }

    let [left, right] = halves(blocks).map(merge);
    merge_subtrees_non_root(&left, &right, Mode::Hash)
}

/// Divides at least two blocks into the two subtrees below their common node.
fn halves(blocks: &[BlockHash]) -> [&[BlockHash]; 2] {
    // The rule is the same for blocks as for the 1 KiB chunks of BLAKE3, whose length the function expects.
    const CHUNK_LENGTH: u64 = blake3::CHUNK_LEN as u64;
    let left = left_subtree_len(blocks.len() as u64 * CHUNK_LENGTH) / CHUNK_LENGTH;
    blocks.split_at(left as usize).into()
}
