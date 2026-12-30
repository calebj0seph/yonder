//! Chunk recipes for large files and bitsets of missing chunks.

use serde::{Deserialize, Serialize};

use crate::sync::index::ContentId;

#[cfg(test)]
mod tests;

/// Maximum number of chunks in a single recipe, and across all recipes a server holds concurrently. This
/// bounds server memory usage and covers a file of roughly 70 GiB.
pub const MAX_CHUNKS: usize = if cfg!(test) { 100 } else { 1024 * 1024 };

/// Single chunk of a file as produced by [`split`](crate::sync::chunks::split).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Chunk {
    pub content: ContentId,
    /// Chunk length in bytes.
    pub length: u32,
}

impl Chunk {
    pub fn of(content: &[u8]) -> Self {
        Self {
            content: ContentId::of(content),
            length: content.len() as u32,
        }
    }
}

/// Bitset of chunk indices within a recipe. Stores one bit per chunk up to the highest set index, so a set
/// for up to [`MAX_CHUNKS`] chunks always fits in one frame.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkSet(Vec<u8>);

impl ChunkSet {
    pub fn insert(&mut self, position: usize) {
        let byte = position / 8;
        if self.0.len() <= byte {
            self.0.resize(byte + 1, 0);
        }
        self.0[byte] |= 1 << (position % 8);
    }

    pub fn contains(&self, position: usize) -> bool {
        self.0
            .get(position / 8)
            .is_some_and(|byte| byte & (1 << (position % 8)) != 0)
    }

    /// Returns the encoded byte length of the bitset.
    pub fn size(&self) -> usize {
        self.0.len()
    }
}
