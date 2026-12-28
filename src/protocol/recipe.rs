//! The list of the chunks that make up a large file, and the choice of some of them.

use serde::{Deserialize, Serialize};

use crate::sync::index::ContentId;

#[cfg(test)]
mod tests;

/// The most chunks that a recipe can have, and all recipes together that a server receives at the same time.
/// It limits the memory that a client can fill, and has room for a file of about 70 GiB.
pub const MAX_CHUNKS: usize = if cfg!(test) { 100 } else { 1024 * 1024 };

/// A part of a file, as [`split`](crate::sync::chunks::split) makes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Chunk {
    pub content: ContentId,
    /// In bytes.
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

/// Some of the chunks of a recipe, by their position in it. It has one bit for each chunk up to the last one
/// in the set, so it always fits into a frame.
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
        let byte = self.0.get(position / 8);
        byte.is_some_and(|byte| byte & (1 << (position % 8)) != 0)
    }

    /// Returns the number of bytes that the set takes up.
    pub fn size(&self) -> usize {
        self.0.len()
    }
}
