//! Compressed file contents sent over the protocol.

use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// Maximum uncompressed content size in a single message, in bytes.
pub const MAX_CONTENT_LENGTH: usize = 512 * 1024;

const LEVEL: i32 = 3;

/// File content compressed as a single `zstd` frame.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Compressed {
    /// Uncompressed length in bytes, as declared by the sender.
    length: u32,

    // `serde` alone reads and writes a `Vec<u8>` byte by byte.
    #[serde(with = "serde_bytes")]
    data: Vec<u8>,
}

/// Reason compressed content could not be decompressed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ContentError {
    #[error("a message contains more than {} KiB of content", MAX_CONTENT_LENGTH / 1024)]
    TooLong,
    #[error("the compressed content of a message is damaged")]
    Damaged,
}

impl Compressed {
    /// Compresses at most [`MAX_CONTENT_LENGTH`] bytes.
    pub fn new(content: &[u8]) -> Self {
        assert!(
            content.len() <= MAX_CONTENT_LENGTH,
            "too much for a message"
        );

        Self {
            length: content.len() as u32,
            data: zstd::bulk::compress(content, LEVEL).expect("compressing in memory works"),
        }
    }

    /// Decompresses and returns the content. A frame larger than its declared length is rejected without
    /// decompressing the excess.
    pub fn decompress(&self) -> Result<Vec<u8>, ContentError> {
        let length = self.length as usize;
        if length > MAX_CONTENT_LENGTH {
            return Err(ContentError::TooLong);
        }

        let content =
            zstd::bulk::decompress(&self.data, length).map_err(|_| ContentError::Damaged)?;
        if content.len() != length {
            return Err(ContentError::Damaged);
        }

        Ok(content)
    }

    /// Returns the uncompressed length that the sender declared.
    pub fn length(&self) -> usize {
        self.length as usize
    }

    pub fn compressed_length(&self) -> usize {
        self.data.len()
    }
}
