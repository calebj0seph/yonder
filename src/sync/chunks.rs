//! Splitting a file into chunks.
//!
//! Chunk boundaries depend on the file's content, so an insertion changes only the chunks near it. Both
//! sides split files in the same way and compare chunk hashes to find what a file shares with an older
//! version. From the first release onwards, bump
//! [`PROTOCOL_VERSION`](crate::protocol::hello::PROTOCOL_VERSION) whenever anything here changes, because
//! otherwise the two sides would find nothing in common.

use std::io::{self, Read};

use fastcdc::v2020::StreamCDC;

#[cfg(test)]
pub mod tests;

/// Only the last chunk of a file can be shorter.
const MIN_LENGTH: usize = 16 * 1024;

const AVERAGE_LENGTH: usize = 64 * 1024;

pub const MAX_LENGTH: usize = 256 * 1024;

/// Splits `file` into chunks, yielding them in order.
pub fn split(file: impl Read) -> impl Iterator<Item = io::Result<Vec<u8>>> {
    let chunks = StreamCDC::new(file, MIN_LENGTH, AVERAGE_LENGTH, MAX_LENGTH);
    chunks.map(|chunk| Ok(chunk?.data))
}
