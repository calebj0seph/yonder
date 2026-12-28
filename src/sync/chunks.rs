//! Splitting a file into chunks.
//!
//! The content decides where a chunk ends, so an insertion changes only the chunks near it. Both sides
//! split in the same way, and then compare the hashes of the chunks to find out what a file shares with
//! an older version. From the first release on, raise
//! [`PROTOCOL_VERSION`](crate::protocol::hello::PROTOCOL_VERSION) with every change here, because the two
//! sides would otherwise find nothing in common.

use std::io::{self, Read};

use fastcdc::v2020::StreamCDC;

#[cfg(test)]
pub mod tests;

/// Only the last chunk of a file can be shorter.
const MIN_LENGTH: usize = 16 * 1024;

const AVERAGE_LENGTH: usize = 64 * 1024;

pub const MAX_LENGTH: usize = 256 * 1024;

/// Returns the chunks of a file, in their order.
pub fn split(file: impl Read) -> impl Iterator<Item = io::Result<Vec<u8>>> {
    let chunks = StreamCDC::new(file, MIN_LENGTH, AVERAGE_LENGTH, MAX_LENGTH);
    chunks.map(|chunk| Ok(chunk?.data))
}
