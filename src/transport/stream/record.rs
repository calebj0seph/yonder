//! The records that each connection of a stream carries.
//!
//! A record is a 2-byte big-endian length, followed by that many bytes. They hold a `postcard` [`Header`]
//! and, after the header of a piece, the piece's bytes.

use serde::{Deserialize, Serialize};
use tokio_util::{
    bytes::{Buf, BufMut, Bytes, BytesMut},
    codec::Decoder,
};

use super::StreamError;

#[cfg(test)]
mod tests;

/// Maximum bytes of the stream in one piece. A longer piece would make a small change wait longer, and would
/// be sent again as a whole when its connection is slow.
pub const MAX_PIECE_LENGTH: usize = 32 * 1024;

/// Maximum encoded length of a [`Header`], which is one byte for its kind and two 64-bit numbers.
const MAX_HEADER_LENGTH: usize = 21;

// The length of every record must fit into its two bytes.
const _: () = assert!(MAX_HEADER_LENGTH + MAX_PIECE_LENGTH <= u16::MAX as usize);

/// Free space for reading while a record is incomplete, so that one read can fetch several records.
const READ_LENGTH: usize = 128 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum Record {
    /// Part of the stream's bytes, never empty. Pieces are numbered from 0 in the order of the stream.
    Piece {
        number: u64,
        bytes: Bytes,
    },
    Acknowledgement(Acknowledgement),
}

/// What the sender of this record has received so far.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Acknowledgement {
    /// Number of pieces that have arrived over the connection that carries this record, including repeated
    /// ones.
    pub received: u64,
    /// Number of pieces that the reader of the stream has taken, in order.
    pub delivered: u64,
}

#[derive(Serialize, Deserialize)]
enum Header {
    Piece { number: u64 },
    Acknowledgement(Acknowledgement),
}

pub fn encode_piece(number: u64, bytes: &[u8], buffer: &mut BytesMut) {
    encode(&Header::Piece { number }, bytes, buffer);
}

pub fn encode_acknowledgement(acknowledgement: Acknowledgement, buffer: &mut BytesMut) {
    encode(&Header::Acknowledgement(acknowledgement), &[], buffer);
}

fn encode(header: &Header, bytes: &[u8], buffer: &mut BytesMut) {
    let mut space = [0; MAX_HEADER_LENGTH];
    let header =
        postcard::to_slice(header, &mut space).expect("a header fits into its maximum length");
    let length =
        u16::try_from(header.len() + bytes.len()).expect("a piece has at most the maximum length");

    buffer.put_u16(length);
    buffer.put_slice(header);
    buffer.put_slice(bytes);
}

#[derive(Debug)]
pub struct RecordDecoder;

impl Decoder for RecordDecoder {
    type Item = Record;
    type Error = StreamError;

    fn decode(&mut self, buffer: &mut BytesMut) -> Result<Option<Record>, StreamError> {
        let encoded = buffer.split_first_chunk().and_then(|(length, rest)| {
            let length = usize::from(u16::from_be_bytes(*length));
            rest.get(..length)
        });
        let Some(encoded) = encoded else {
            buffer.reserve(READ_LENGTH);
            return Ok(None);
        };

        let length = size_of::<u16>() + encoded.len();
        let record = decode_record(encoded)?;
        buffer.advance(length);
        Ok(Some(record))
    }
}

fn decode_record(encoded: &[u8]) -> Result<Record, postcard::Error> {
    let (header, bytes) = postcard::take_from_bytes(encoded)?;
    match header {
        Header::Piece { .. } if bytes.is_empty() => Err(postcard::Error::DeserializeUnexpectedEnd),
        // Copy the bytes, because a slice would keep the whole read buffer in memory while the piece waits.
        Header::Piece { number } => Ok(Record::Piece {
            number,
            bytes: Bytes::copy_from_slice(bytes),
        }),

        Header::Acknowledgement(_) if !bytes.is_empty() => {
            Err(postcard::Error::DeserializeBadEncoding)
        }
        Header::Acknowledgement(acknowledgement) => Ok(Record::Acknowledgement(acknowledgement)),
    }
}
