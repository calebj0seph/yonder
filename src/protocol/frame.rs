//! Frames, which carry one message each.
//!
//! A frame is a 4-byte big-endian length, followed by that many bytes of `postcard` data.

use std::{io, marker::PhantomData};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio_util::{
    bytes::{Bytes, BytesMut},
    codec::{Decoder, Encoder, LengthDelimitedCodec},
};

use super::decode_exact;

#[cfg(test)]
mod tests;

/// Maximum encoded frame payload size accepted by either side, in bytes (excluding the 4-byte length prefix).
pub const MAX_FRAME_LENGTH: usize = 1024 * 1024;

const MAX_SAMPLE_LENGTH: usize = 16;

/// Message paired with the request ID that links replies back to their request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Frame<M> {
    pub request_id: u64,
    pub message: M,
}

/// Frame-level error that terminates the connection.
#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    /// Reading or writing failed, the stream ended inside a frame, or a frame was longer than
    /// [`MAX_FRAME_LENGTH`].
    #[error("could not transfer a frame: {0}")]
    Io(#[from] io::Error),

    #[error("could not encode or decode a frame: {0}")]
    Encoding(#[from] postcard::Error),

    #[error(
        "received a message that this build of Yonder does not recognise (ID {request_id}, \
         starts with \"{}\")",
        .start.escape_ascii()
    )]
    UnknownMessage {
        request_id: u64,
        /// First bytes of the unrecognised message payload, at most 16.
        start: Vec<u8>,
    },
}

/// Encodes and decodes frames whose message type is `M`.
///
/// Use it with [`FramedRead`](tokio_util::codec::FramedRead) and
/// [`FramedWrite`](tokio_util::codec::FramedWrite). A frame longer than [`MAX_FRAME_LENGTH`]
/// is an error in both directions, and the decoder rejects it before allocating memory for it.
#[derive(Debug)]
pub struct FrameCodec<M> {
    lengths: LengthDelimitedCodec,
    /// Whether `lengths` has consumed a frame's length and is waiting for the rest.
    is_inside_frame: bool,
    message: PhantomData<fn() -> M>,
}

impl<M> FrameCodec<M> {
    pub fn new() -> Self {
        Self {
            lengths: LengthDelimitedCodec::builder()
                .max_frame_length(MAX_FRAME_LENGTH)
                .new_codec(),
            is_inside_frame: false,
            message: PhantomData,
        }
    }
}

impl<M> Default for FrameCodec<M> {
    fn default() -> Self {
        Self::new()
    }
}

impl<M: DeserializeOwned> Decoder for FrameCodec<M> {
    type Item = Frame<M>;
    type Error = FrameError;

    fn decode(&mut self, buffer: &mut BytesMut) -> Result<Option<Frame<M>>, FrameError> {
        let available = buffer.len();
        let Some(encoded) = self.lengths.decode(buffer)? else {
            self.is_inside_frame |= buffer.len() < available;
            return Ok(None);
        };
        self.is_inside_frame = false;

        let (request_id, encoded_message) = postcard::take_from_bytes(&encoded)?;
        let message = decode_exact(encoded_message).map_err(|_| FrameError::UnknownMessage {
            request_id,
            start: encoded_message[..encoded_message.len().min(MAX_SAMPLE_LENGTH)].to_vec(),
        })?;

        Ok(Some(Frame {
            request_id,
            message,
        }))
    }

    /// Reports a stream that ends inside a frame. The default method checks only for unread
    /// bytes, so it misses a stream that ends just after a frame's length.
    fn decode_eof(&mut self, buffer: &mut BytesMut) -> Result<Option<Frame<M>>, FrameError> {
        let frame = self.decode(buffer)?;
        if frame.is_none() && (self.is_inside_frame || !buffer.is_empty()) {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        }
        Ok(frame)
    }
}

impl<M: Serialize> Encoder<Frame<M>> for FrameCodec<M> {
    type Error = FrameError;

    fn encode(&mut self, frame: Frame<M>, buffer: &mut BytesMut) -> Result<(), FrameError> {
        let encoded = postcard::to_stdvec(&frame)?;
        self.lengths.encode(Bytes::from(encoded), buffer)?;
        Ok(())
    }
}
