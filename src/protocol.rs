//! The protocol that a client and a server speak over one connection.
//!
//! Each side first sends a [`hello`], and every later [`message`] travels in a [`frame`].

use serde::de::DeserializeOwned;

pub mod change;
pub mod content;
pub mod exec;
pub mod frame;
pub mod hello;
pub mod message;
pub mod recipe;

/// Decodes a value that must fill `bytes` exactly, because [`postcard::from_bytes`] ignores
/// any bytes after the value.
fn decode_exact<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, postcard::Error> {
    let (value, rest) = postcard::take_from_bytes(bytes)?;
    if rest.is_empty() {
        Ok(value)
    } else {
        Err(postcard::Error::DeserializeBadEncoding)
    }
}
