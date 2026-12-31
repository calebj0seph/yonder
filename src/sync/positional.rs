//! Reading and writing files at an offset, so that several threads can share an open file.

use std::{fs::File, io};

#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;

/// Fills `buffer` from `offset` on. Returns [`UnexpectedEof`](io::ErrorKind::UnexpectedEof) if the file ends
/// before that.
#[cfg(unix)]
pub fn read_exact_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<()> {
    file.read_exact_at(buffer, offset)
}

/// Fills `buffer` from `offset` on. Returns [`UnexpectedEof`](io::ErrorKind::UnexpectedEof) if the file ends
/// before that.
#[cfg(windows)]
pub fn read_exact_at(file: &File, mut buffer: &mut [u8], mut offset: u64) -> io::Result<()> {
    while !buffer.is_empty() {
        let length = file.seek_read(buffer, offset)?;
        if length == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }

        buffer = &mut buffer[length..];
        offset += length as u64;
    }
    Ok(())
}

#[cfg(unix)]
pub fn write_all_at(file: &File, content: &[u8], offset: u64) -> io::Result<()> {
    file.write_all_at(content, offset)
}

#[cfg(windows)]
pub fn write_all_at(file: &File, mut content: &[u8], mut offset: u64) -> io::Result<()> {
    while !content.is_empty() {
        let length = file.seek_write(content, offset)?;
        content = &content[length..];
        offset += length as u64;
    }
    Ok(())
}
