//! Parsing git's index file, which records the mode of each tracked file. The format is specified in
//! `gitformat-index`.
//!
//! Because the index can come from an untrusted repository, we treat all fields as untrusted, validate
//! every length, and run in time linear in the file size while keeping only one path in memory at a time.

use std::{
    fs::File,
    io::{self, Read},
};

use crate::sync::{index::Executable, path};

#[cfg(test)]
pub mod tests;

/// Maximum index file size we read, in bytes. An index for a million files is about 150 MiB.
const MAX_SIZE: u64 = 256 * 1024 * 1024;

/// Maximum path length in bytes. Version 4 indexes use prefix compression, so without a limit a small file
/// could expand to very long paths and take a long time to parse.
const MAX_PATH_LENGTH: usize = path::MAX_LENGTH;

/// Fixed byte length of an index entry before its object ID.
const FIELDS_LENGTH: usize = 40;

/// Byte offset of the file mode within an index entry.
const MODE_START: usize = 24;

/// Entry flag indicating that two extra bytes of extended flags follow.
const EXTENDED: u16 = 0x4000;

/// Bitmask for the path length stored in an entry's flags. Longer paths set all bits in this mask.
const PATH_LENGTH_MASK: u16 = 0xfff;

/// Supported object ID lengths, in bytes.
const SHA1_LENGTH: usize = 20;
const SHA256_LENGTH: usize = 32;

/// Validated contents of a git index file.
#[derive(Debug)]
pub struct IndexFile {
    content: Vec<u8>,
    hash_length: usize,
}

/// Entry type recorded for a path in a git index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tracked {
    File(Executable),
    Submodule,
    /// Unexpanded directory in a sparse index, whose contents are not listed. Its path ends with `/`.
    Collapsed,
}

/// Reason a git index file cannot be used.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unusable {
    Damaged,
    /// Git stores part of the index in a separate shared file.
    Split,
    /// Unsupported index version or mandatory extension, without which the rest can mean something else.
    Unknown(String),
}

/// Reads an index file's contents and closes the file.
pub fn read(file: File) -> io::Result<Vec<u8>> {
    let size = file.metadata()?.len();
    if size > MAX_SIZE {
        let message = format!(
            "the index file is larger than {} MiB",
            MAX_SIZE / 1024 / 1024
        );
        return Err(io::Error::new(io::ErrorKind::FileTooLarge, message));
    }

    let mut content = Vec::with_capacity(size as usize);
    file.take(size).read_to_end(&mut content)?;
    Ok(content)
}

impl IndexFile {
    /// Validates the contents of a git index file and detects its hash length.
    pub fn new(content: Vec<u8>) -> Result<Self, Unusable> {
        // The index format does not record its hash length, and reading git's config would require another
        // parser. With the wrong hash length, the entry paths and the end of the file do not align.
        let check = |hash_length| visit(&content, hash_length, |_, _| {}).map(|()| hash_length);
        let hash_length = check(SHA1_LENGTH).or_else(|error| {
            check(SHA256_LENGTH).map_err(|other| match other {
                Unusable::Damaged => error,
                // With the wrong hash length, any bytes can look like an unknown extension.
                Unusable::Unknown(_) if error == Unusable::Split => error,
                other => other,
            })
        })?;

        Ok(Self {
            content,
            hash_length,
        })
    }

    /// Visits each tracked regular file, submodule and collapsed directory with a valid UTF-8 path in path
    /// order, relative to the repository root. Each visited path appears once.
    pub fn for_each(&self, visit_one: impl FnMut(&str, Tracked)) {
        visit(&self.content, self.hash_length, visit_one).expect("we have checked the content");
    }
}

fn visit(
    content: &[u8],
    hash_length: usize,
    mut visit_one: impl FnMut(&str, Tracked),
) -> Result<(), Unusable> {
    let hash_start = content
        .len()
        .checked_sub(hash_length)
        .ok_or(Unusable::Damaged)?;
    let mut rest = Bytes(&content[..hash_start]);
    if rest.take(4)? != b"DIRC" {
        return Err(Unusable::Damaged);
    }

    let version = rest.number()?;
    if !(2..=4).contains(&version) {
        return Err(Unusable::Unknown(format!("version {version}")));
    }

    let count = rest.number()?;

    // Path and merge stage of the previous entry.
    let mut path = Vec::new();
    let mut last_stage = 0;
    for _ in 0..count {
        let entry = rest.0;
        let fields = rest.take(FIELDS_LENGTH + hash_length)?;
        let mode = Bytes(&fields[MODE_START..]).number()?;
        let flags = rest.short()?;
        if version >= 3 && flags & EXTENDED != 0 {
            rest.take(2)?;
        }

        let kept = if version == 4 {
            let removed = rest.variable_number()?;
            path.len().checked_sub(removed).ok_or(Unusable::Damaged)?
        } else {
            0
        };
        let suffix = rest.until_nul()?;
        let path_length = kept + suffix.len();
        if path_length > MAX_PATH_LENGTH
            || path_length.min(PATH_LENGTH_MASK.into()) != usize::from(flags & PATH_LENGTH_MASK)
        {
            return Err(Unusable::Damaged);
        }

        if version < 4 {
            // Entries are padded to an 8-byte boundary with 1 to 8 NUL bytes, and `until_nul` already
            // consumed one.
            let entry_length = entry.len() - rest.0.len();
            rest.take(entry_length.next_multiple_of(8) - entry_length)?;
        }

        let stage = (flags >> 12) & 3;
        let order = suffix.cmp(&path[kept..]);
        let is_in_order = order.is_gt() || order.is_eq() && stage > last_stage;
        // Split-index entries can have empty paths, and the `link` extension that rejects them appears
        // later.
        if !is_in_order && path_length > 0 {
            return Err(Unusable::Damaged);
        }

        // During a merge, stage 1 is the common ancestor, stage 2 is our version and stage 3 is theirs. We
        // keep stage 2 when present, because the file keeps its pre-merge mode until the user resolves the
        // conflict.
        let is_other_side = stage == 1 || stage == 3 && order.is_eq() && last_stage == 2;

        path.truncate(kept);
        path.extend_from_slice(suffix);
        last_stage = stage;

        let tracked = match mode & 0o170_000 {
            _ if is_other_side => continue,
            0o100_000 if mode & 0o100 != 0 => Tracked::File(Executable::Yes),
            0o100_000 => Tracked::File(Executable::No),
            0o160_000 => Tracked::Submodule,
            0o040_000 => Tracked::Collapsed,
            // Symlinks, which are ordinary files on systems without symlink support.
            _ => continue,
        };

        // Paths that are not valid UTF-8 cannot be synced to a server.
        if let Ok(path) = str::from_utf8(&path) {
            visit_one(path, tracked);
        }
    }

    check_extensions(rest)
}

/// Checks the extensions between the entries and the hash at the end of the file.
fn check_extensions(mut rest: Bytes<'_>) -> Result<(), Unusable> {
    while !rest.0.is_empty() {
        let name = rest.take(4)?;
        let length = rest.number()?;
        rest.take(length as usize)?;

        match name {
            b"link" => return Err(Unusable::Split),
            // The `sdir` extension only indicates that sparse directory entries can appear in the index.
            b"sdir" => {}
            _ if name[0].is_ascii_uppercase() => {}
            _ => {
                let name = name.escape_ascii();
                return Err(Unusable::Unknown(format!("the extension `{name}`")));
            }
        }
    }

    Ok(())
}

/// Unread slice of an index file. Reading past the end produces [`Unusable::Damaged`].
struct Bytes<'a>(&'a [u8]);

impl<'a> Bytes<'a> {
    fn take(&mut self, length: usize) -> Result<&'a [u8], Unusable> {
        self.0.split_off(..length).ok_or(Unusable::Damaged)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], Unusable> {
        let bytes = self.take(N)?;
        Ok(bytes.try_into().expect("it has this length"))
    }

    fn number(&mut self) -> Result<u32, Unusable> {
        self.array().map(u32::from_be_bytes)
    }

    fn short(&mut self) -> Result<u16, Unusable> {
        self.array().map(u16::from_be_bytes)
    }

    /// Reads a version 4 variable-length integer. Each byte carries 7 value bits, with the high bit set on
    /// every byte except the last.
    fn variable_number(&mut self) -> Result<usize, Unusable> {
        let mut number = 0_usize;
        loop {
            let [byte] = self.array()?;
            number += usize::from(byte & 0x7f);
            if byte & 0x80 == 0 {
                return Ok(number);
            }

            // No valid path can be this long.
            if number > MAX_PATH_LENGTH {
                return Err(Unusable::Damaged);
            }

            // Git adds 1 before shifting so every number has a unique encoding.
            number = (number + 1) << 7;
        }
    }

    /// Reads bytes up to and excluding the next NUL byte, consuming the NUL byte.
    fn until_nul(&mut self) -> Result<&'a [u8], Unusable> {
        // Stop looking for the NUL byte once the path would exceed `MAX_PATH_LENGTH`.
        let length = self
            .0
            .iter()
            .take(MAX_PATH_LENGTH + 1)
            .position(|byte| *byte == 0)
            .ok_or(Unusable::Damaged)?;
        let found = self.take(length)?;
        self.take(1)?;
        Ok(found)
    }
}
