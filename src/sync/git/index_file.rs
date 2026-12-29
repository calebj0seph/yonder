//! Reading git's index, the file with the mode of each file that git tracks. Git describes the format in
//! `gitformat-index`.
//!
//! The file can come from someone else, so nothing in it is certain. We check every length, and take time only in
//! proportion to the size of the file. Only one path is in memory at a time.

use std::{
    fs::File,
    io::{self, Read},
};

use crate::sync::{index::Executable, path};

#[cfg(test)]
pub mod tests;

/// The largest index that we read. One for a million files has about 150 MiB.
const MAX_SIZE: u64 = 256 * 1024 * 1024;

/// The longest path. An index of version 4 can repeat a long path in a few bytes, so without a limit a small
/// file could take very long.
const MAX_PATH_LENGTH: usize = path::MAX_LENGTH;

/// The length of an entry before its object ID.
const FIELDS_LENGTH: usize = 40;

/// The place of the mode in an entry.
const MODE_START: usize = 24;

/// The flag of an entry that has two more bytes of flags.
const EXTENDED: u16 = 0x4000;

/// The flags that hold the length of the path. A path that is too long for them has all of them set.
const PATH_LENGTH_MASK: u16 = 0xfff;

/// The lengths of an object ID.
const SHA1_LENGTH: usize = 20;
const SHA256_LENGTH: usize = 32;

/// The content of an index that we can read.
#[derive(Debug)]
pub struct IndexFile {
    content: Vec<u8>,
    hash_length: usize,
}

/// What an index can have at a path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tracked {
    File(Executable),
    Submodule,
    /// A directory of a sparse index, which does not say what is in it. The path ends with `/`.
    Collapsed,
}

/// The reason that an index cannot be used.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unusable {
    Damaged,
    /// Git keeps a part of the index in another file.
    Split,
    /// A version or an extension that we do not know, and without which the rest can mean something else.
    Unknown(String),
}

/// Reads the content of an index, and closes the file.
pub fn read(file: File) -> io::Result<Vec<u8>> {
    let size = file.metadata()?.len();
    if size > MAX_SIZE {
        let message = format!("it is larger than {} MiB", MAX_SIZE / 1024 / 1024);
        return Err(io::Error::new(io::ErrorKind::FileTooLarge, message));
    }
    let mut content = Vec::with_capacity(size as usize);
    file.take(size).read_to_end(&mut content)?;
    Ok(content)
}

impl IndexFile {
    /// Checks the content of an index.
    pub fn new(content: Vec<u8>) -> Result<Self, Unusable> {
        // The index does not say how long its hashes are, and reading the configuration of git would need
        // another parser. With the wrong length, the paths and the end of the file do not fit.
        let check = |hash_length| visit(&content, hash_length, |_, _| {}).map(|()| hash_length);
        let hash_length = check(SHA1_LENGTH).or_else(|error| {
            check(SHA256_LENGTH).map_err(|other| match other {
                Unusable::Damaged => error,
                other => other,
            })
        })?;
        Ok(Self {
            content,
            hash_length,
        })
    }

    /// Visits everything in the index in the order of the paths, which start at the top of the repository. Each
    /// path comes once.
    pub fn for_each(&self, visit_one: impl FnMut(&str, Tracked)) {
        visit(&self.content, self.hash_length, visit_one).expect("we have checked the content");
    }
}

fn visit(
    content: &[u8],
    hash_length: usize,
    mut visit_one: impl FnMut(&str, Tracked),
) -> Result<(), Unusable> {
    let end = content.len().checked_sub(hash_length);
    let mut rest = Bytes(&content[..end.ok_or(Unusable::Damaged)?]);
    if rest.take(4)? != b"DIRC" {
        return Err(Unusable::Damaged);
    }
    let version = rest.number()?;
    if !(2..=4).contains(&version) {
        return Err(Unusable::Unknown(format!("version {version}")));
    }
    let count = rest.number()?;

    // The path and the stage of the last entry.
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
        let end = rest.until_nul()?;
        let length = kept + end.len();
        if length > MAX_PATH_LENGTH
            || length.min(PATH_LENGTH_MASK.into()) != usize::from(flags & PATH_LENGTH_MASK)
        {
            return Err(Unusable::Damaged);
        }
        if version < 4 {
            // Between 1 and 8 zeros make the length a multiple of 8, and one of them is already gone.
            let length = entry.len() - rest.0.len();
            rest.take(length.next_multiple_of(8) - length)?;
        }

        let stage = (flags >> 12) & 3;
        let order = end.cmp(&path[kept..]);
        let is_in_order = order.is_gt() || order.is_eq() && stage > last_stage;
        // The paths of a split index can be empty, and its extension comes later.
        if !is_in_order && length > 0 {
            return Err(Unusable::Damaged);
        }
        // During a merge, a path has the common ancestor as stage 1, our version as 2 and theirs as 3. Ours is
        // what the file had before the merge, so the bit does not change until the user resolves the conflict.
        let is_other_side = stage == 1 || stage == 3 && order.is_eq() && last_stage == 2;
        path.truncate(kept);
        path.extend_from_slice(end);
        last_stage = stage;
        let tracked = match mode & 0o170_000 {
            _ if is_other_side => continue,
            0o100_000 if mode & 0o100 != 0 => Tracked::File(Executable::Yes),
            0o100_000 => Tracked::File(Executable::No),
            0o160_000 => Tracked::Submodule,
            0o040_000 => Tracked::Collapsed,
            // A symlink, which is an ordinary file on a system without them.
            _ => continue,
        };
        // A name that is not valid Unicode cannot be on a server.
        if let Ok(path) = str::from_utf8(&path) {
            visit_one(path, tracked);
        }
    }

    while !rest.0.is_empty() {
        let name = rest.take(4)?;
        let length = rest.number()?;
        rest.take(length as usize)?;
        match name {
            b"link" => return Err(Unusable::Split),
            // It says only that there can be directories among the entries.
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

/// The part of an index that we have not read yet. Going beyond its end means that the index is damaged.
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

    /// Reads a number of any length, as version 4 has it. Each byte has 7 bits, and all but the last one have
    /// the highest bit set.
    fn variable_number(&mut self) -> Result<usize, Unusable> {
        let mut number = 0_usize;
        loop {
            let [byte] = self.array()?;
            number += usize::from(byte & 0x7f);
            if byte & 0x80 == 0 {
                return Ok(number);
            }
            // No path is so long.
            if number > MAX_PATH_LENGTH {
                return Err(Unusable::Damaged);
            }
            // Git adds 1, so that no number has two forms.
            number = (number + 1) << 7;
        }
    }

    /// Reads up to a zero, which it leaves out.
    fn until_nul(&mut self) -> Result<&'a [u8], Unusable> {
        // Without the limit, looking for a zero that is far away would take long for each entry.
        let mut start = self.0.iter().take(MAX_PATH_LENGTH + 1);
        let length = start.position(|byte| *byte == 0);
        let found = self.take(length.ok_or(Unusable::Damaged)?)?;
        self.take(1)?;
        Ok(found)
    }
}
