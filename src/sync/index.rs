//! Index entries describing each file, symlink and directory of a sync.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::path::WirePath;

#[cfg(test)]
mod tests;

/// Files, symlinks and directories of a sync on one side, excluding the root directory itself.
pub type Index = BTreeMap<WirePath, Entry>;

/// Metadata both sides record for a path. Two files with equal entries are treated as equal.
///
/// Entries are sent, and both sides also store them on disk. So a new layout needs a new
/// [`PROTOCOL_VERSION`](crate::protocol::hello::PROTOCOL_VERSION) and the steps that the tests of the stored
/// encodings name when they fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Entry {
    File {
        content: ContentId,
        executable: Executable,
    },
    /// A symlink, whose hashed content is its target path.
    Symlink(ContentId),
    /// A directory. Its children have separate entries in the index.
    Directory,
}

impl Entry {
    /// Builds a file entry with an unspecified executable bit.
    pub const fn file(content: ContentId) -> Self {
        Self::File {
            content,
            executable: Executable::NotSpecified,
        }
    }

    /// Returns the executable bit of a file, or [`Executable::NotSpecified`] for symlinks and directories.
    pub fn executable(&self) -> Executable {
        match self {
            Self::File { executable, .. } => *executable,
            Self::Symlink(_) | Self::Directory => Executable::NotSpecified,
        }
    }

    /// Sets the executable bit of a file. Symlinks and directories have none.
    pub fn set_executable(&mut self, now: Executable) {
        if let Self::File { executable, .. } = self {
            *executable = now;
        }
    }

    /// Returns whether two entries match from the user's point of view, treating an unspecified executable
    /// bit on either side as no difference.
    pub fn looks_like(&self, other: &Self) -> bool {
        let bits = [self.executable(), other.executable()];
        self.has_content_of(other)
            && (bits[0] == bits[1] || bits.contains(&Executable::NotSpecified))
    }

    /// Returns whether both entries have the same kind and content, ignoring executable bits.
    pub fn has_content_of(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::File { content, .. }, Self::File { content: other, .. })
            | (Self::Symlink(content), Self::Symlink(other)) => content == other,
            (Self::Directory, Self::Directory) => true,
            _ => false,
        }
    }
}

/// Whether a file is executable, as far as the client knows.
///
/// The server's index records what the client last sent, and two entries are equal only when their
/// executable field matches too. A client that no longer specifies the bit therefore updates the server,
/// which then accepts any mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Executable {
    Yes,
    No,

    /// The client cannot determine executability. The server keeps the mode of an existing file or of a file
    /// copied from the sync's base, and creates any other new file as non-executable.
    NotSpecified,
}

/// BLAKE3 hash of a file's content or a symlink's target.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ContentId(
    // Otherwise `serde` handles each byte on its own, which takes most of the time for a large index.
    #[serde(with = "serde_bytes")] pub [u8; 32],
);

impl ContentId {
    pub fn of(content: &[u8]) -> Self {
        Self(blake3::hash(content).into())
    }
}

/// Single hash over an entire index. Two indexes with equal digests are equal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Digest([u8; 32]);

impl Digest {
    pub fn of(index: &Index) -> Self {
        let mut digester = Digester::default();
        for (path, entry) in index {
            digester.add(path, entry);
        }
        digester.finish()
    }
}

/// Appends an entry to `encoded` in the form that a [`Digester`] hashes.
pub fn encode(path: &WirePath, entry: &Entry, encoded: &mut Vec<u8>) {
    // Postcard prefixes each path with its length, so two different indexes never encode to the same bytes.
    postcard::to_io(&(path, entry), encoded).expect("a `Vec` accepts every write");
}

/// Streaming builder for the [`Digest`] of an index that is not held in memory as a whole.
#[derive(Default)]
pub struct Digester {
    hasher: blake3::Hasher,
    /// Encoded entries that are not in `hasher` yet, because BLAKE3 hashes long inputs several times faster.
    encoded: Vec<u8>,
}

impl Digester {
    /// Adds an entry to the digest. Entries must be added in path order.
    pub fn add(&mut self, path: &WirePath, entry: &Entry) {
        encode(path, entry, &mut self.encoded);
        self.hash_if_long();
    }

    /// Adds entries that [`encode`] has written to `encoded`.
    pub fn add_encoded(&mut self, encoded: &[u8]) {
        self.encoded.extend_from_slice(encoded);
        self.hash_if_long();
    }

    fn hash_if_long(&mut self) {
        const MAX_ENCODED: usize = 64 * 1024;

        if self.encoded.len() >= MAX_ENCODED {
            self.hasher.update(&self.encoded);
            self.encoded.clear();
        }
    }

    pub fn finish(mut self) -> Digest {
        self.hasher.update(&self.encoded);
        Digest(self.hasher.finalize().into())
    }
}
