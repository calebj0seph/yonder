//! What an index says about each file and directory of a sync.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::path::WirePath;

#[cfg(test)]
mod tests;

/// The files and directories of a sync on one side, without the root itself.
pub type Index = BTreeMap<WirePath, Entry>;

/// What both sides know about a path. Two files with equal entries are equal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Entry {
    File {
        content: ContentId,
        executable: Executable,
    },
    /// A symlink, whose content is the path to which it leads.
    Symlink(ContentId),
    /// A directory. What is in it has entries of its own.
    Directory,
}

impl Entry {
    /// Returns the entry of a file whose client does not know whether it is executable.
    pub const fn file(content: ContentId) -> Self {
        Self::File {
            content,
            executable: Executable::NotSpecified,
        }
    }

    /// Returns whether a file can be run as a program. Nothing else has a bit that says so.
    pub fn executable(&self) -> Executable {
        match self {
            Self::File { executable, .. } => *executable,
            Self::Symlink(_) | Self::Directory => Executable::NotSpecified,
        }
    }

    /// Whether a user would see no difference. An executable bit that one side does not specify is none.
    pub fn looks_like(&self, other: &Self) -> bool {
        let bits = [self.executable(), other.executable()];
        self.has_content_of(other)
            && (bits[0] == bits[1] || bits.contains(&Executable::NotSpecified))
    }

    /// Whether both are the same kind of thing with the same content.
    pub fn has_content_of(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::File { content, .. }, Self::File { content: other, .. })
            | (Self::Symlink(content), Self::Symlink(other)) => content == other,
            (Self::Directory, Self::Directory) => true,
            _ => false,
        }
    }
}

/// Whether a file can be run as a program, as far as the client knows.
///
/// The server's index has what the client said last, and two entries are equal only when this is too. A
/// client that has no opinion any more therefore tells the server, which then accepts every mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Executable {
    Yes,
    No,
    /// The client cannot tell. A server then keeps the mode of the file that it has or that it copies from
    /// another sync, and a file that the client sends anew cannot be run.
    NotSpecified,
}

/// The BLAKE3 hash of a file's content.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ContentId(pub [u8; 32]);

impl ContentId {
    pub fn of(content: &[u8]) -> Self {
        Self(blake3::hash(content).into())
    }
}

/// One hash over an index. Two indexes with equal digests are equal.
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

/// Makes the digest of an index that is not in memory as a whole.
#[derive(Default)]
pub struct Digester(blake3::Hasher);

impl Digester {
    /// Adds an entry. The entries must come in the order of their paths.
    pub fn add(&mut self, path: &WirePath, entry: &Entry) {
        // The encoding of a path starts with its length, so no two indexes give the same bytes.
        postcard::to_io(&(path, entry), &mut self.0).expect("a hasher accepts every write");
    }

    pub fn finish(&self) -> Digest {
        Digest(self.0.finalize().into())
    }
}
