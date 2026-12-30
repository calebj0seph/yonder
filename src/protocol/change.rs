//! What a client asks a server to change in the directory of a sync.

use std::{fmt, marker::PhantomData};

use serde::{
    Deserialize, Deserializer, Serialize,
    de::{Error, SeqAccess, Visitor},
};

use super::{content::Compressed, message::Failure};
use crate::sync::{index::Entry, path::WirePath};

#[cfg(test)]
mod tests;

/// The most removals, and the most new entries, that one message can have.
pub const MAX_CHANGES: usize = 1000;

/// The most bytes that the paths in one message can have together. The answer can name all of them
/// again, and must also fit into a frame.
pub const MAX_PATHS_LENGTH: usize = 256 * 1024;

/// Several changes, which the server makes in this order. One that fails does not stop the others.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Changes {
    /// In descending order of the paths, in which what is in a directory comes before the directory.
    #[serde(deserialize_with = "at_most_max_changes")]
    pub removals: Vec<Removal>,
    /// In ascending order of the paths, in which a directory comes before what is in it.
    #[serde(deserialize_with = "at_most_max_changes")]
    pub puts: Vec<Put>,
    /// The contents of `puts`, one after the other.
    pub contents: Compressed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Removal {
    /// Deletes what is at the path. A directory in which something else is left stays, and is not
    /// part of the sync any more.
    Remove(WirePath),
    /// Leaves what is at the path there, and makes it something that Yonder never touches.
    Forget(WirePath),
}

impl Removal {
    pub fn path(&self) -> &WirePath {
        match self {
            Self::Remove(path) | Self::Forget(path) => path,
        }
    }
}

/// A file, a link or a directory that the server gets, in place of what Yonder has there. A path that
/// changes between a directory and something else needs a [`Removal`] first.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Put {
    pub path: WirePath,
    pub entry: Entry,
    pub source: ContentSource,
}

/// Where the server gets the content of a [`Put`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContentSource {
    /// From [`Changes::contents`]. This is the length of the file's content or of the link's target, in bytes.
    /// A directory has 0.
    Sent(u32),
    /// From the file at the path, which has it already, so that only its executable bit changes.
    InPlace,
    /// From the file at the same path in the base that the request names. This is the size of the content in
    /// bytes. If the file has other content or cannot be read, the server changes nothing at the path and does
    /// not call that a failure. The client sees it in the next comparison, and then sends the content.
    Base(u64),
    /// From the file at another path of the sync, as it is before the request changes anything. As with
    /// [`Base`](Self::Base), the server does nothing without the content. That also goes for a full disk, on
    /// which the content still fits after the removals.
    Copy {
        from: WirePath,
        /// The size of the content in bytes.
        size: u64,
    },
}

/// A path at which the server did not do what a request asks. It has not created or replaced anything
/// below the path either.
///
/// It can have deleted what was in the way at the path, and the request can have removed paths below
/// it. The client therefore does not know what the server's index says about the path and everything
/// below it until it compares again.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedPath {
    pub path: WirePath,
    pub reason: FailureReason,
}

/// The explanations do not name the path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FailureReason {
    /// Something that Yonder may not touch is in the way. It stays until someone moves it.
    Blocked(Failure),
    /// The server's disk is full.
    DiskFull(Failure),
    /// The recipes of other large files take up the room for that of this one. It is free again when those
    /// files have arrived.
    NoRoom,
    /// Only a new file can get the executable bit, because the one that is there belongs to another user, has
    /// another name or cannot be read. A flush that a user starts sends the content after this.
    NeedsNewFile,
    /// The change did not work for another reason.
    Failed(Failure),
}

impl FailureReason {
    /// Forgets what the server says, and keeps the kind of the failure.
    pub fn forget_text(&mut self) {
        match self {
            Self::Blocked(text) | Self::DiskFull(text) | Self::Failed(text) => {
                *text = String::new().into();
            }
            Self::NoRoom | Self::NeedsNewFile => {}
        }
    }
}

/// Reads a list, and stops at an item too many before it takes up memory.
pub(super) fn at_most_max_changes<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct Items<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for Items<T> {
        type Value = Vec<T>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "at most {MAX_CHANGES} items")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Vec<T>, A::Error> {
            let mut taken = Vec::new();
            while let Some(item) = items.next_element()? {
                if taken.len() == MAX_CHANGES {
                    return Err(A::Error::invalid_length(MAX_CHANGES + 1, &self));
                }
                taken.push(item);
            }
            Ok(taken)
        }
    }

    deserializer.deserialize_seq(Items(PhantomData))
}
