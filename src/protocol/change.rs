//! Changes a client asks a server to apply to a sync's directory.

use std::{fmt, marker::PhantomData};

use serde::{
    Deserialize, Deserializer, Serialize,
    de::{Error, SeqAccess, Visitor},
};

use super::{content::Compressed, message::Failure};
use crate::sync::{index::Entry, path::WirePath};

#[cfg(test)]
mod tests;

/// Maximum number of removals, and maximum number of puts, in one [`Changes`] message.
pub const MAX_CHANGES: usize = 1000;

/// Maximum combined byte length of the paths in one [`Changes`] message. The server's reply can repeat all
/// of those paths and must still fit in a single frame.
pub const MAX_PATHS_LENGTH: usize = 256 * 1024;

/// Batch of changes applied in field order (`removals`, then `puts`). A failure at one path does not stop
/// the remaining changes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Changes {
    /// Removals in descending path order, so entries inside a directory come before the directory itself.
    #[serde(deserialize_with = "at_most_max_changes")]
    pub removals: Vec<Removal>,
    /// New or updated entries in ascending path order, so each directory comes before the entries inside it.
    #[serde(deserialize_with = "at_most_max_changes")]
    pub puts: Vec<Put>,
    /// Concatenated file contents and symlink targets for `puts` with [`ContentSource::Sent`], in order.
    pub contents: Compressed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Removal {
    /// Deletes the entry at the path. A directory that still holds other entries stays on disk and is no
    /// longer part of the sync.
    Remove(WirePath),

    /// Removes the path from the sync's index while leaving the entry on disk so Yonder no longer touches it.
    Forget(WirePath),
}

impl Removal {
    pub fn path(&self) -> &WirePath {
        match self {
            Self::Remove(path) | Self::Forget(path) => path,
        }
    }
}

/// File, symlink or directory to place at `path`, replacing any entry Yonder already owns there. A path
/// changing between a directory and a file or symlink must have a [`Removal`] first.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Put {
    pub path: WirePath,
    pub entry: Entry,
    pub source: ContentSource,
}

/// Where the server gets the content of a [`Put`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContentSource {
    /// Read from [`Changes::contents`]. The value is the byte length of the file's content or the symlink's
    /// target, or `0` for a directory.
    Sent(u32),

    /// Kept from the file already at `path`, so only its executable bit changes.
    InPlace,

    /// Copied from the file at the same path in the request's base sync, given its expected size in bytes.
    /// If that file has different content or cannot be read, the server leaves the path unchanged without
    /// reporting a failure, so the client discovers the gap in the next comparison and sends the content.
    Base(u64),

    /// Copied from the file at `from` in the same sync, as it exists before this request applies any
    /// changes. As with [`Base`](Self::Base), if the content is unavailable the server leaves the path
    /// unchanged without reporting a failure. The same applies when the disk is full during staging, because
    /// the removals in this request can free enough space for the content to fit afterwards.
    Copy {
        from: WirePath,
        /// Expected size of the content in bytes.
        size: u64,
    },
}

/// Path where the server could not apply a requested change. The server has not created or replaced any
/// entry under `path` either.
///
/// The server can still have deleted an entry at `path` or removed paths under it during the same request,
/// so the client does not know what the server's index holds for `path` or anything below it until the next
/// index comparison.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedPath {
    pub path: WirePath,
    pub reason: FailureReason,
}

/// Reason a change failed. The [`Failure`] texts do not repeat the path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FailureReason {
    /// Something Yonder may not touch (such as an unowned file, directory or mount point) is in the way and
    /// stays until someone moves it.
    Blocked(Failure),

    /// The server's disk is full.
    DiskFull(Failure),

    /// Other large files' recipes currently use the server's recipe budget. Space becomes available again
    /// once those transfers finish.
    NoRoom,

    /// Setting the executable bit requires replacing the file, because the existing file belongs to another
    /// user, has another hard link or cannot be read. A user-initiated flush sends the file's content after
    /// receiving this.
    NeedsNewFile,

    /// The change failed for another reason.
    Failed(Failure),
}

impl FailureReason {
    /// Clears the server's explanation text while keeping the failure variant.
    pub fn forget_text(&mut self) {
        match self {
            Self::Blocked(text) | Self::DiskFull(text) | Self::Failed(text) => {
                *text = String::new().into();
            }
            Self::NoRoom | Self::NeedsNewFile => {}
        }
    }
}

/// Deserialises a sequence of at most [`MAX_CHANGES`] items, stopping on the first excess item instead of
/// reading the rest of the sequence into memory.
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
