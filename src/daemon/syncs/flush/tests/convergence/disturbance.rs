//! Simulates another program on the server modifying files while a flush may be reading them, and determines
//! what states that program can leave behind.

use std::{
    fs,
    io::{self, Seek, SeekFrom, Write},
    path::Path,
};

use proptest::{prelude::*, sample::select};

use super::{CONTENTS, LARGE, Node, patch};
use crate::sync::{
    index::{ContentId, Entry},
    path::WirePath,
};

/// A change another program makes to a file on the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disturbance {
    Patch,
    Append,
    Truncate,
    Replace,
    Delete,
}

const PATCH: [u8; 8] = *b"patched!";
const ADDITION: &[u8] = b"theirs";
const TRUNCATED: u64 = LARGE / 2;

pub fn disturbance() -> impl Strategy<Value = Disturbance> {
    use Disturbance::{Append, Delete, Patch, Replace, Truncate};

    select(vec![Patch, Append, Truncate, Replace, Delete])
}

impl Disturbance {
    /// Applies this disturbance to the file at `path` (below `root`) and returns whether it succeeded. A
    /// concurrent flush can remove the file at any moment.
    pub fn apply(self, root: &Path, path: &Path) -> bool {
        if !fs::symlink_metadata(path).is_ok_and(|found| found.is_file()) {
            return false;
        }

        let done = match self {
            Self::Patch => patch(path, PATCH),
            Self::Append => open(path).and_then(|mut file| {
                file.seek(SeekFrom::End(0))?;
                file.write_all(ADDITION)
            }),
            Self::Truncate => open(path).and_then(|file| file.set_len(TRUNCATED)),
            Self::Replace => {
                let mut new = tempfile::NamedTempFile::new_in(root.parent().unwrap()).unwrap();
                new.write_all(replacement()).unwrap();
                new.persist(path).map(drop).map_err(|error| error.error)
            }
            Self::Delete => fs::remove_file(path),
        };

        done.is_ok()
    }

    /// Applies this disturbance to `content` in memory, returning `None` for a deletion.
    fn apply_to(self, mut content: Vec<u8>) -> Option<Vec<u8>> {
        match self {
            Self::Patch => {
                let start = content.len() / 2;
                let end = start + PATCH.len();
                content.resize(content.len().max(end), 0);
                content[start..end].copy_from_slice(&PATCH);
            }
            Self::Append => content.extend(ADDITION),
            Self::Truncate => content.resize(TRUNCATED as usize, 0),
            Self::Replace => content = replacement().clone(),
            Self::Delete => return None,
        }

        Some(content)
    }
}

/// Content used when replacing a file.
fn replacement() -> &'static Vec<u8> {
    &CONTENTS[4]
}

/// Opens a file for writing without following a symlink.
pub fn open(path: &Path) -> io::Result<fs::File> {
    let mut options = fs::File::options();
    options.write(true);

    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;

        options.custom_flags(rustix::fs::OFlags::NOFOLLOW.bits().cast_signed());
    }

    options.open(path)
}

/// One of Yonder's files on the server that another program modified during a flush.
pub struct Disturbed {
    pub path: WirePath,
    /// The content on the server before the flush.
    pub before: Vec<u8>,
    /// The file's content on the client, when the client wants a file at this path.
    pub wanted: Option<Vec<u8>>,
    /// Whether the flush deletes the existing entry at this path before placing a replacement.
    pub is_removed: bool,
    /// Disturbances applied to the file, in order.
    pub done: Vec<Disturbance>,
}

impl Disturbed {
    /// Returns whether the other program could have recreated a file after the flush deleted it.
    pub fn can_come_back(&self) -> bool {
        self.is_removed && self.done.contains(&Disturbance::Replace)
    }

    /// Returns whether the other program could have left `found` at this path when the client has `client`.
    /// `is_forgotten` is true when the flush stops tracking the file and leaves it on the server.
    pub fn can_leave(
        &self,
        found: Option<&Node>,
        client: Option<&Node>,
        is_up_to_date: bool,
        is_forgotten: bool,
    ) -> bool {
        if found == client && !is_forgotten {
            return true;
        }

        if is_up_to_date && client == Some(&Node::Directory) {
            // None of the disturbances can replace a directory.
            return false;
        }

        let leaves = |content: Option<&Vec<u8>>, done: &[Disturbance]| {
            content
                .and_then(|content| result(content.clone(), done))
                .is_some_and(|left| {
                    let left = left.map(|content| Node::File(ContentId::of(&content)));
                    left.as_ref() == found
                })
        };

        // The flush could have placed its file right before any one of the disturbances.
        let after_flush =
            || (0..self.done.len()).any(|start| leaves(self.wanted.as_ref(), &self.done[start..]));

        // The other program can mistake a file the flush just placed for the original one and replace it.
        let replaced = || {
            (0..self.done.len()).any(|start| {
                self.done[start] == Disturbance::Replace
                    && leaves(Some(replacement()), &self.done[start + 1..])
            })
        };

        let deleted_link = || {
            matches!(client, Some(Node::Link(_)))
                && found.is_none()
                && self.done.last() == Some(&Disturbance::Delete)
        };

        // The flush either has not touched the file, or deleted it and stopped before replacing it.
        let is_unfinished = || {
            leaves(Some(&self.before), &self.done)
                || !is_forgotten && self.is_removed && found.is_none()
        };

        let can_be_unfinished = is_forgotten || !is_up_to_date;
        can_be_unfinished && is_unfinished()
            || !is_forgotten && (after_flush() || replaced() || deleted_link())
    }
}

/// Returns whether a flush deletes the existing entry at a path that has `entry` in the index and `wanted`
/// on the client. A rename can replace a file or link with another file or link, whereas changing to or
/// from a directory requires deleting the old entry first.
pub fn is_removed(entry: &Entry, wanted: Option<&Node>) -> bool {
    wanted.is_none_or(|wanted| {
        let is_directory = *entry == Entry::Directory;
        is_directory != (*wanted == Node::Directory)
    })
}

/// Returns the resulting file content after applying `done` to `content`, with an inner `None` meaning the
/// file was deleted. Returns an outer `None` if a disturbance follows a deletion, since nothing can modify
/// a deleted file.
fn result(content: Vec<u8>, done: &[Disturbance]) -> Option<Option<Vec<u8>>> {
    let mut left = Some(content);
    for disturbance in done {
        left = disturbance.apply_to(left?);
    }
    Some(left)
}
