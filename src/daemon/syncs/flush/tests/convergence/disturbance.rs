//! A program on the server that changes files which a flush can be reading, and what it can leave behind.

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

/// What happens to the server's version of a file.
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
    /// Changes the file at a path below `root`, and returns whether that happened. The flush can take the
    /// file away at any moment.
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

    /// Does the same to a content. Returns `None` for a deletion.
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

/// The content of a file that takes the place of another.
fn replacement() -> &'static Vec<u8> {
    &CONTENTS[4]
}

/// Opens a file for writing, and never one to which a link leads.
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

/// One of Yonder's files on the server that the program changed during a flush.
pub struct Disturbed {
    pub path: WirePath,
    /// The content on the server before the flush.
    pub before: Vec<u8>,
    /// The content on the client, if a file has to be at the path.
    pub wanted: Option<Vec<u8>>,
    /// Whether the flush deletes what is at the path before anything else can come there.
    pub is_removed: bool,
    /// What happened to the file, in this order.
    pub done: Vec<Disturbance>,
}

impl Disturbed {
    /// Whether the program can have put a file back after the flush had deleted it.
    pub fn can_come_back(&self) -> bool {
        self.is_removed && self.done.contains(&Disturbance::Replace)
    }

    /// Whether the program can have left this at the path, where the client has `client`. `is_forgotten`
    /// says whether the flush leaves the file to others.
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
            // Nothing that the program does can take the place of a directory.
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
        // The flush can have put its file there before each of the changes.
        let after_flush =
            || (0..self.done.len()).any(|start| leaves(self.wanted.as_ref(), &self.done[start..]));
        // The program can take what the flush has just put there for the file from before.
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
        // The flush has not touched the file, or it has deleted it and gone no further.
        let is_unfinished = || {
            leaves(Some(&self.before), &self.done)
                || !is_forgotten && self.is_removed && found.is_none()
        };
        let can_be_unfinished = is_forgotten || !is_up_to_date;
        can_be_unfinished && is_unfinished()
            || !is_forgotten && (after_flush() || replaced() || deleted_link())
    }
}

/// Whether a flush deletes what is at a path that has `entry` in the index and `wanted` on the client. A
/// rename puts a file or a link into the place of another, and cannot do so with a directory.
pub fn is_removed(entry: &Entry, wanted: Option<&Node>) -> bool {
    wanted.is_none_or(|wanted| {
        let is_directory = *entry == Entry::Directory;
        is_directory != (*wanted == Node::Directory)
    })
}

/// Returns what these changes make of a content, or `None` when they cannot all have happened to it, because
/// nothing can change a file after its deletion. The inner `None` is a file that is gone.
fn result(content: Vec<u8>, done: &[Disturbance]) -> Option<Option<Vec<u8>>> {
    let mut left = Some(content);
    for disturbance in done {
        left = disturbance.apply_to(left?);
    }
    Some(left)
}
