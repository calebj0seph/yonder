//! The memory that the answers of a server take up.
//!
//! The [`Budget`] counts what arrives from a server and the indexes that we keep of it. Lists that we make from
//! that for a report, such as that of `yonder status`, do not count, because the budget already limits what they
//! are made from.

use std::{
    ops::{Deref, DerefMut},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use crate::{
    protocol::{change::FailureReason, message::Reply},
    sync::path::WirePath,
};

#[cfg(test)]
mod tests;

pub const MIB: usize = 1024 * 1024;

/// The most memory that everything from one server can take up, in bytes. It has room for the indexes of 30
/// syncs with 200,000 files each, and keeps a server from filling the memory of this machine.
pub const MAX_MEMORY: usize = if cfg!(test) { 48 } else { 1024 } * MIB;

/// Counts the bytes that values from one server take up.
#[derive(Clone, Debug, Default)]
pub struct Budget(Arc<AtomicUsize>);

impl Budget {
    #[cfg(test)]
    pub fn used(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }

    /// Returns `None` when there is not enough room.
    pub fn reserve(&self, size: usize) -> Option<Reserved> {
        let add = |used: usize| Some(used + size).filter(|used| *used <= MAX_MEMORY);
        let (order, budget) = (Ordering::Relaxed, self.clone());
        self.0.try_update(order, order, add).ok()?;
        Some(Reserved { size, budget })
    }

    /// Sorts the items of several lists, which takes long when there are many. Returns `None` when there is not
    /// enough room for that.
    pub fn sort<T, C: FromIterator<T>>(&self, parts: Parts<T>) -> Option<Counted<C>> {
        /// What the nodes of a sorted collection take up beyond their items, for each item.
        const NODE_SHARE: usize = 16;

        let count = parts.iter().map(|(items, _)| items.len()).sum();
        let nodes = self.reserve(count * NODE_SHARE)?;
        let copy = self.reserve(count * size_of::<T>())?;
        let mut items = Vec::with_capacity(count);
        let mut memory = vec![nodes];
        for (part, reserved) in parts {
            items.extend(part);
            memory.push(reserved);
        }
        let value = items.into_iter().collect();
        drop(copy);
        Some(Counted {
            value,
            _memory: memory.into(),
        })
    }
}

/// A part of a [`Budget`], which is free again when this is dropped.
#[derive(Debug)]
pub struct Reserved {
    size: usize,
    budget: Budget,
}

impl Drop for Reserved {
    fn drop(&mut self) {
        self.budget.0.fetch_sub(self.size, Ordering::Relaxed);
    }
}

/// Lists that arrived one after the other, each with its memory.
pub type Parts<T> = Vec<(Vec<T>, Reserved)>;

/// A value that counts for the [`Budget`] of a server until its last clone is dropped. One of our own, which
/// [`From`] makes, does not count.
#[derive(Clone, Debug, Default)]
pub struct Counted<T> {
    value: T,
    _memory: Arc<[Reserved]>,
}

impl<T> Counted<T> {
    pub fn new(value: T, memory: Reserved) -> Self {
        Self {
            value,
            _memory: [memory].into(),
        }
    }

    pub fn map<U>(self, change: impl FnOnce(T) -> U) -> Counted<U> {
        Counted {
            value: change(self.value),
            _memory: self._memory,
        }
    }
}

impl<T> From<T> for Counted<T> {
    fn from(value: T) -> Self {
        Self {
            value,
            _memory: Arc::default(),
        }
    }
}

impl<T> Deref for Counted<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T> DerefMut for Counted<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.value
    }
}

/// Returns how much memory a reply takes up apart from its own fixed size.
pub fn size_of_reply(reply: &Reply) -> usize {
    match reply {
        Reply::Drifted(paths) | Reply::OtherModes(paths) => {
            size_of_part(paths) + size_of_paths(paths)
        }
        Reply::IndexPart(entries) => {
            size_of_part(entries) + size_of_paths(entries.iter().map(|(path, _)| path))
        }
        Reply::Missing(chunks) => allocated(chunks.size()),
        Reply::Changed {
            failed,
            overwritten,
        } => {
            let reasons = failed.iter().map(|failed| match &failed.reason {
                FailureReason::Blocked(reason)
                | FailureReason::DiskFull(reason)
                | FailureReason::Failed(reason) => allocated(reason.0.len()),
                FailureReason::NoRoom | FailureReason::NeedsNewFile => 0,
            });
            // A flush keeps these in a hash map, which can have room for more than twice as many.
            4 * size_of_list(failed)
                + size_of_paths(failed.iter().map(|failed| &failed.path))
                + reasons.sum::<usize>()
                + size_of_list(overwritten)
                + size_of_paths(overwritten)
        }
        Reply::Syncs(syncs) => {
            let texts = syncs.iter().map(|sync| {
                allocated(sync.key.name.as_str().len()) + allocated(sync.key.id.as_str().len())
            });
            size_of_list(syncs) + texts.sum::<usize>()
        }
        Reply::SyncCreated(left_out) => {
            let texts = left_out.iter();
            let texts = texts.map(|one| allocated(one.path.len()) + allocated(one.message.len()));
            size_of_list(left_out) + texts.sum::<usize>()
        }
        Reply::IndexLost(reason) | Reply::DiskFull(reason) | Reply::Failed(reason) => {
            allocated(reason.0.len())
        }
        Reply::RootOpened
        | Reply::RootLocked { .. }
        | Reply::RootOfOtherClient
        | Reply::RootReplaced
        | Reply::Working
        | Reply::PathsListed
        | Reply::CreationRefused(_)
        | Reply::SyncDeleted { .. }
        | Reply::ProgramRuns
        | Reply::Compares(_)
        | Reply::IndexEqual
        | Reply::IndexEnd
        | Reply::FileGivenUp
        | Reply::Stored(_) => 0,
    }
}

/// Returns the size of a list that goes into [`Parts`]. Those can have room for twice as many lists as
/// they hold.
fn size_of_part<T>(part: &Vec<T>) -> usize {
    size_of_list(part) + 2 * size_of::<(Vec<T>, Reserved)>()
}

fn size_of_list<T>(list: &Vec<T>) -> usize {
    allocated(list.capacity() * size_of::<T>())
}

fn size_of_paths<'a>(paths: impl IntoIterator<Item = &'a WirePath>) -> usize {
    let sizes = paths.into_iter().map(|path| allocated(path.as_str().len()));
    sizes.sum()
}

/// Returns what an allocation of this size takes up. The allocators of the systems that we support add at most
/// 16 bytes, and round up to a multiple of 16.
fn allocated(size: usize) -> usize {
    match size {
        0 => 0,
        size => (size + 16).next_multiple_of(16),
    }
}
