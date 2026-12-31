//! Memory accounting for replies received from a server.
//!
//! [`Budget`] tracks incoming replies and the server indexes retained from them. Lists derived from those
//! values for reports (such as `yonder status`) are not counted separately, because the budget already bounds
//! the data they are built from.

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

/// Maximum memory in bytes reserved for replies and indexes from one server. Large enough for 30 syncs of
/// 200,000 files each, while preventing a server from exhausting this machine's memory.
pub const MAX_MEMORY: usize = if cfg!(test) { 48 } else { 1024 } * MIB;

/// Tracks bytes currently reserved for replies and retained data from one server.
#[derive(Clone, Debug, Default)]
pub struct Budget(Arc<AtomicUsize>);

impl Budget {
    #[cfg(test)]
    pub fn used(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }

    /// Reserves `size` bytes from the budget, or returns `None` if doing so would exceed [`MAX_MEMORY`].
    pub fn reserve(&self, size: usize) -> Option<Reserved> {
        let add = |used: usize| Some(used + size).filter(|used| *used <= MAX_MEMORY);
        self.0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, add)
            .ok()?;

        Some(Reserved {
            size,
            budget: self.clone(),
        })
    }

    /// Collects items from `parts` into a sorted collection `C`, returning `None` if the budget lacks room
    /// for the temporary copy and collection nodes. Can take a long time when there are many items.
    pub fn sort<T, C: FromIterator<T>>(&self, parts: Parts<T>) -> Option<Counted<C>> {
        /// Estimated per-item overhead for the tree nodes of a sorted collection beyond the items themselves.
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

/// Guard holding a reserved slice of a [`Budget`], releasing it on drop.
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

/// Batches received across multi-part replies, each paired with its [`Budget`] reservation.
pub type Parts<T> = Vec<(Vec<T>, Reserved)>;

/// Value counted against a server's [`Budget`] until its last clone is dropped. Values constructed via
/// [`From`] reserve no budget.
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

/// Returns the estimated heap memory used by `reply`, excluding its own fixed-size fields.
pub fn size_of_reply(reply: &Reply) -> usize {
    match reply {
        Reply::Drifted(paths) | Reply::OtherModes(paths) => {
            size_of_part(paths) + size_of_paths(paths)
        }
        Reply::IndexPart(entries) => {
            size_of_part(entries) + size_of_paths(entries.iter().map(|(path, _)| path))
        }
        Reply::Blocks(list) => list.as_ref().map_or(0, |list| allocated(list.memory())),

        Reply::Changed {
            failed,
            overwritten,
        } => {
            let reasons = failed.iter().map(|failed| match &failed.reason {
                FailureReason::Blocked(reason)
                | FailureReason::DiskFull(reason)
                | FailureReason::Failed(reason) => allocated(reason.0.len()),
                FailureReason::NeedsNewFile => 0,
            });

            // A flush stores failed paths in a hash map, whose backing table can allocate room for more than
            // twice as many entries.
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
            let texts = left_out
                .iter()
                .map(|one| allocated(one.path.len()) + allocated(one.message.len()));
            size_of_list(left_out) + texts.sum::<usize>()
        }
        Reply::IndexLost(reason) | Reply::DiskFull(reason) | Reply::Failed(reason) => {
            allocated(reason.0.len())
        }
        Reply::RootOpened
        | Reply::RootAvailable
        | Reply::RootTooNew
        | Reply::RootLocked { .. }
        | Reply::RootOfOtherClient
        | Reply::RootReplaced
        | Reply::RelayAdded
        | Reply::Working
        | Reply::PathsListed
        | Reply::CreationRefused(_)
        | Reply::SyncDeleted { .. }
        | Reply::ProgramRuns
        | Reply::Compares(_)
        | Reply::IndexEqual
        | Reply::IndexEnd
        | Reply::FilesGivenUp => 0,
    }
}

/// Returns the estimated memory of one batch stored in [`Parts`], accounting for `Vec` growth leaving
/// capacity for up to twice as many batches.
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

/// Estimates the actual bytes consumed by an allocation of `size`. Allocators on supported platforms add at
/// most 16 bytes of overhead and round up to a 16-byte multiple.
fn allocated(size: usize) -> usize {
    match size {
        0 => 0,
        size => (size + 16).next_multiple_of(16),
    }
}
