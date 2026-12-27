//! Which commands for a sync wait for each other.
//!
//! A command that creates, stops, starts or deletes a sync waits until no other command works on it.
//! The others run at the same time, except that the flushes to one server take turns. A server that is
//! slow or gone therefore does not hold up a flush to another one.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};

use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

use super::scan::LastScan;
use crate::{
    config::ServerName,
    daemon::primary::Primary,
    ipc::flush::PathList,
    sync::{index::Index, name::SyncName},
};

#[cfg(test)]
mod tests;

/// The number of copies whose index we keep. One for 20,000 files takes about 3 MB, and a flush without
/// it only has to get it from the server again.
const MAX_KNOWN: usize = 16;

#[derive(Default)]
pub struct Turns {
    syncs: Mutex<BTreeMap<SyncName, Arc<SyncTurns>>>,
    /// The copies that know their index. The one that was flushed last comes last.
    known: Mutex<VecDeque<Arc<ServerCopy>>>,
}

#[derive(Default)]
pub struct SyncTurns {
    sync: Arc<RwLock<()>>,
    /// Held during a scan, because two scans cannot use the cache at the same time.
    pub scan: Arc<tokio::sync::Mutex<Option<LastScan>>>,
    copies: Mutex<BTreeMap<ServerName, Arc<ServerCopy>>>,
}

/// The copy of a sync on a server.
#[derive(Default)]
pub struct ServerCopy {
    /// What we know of the server's index. A flush holds the lock until it ends.
    pub known: tokio::sync::Mutex<Option<KnownIndex>>,
    /// The paths that flushes restored and that no command has got yet.
    pub unseen: Mutex<Unseen>,
    /// The number of flushes that run or wait for their turn.
    flush_count: AtomicUsize,
}

/// The number of paths that a copy can have in [`Unseen`].
pub const MAX_UNSEEN: usize = 10_000;

/// Paths that a user still has to learn about.
#[derive(Clone, Default)]
pub struct Unseen {
    paths: BTreeSet<String>,
    /// The number of paths for which there was no space.
    more_count: usize,
}

impl Unseen {
    pub fn add(&mut self, paths: impl IntoIterator<Item = String>) {
        for path in paths {
            if self.paths.len() < MAX_UNSEEN {
                self.paths.insert(path);
            } else if !self.paths.contains(&path) {
                self.more_count += 1;
            }
        }
    }

    pub fn list(&self) -> PathList {
        PathList {
            count: self.paths.len() + self.more_count,
            paths: self.paths.iter().cloned().collect(),
        }
    }

    /// Forgets what a list had.
    pub fn remove(&mut self, seen: &PathList) {
        for path in &seen.paths {
            self.paths.remove(path);
        }
        let more_count = seen.count.saturating_sub(seen.paths.len());
        self.more_count = self.more_count.saturating_sub(more_count);
    }
}

/// The server's index as its last answer to a comparison said. Only this client changes it, over one
/// connection. If it is wrong all the same, the next comparison shows that.
pub struct KnownIndex {
    primary: Weak<Primary>,
    index: Arc<Index>,
}

impl KnownIndex {
    /// Returns the index if it is known from this connection.
    pub fn from(self, primary: &Arc<Primary>) -> Option<Arc<Index>> {
        let is_same = std::ptr::eq(self.primary.as_ptr(), Arc::as_ptr(primary));
        is_same.then_some(self.index)
    }
}

impl Turns {
    pub fn of(&self, name: &SyncName) -> Arc<SyncTurns> {
        let mut syncs = self.syncs.lock().unwrap();
        Arc::clone(syncs.entry(name.clone()).or_default())
    }

    /// Keeps the index of a copy, and drops that of the copy that was flushed the longest time ago when
    /// there are too many.
    pub fn keep(
        &self,
        copy: &Arc<ServerCopy>,
        known: &mut Option<KnownIndex>,
        primary: &Arc<Primary>,
        index: Arc<Index>,
    ) {
        *known = Some(KnownIndex {
            primary: Arc::downgrade(primary),
            index,
        });
        let mut all = self.known.lock().unwrap();
        all.retain(|other| !Arc::ptr_eq(other, copy));
        all.push_back(Arc::clone(copy));
        if all.len() > MAX_KNOWN {
            // One that is in use, such as this one, keeps its place in the list.
            let oldest = all.iter().position(|copy| {
                let known = copy.known.try_lock();
                known.map(|mut known| *known = None).is_ok()
            });
            oldest.map(|oldest| all.remove(oldest));
        }
    }
}

impl SyncTurns {
    /// Waits until no other command works on the sync, and holds up the later ones.
    pub async fn alone(&self) -> OwnedRwLockWriteGuard<()> {
        Arc::clone(&self.sync).write_owned().await
    }

    /// Waits until no command changes the sync itself.
    pub async fn shared(&self) -> OwnedRwLockReadGuard<()> {
        Arc::clone(&self.sync).read_owned().await
    }

    pub fn copy(&self, server: &ServerName) -> Arc<ServerCopy> {
        let mut copies = self.copies.lock().unwrap();
        Arc::clone(copies.entry(server.clone()).or_default())
    }

    /// Forgets the copies of a sync that was deleted.
    pub fn forget_copies(&self) {
        self.copies.lock().unwrap().clear();
    }
}

impl ServerCopy {
    pub fn is_flushing(&self) -> bool {
        self.flush_count.load(Ordering::Relaxed) > 0
    }

    /// Counts a flush until the result is dropped.
    pub fn start_flush(self: &Arc<Self>) -> Flushing {
        self.flush_count.fetch_add(1, Ordering::Relaxed);
        Flushing(Arc::clone(self))
    }
}

pub struct Flushing(Arc<ServerCopy>);

impl Drop for Flushing {
    fn drop(&mut self) {
        self.0.flush_count.fetch_sub(1, Ordering::Relaxed);
    }
}
