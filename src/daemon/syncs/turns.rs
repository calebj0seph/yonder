//! Which commands for a sync wait for each other.
//!
//! A command that creates, stops, starts or deletes a sync waits until no other command works on it.
//! The others run at the same time, except that the flushes to one server take turns. A server that is
//! slow or gone therefore does not hold up a flush to another one.
//!
//! Automatic flushes take turns too, and give way to commands. What they left is done by the command, or
//! by the next automatic flush.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};

use tokio::{
    sync::{Notify, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, watch},
    time::Instant,
};

use super::{
    claims::{Claim, Claims},
    flush::postponed::Postponed,
    scan::LastScan,
    watch::{changes::Changes, history::History, root::WatchedRoot},
};
use crate::{
    config::ServerName,
    daemon::{
        local::{LocalDirectory, OpenDirectory},
        primary::{Primary, ServerIndex},
    },
    ipc::{flush::PathList, sync::Watching},
    sync::{id::Id, scan::ScanError},
};

#[cfg(test)]
mod tests;

/// The number of copies whose index we keep, apart from those of watched syncs. One for 20,000 files takes
/// about 3 MB, and a flush without it only has to get it from the server again.
const MAX_KNOWN: usize = 16;

#[derive(Default)]
pub struct Turns {
    /// By the ID, so that nobody who waited for a sync works with another one that has got the name.
    syncs: Mutex<BTreeMap<Id, Arc<SyncTurns>>>,
    /// The copies that know their index. The one that was flushed last comes last.
    known: Mutex<VecDeque<Weak<ServerCopy>>>,
}

#[derive(Default)]
pub struct SyncTurns {
    sync: Arc<RwLock<()>>,
    /// The commands that work on the sync alone, or wait for that.
    pub lone_commands: Claims,
    /// The scans for commands that run or wait.
    pub command_scans: Claims,
    /// Held during a scan, because two scans cannot use the cache at the same time.
    pub scan: Arc<tokio::sync::Mutex<Option<LastScan>>>,
    copies: Mutex<BTreeMap<ServerName, Arc<ServerCopy>>>,
    pub changes: Arc<Changes>,
    pub watching: watch::Sender<Watching>,
    pub root: WatchedRoot,
}

/// Keeps every other command away from a sync.
pub struct LoneTurn {
    _turn: OwnedRwLockWriteGuard<()>,
    _claim: Claim,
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
    /// Those among them that a command asked for.
    pub commands: Claims,
    copied: Mutex<Option<Copied>>,
    /// Tells the automatic flushes that a failure may have gone, because the server has the sync again.
    pub repaired: Notify,
    pub automatic: Mutex<History>,
    pub postponed: Mutex<Postponed>,
}

/// What a server has, as an answer over one connection said. After another connection, the server can be
/// another machine or have another data root.
struct Copied {
    /// The number of [`Changes`].
    change_count: u64,
    primary: Weak<Primary>,
    at: Instant,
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
    pub index: ServerIndex,
}

impl KnownIndex {
    /// Returns the index if it is known from this connection.
    pub fn from(self, primary: &Arc<Primary>) -> Option<ServerIndex> {
        let is_same = std::ptr::eq(self.primary.as_ptr(), Arc::as_ptr(primary));
        is_same.then_some(self.index)
    }
}

impl Turns {
    pub fn of(&self, sync: &Id) -> Arc<SyncTurns> {
        let mut syncs = self.syncs.lock().unwrap();
        Arc::clone(syncs.entry(sync.clone()).or_default())
    }

    /// Returns the turns of a sync that something has used. This adds nothing for a sync that is gone.
    pub fn find(&self, sync: &Id) -> Option<Arc<SyncTurns>> {
        self.syncs.lock().unwrap().get(sync).cloned()
    }

    /// Forgets everything about a sync that is gone.
    pub fn forget(&self, sync: &Id) {
        self.syncs.lock().unwrap().remove(sync);
    }

    /// Keeps the index of a copy, and drops that of the copy that was flushed the longest time ago when
    /// there are too many. Those of watched syncs do not count, and stay until
    /// [`SyncTurns::forget_automatic`].
    pub fn keep(
        &self,
        copy: &Arc<ServerCopy>,
        known: &mut Option<KnownIndex>,
        primary: &Arc<Primary>,
        index: ServerIndex,
        is_watched: bool,
    ) {
        *known = Some(KnownIndex {
            primary: Arc::downgrade(primary),
            index,
        });
        let mut all = self.known.lock().unwrap();
        all.retain(|other| {
            let other = other.upgrade();
            other.is_some_and(|other| !Arc::ptr_eq(&other, copy))
        });
        if is_watched {
            return;
        }
        all.push_back(Arc::downgrade(copy));
        if all.len() > MAX_KNOWN {
            // One that is in use, such as this one, keeps its place in the list.
            let oldest = all.iter().position(|copy| {
                copy.upgrade().is_none_or(|copy| {
                    let known = copy.known.try_lock();
                    known.map(|mut known| *known = None).is_ok()
                })
            });
            oldest.map(|oldest| all.remove(oldest));
        }
    }
}

impl SyncTurns {
    /// Opens the directory of the sync. If it is not in its place, the watch learns that too, because it can
    /// have missed it.
    pub fn open_root(
        &self,
        directory: &LocalDirectory,
    ) -> Result<Option<OpenDirectory>, ScanError> {
        let root = directory.open();
        let root = root.map_err(|error| ScanError::Root(error.to_string()))?;
        if root.is_none() {
            self.changes.report_missing_root();
        }
        Ok(root)
    }

    /// Waits until no other command works on the sync, and holds up the later ones. This interrupts
    /// automatic flushes.
    pub async fn alone(&self) -> LoneTurn {
        let claim = self.lone_commands.claim();
        LoneTurn {
            _turn: Arc::clone(&self.sync).write_owned().await,
            _claim: claim,
        }
    }

    /// Returns the turn of a sync that nobody else knows yet.
    pub fn first(&self) -> LoneTurn {
        let turn = Arc::clone(&self.sync).try_write_owned();
        LoneTurn {
            _turn: turn.expect("nobody else knows the sync"),
            _claim: self.lone_commands.claim(),
        }
    }

    /// Waits until no command changes the sync itself.
    pub async fn shared(&self) -> OwnedRwLockReadGuard<()> {
        Arc::clone(&self.sync).read_owned().await
    }

    pub fn copy(&self, server: &ServerName) -> Arc<ServerCopy> {
        let mut copies = self.copies.lock().unwrap();
        Arc::clone(copies.entry(server.clone()).or_default())
    }

    /// Notes that a server can have got an empty directory for the sync, so that a flush has to look. Only
    /// the holder of a [`LoneTurn`] may call this.
    pub fn start_empty(&self, server: &ServerName) {
        let copy = self.copy(server);
        *copy.known.try_lock().expect("no flush runs") = None;
        copy.forget_copied();
        *copy.postponed.lock().unwrap() = Postponed::default();
        copy.repaired.notify_one();
    }

    /// Forgets the server's indexes, and what automatic flushes did. Only the holder of a [`LoneTurn`] may
    /// call this.
    pub fn forget_automatic(&self) {
        for copy in self.copies.lock().unwrap().values() {
            let known = copy.known.try_lock();
            *known.expect("no flush runs") = None;
            *copy.automatic.lock().unwrap() = History::default();
            *copy.postponed.lock().unwrap() = Postponed::default();
        }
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

    /// Returns the number of changes of the sync that the server has, as far as we know. `current` is the
    /// connection to the server now.
    pub fn copied(&self, current: Option<&Arc<Primary>>) -> u64 {
        let copied = self.copied.lock().unwrap();
        let known = copied.as_ref().filter(|copied| {
            current
                .is_some_and(|current| std::ptr::eq(copied.primary.as_ptr(), Arc::as_ptr(current)))
        });
        known.map_or(0, |copied| copied.change_count)
    }

    /// Returns when a flush last found or made the server equal.
    pub fn compared_at(&self) -> Option<Instant> {
        self.copied.lock().unwrap().as_ref().map(|copied| copied.at)
    }

    /// Notes that the server lacks something, although no change was reported.
    pub fn forget_copied(&self) {
        *self.copied.lock().unwrap() = None;
    }

    /// Notes that a flush has brought the server up to date.
    pub fn has_copied(&self, change_count: u64, primary: &Arc<Primary>) {
        *self.copied.lock().unwrap() = Some(Copied {
            change_count,
            primary: Arc::downgrade(primary),
            at: Instant::now(),
        });
    }
}

pub struct Flushing(Arc<ServerCopy>);

impl Drop for Flushing {
    fn drop(&mut self) {
        self.0.flush_count.fetch_sub(1, Ordering::Relaxed);
    }
}
