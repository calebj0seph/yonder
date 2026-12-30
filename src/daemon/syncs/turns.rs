//! Concurrency coordination for commands and flushes on a sync.
//!
//! Commands that create, stop, start or delete a sync take an exclusive turn and wait until active
//! flushes and other turn-taking commands (such as status, verify and exec) finish. Those shared operations
//! run concurrently, except that flushes to the same server copy take turns so a slow or unreachable server
//! does not hold up flushes to other servers.
//!
//! Automatic flushes also take turns per copy and yield to commands, leaving any remaining work for the
//! command or the next automatic flush.

use std::{
    collections::{BTreeMap, VecDeque},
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
    ipc::sync::Watching,
    sync::{id::Id, scan::ScanError},
};

#[cfg(test)]
mod tests;

/// Target maximum number of unwatched copies whose server index we cache in memory. An index of 20,000
/// files takes about 3 MB, and evicting one only costs fetching it from the server on the next flush.
const MAX_KNOWN: usize = 16;

#[derive(Default)]
pub struct Turns {
    /// Keyed by sync ID so a task waiting on a deleted sync never touches a newer sync with the same name.
    syncs: Mutex<BTreeMap<Id, Arc<SyncTurns>>>,
    /// Unwatched copies with a cached server index, ordered from least to most recently flushed.
    cached_copies: Mutex<VecDeque<Weak<ServerCopy>>>,
}

#[derive(Default)]
pub struct SyncTurns {
    sync: Arc<RwLock<()>>,
    /// Exclusive commands currently running on this sync or waiting for a [`LoneTurn`].
    pub lone_commands: Claims,
    /// Command scans currently running or waiting to run on this sync.
    pub command_scans: Claims,
    /// Held during a scan, because two scans cannot use the cache concurrently.
    pub scan: Arc<tokio::sync::Mutex<Option<LastScan>>>,
    copies: Mutex<BTreeMap<ServerName, Arc<ServerCopy>>>,
    pub changes: Arc<Changes>,
    pub watching: watch::Sender<Watching>,
    pub root: WatchedRoot,
}

/// Exclusive turn on a sync, blocking flushes and other turn-taking commands until dropped.
pub struct LoneTurn {
    _turn: OwnedRwLockWriteGuard<()>,
    _claim: Claim,
}

/// Per-server coordination state for one copy of a sync.
#[derive(Default)]
pub struct ServerCopy {
    /// Cached server index for this copy. A flush (or verification) holds the lock until it finishes.
    pub known: tokio::sync::Mutex<Option<KnownIndex>>,
    /// Number of flushes currently running or waiting for their turn on this copy.
    flush_count: AtomicUsize,
    /// Command-initiated flushes currently running or waiting on this copy.
    pub commands: Claims,
    copied: Mutex<Option<Copied>>,
    /// Wakes automatic flushes when the server may have recreated the sync.
    pub repaired: Notify,
    pub automatic: Mutex<History>,
    pub postponed: Mutex<Postponed>,
}

/// Last scan change count confirmed copied to this server over one connection. A new connection can lead to
/// a different machine or data root.
struct Copied {
    /// Local [`Changes`] count at the start of the scan that the flush copied.
    change_count: u64,
    primary: Weak<Primary>,
    at: Instant,
}

/// Server index reported by the last comparison over one connection. Only this client modifies the server's
/// index over that connection, and if it is wrong anyway, the next comparison detects it.
pub struct KnownIndex {
    primary: Weak<Primary>,
    pub index: ServerIndex,
}

impl KnownIndex {
    /// Returns the cached index if it came from `primary`.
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

    /// Looks up existing turns for `sync` without creating an entry if none exists.
    pub fn find(&self, sync: &Id) -> Option<Arc<SyncTurns>> {
        self.syncs.lock().unwrap().get(sync).cloned()
    }

    /// Removes all coordination state for a deleted sync.
    pub fn forget(&self, sync: &Id) {
        self.syncs.lock().unwrap().remove(sync);
    }

    /// Caches `index` for `copy`, and if more than [`MAX_KNOWN`] unwatched indexes are cached, evicts the
    /// least recently flushed one that is not locked. Watched syncs do not count towards the limit and stay
    /// cached until [`SyncTurns::forget_automatic`].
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

        let mut all = self.cached_copies.lock().unwrap();
        all.retain(|other| {
            other
                .upgrade()
                .is_some_and(|other| !Arc::ptr_eq(&other, copy))
        });

        if is_watched {
            return;
        }

        all.push_back(Arc::downgrade(copy));
        if all.len() > MAX_KNOWN {
            // Skip copies whose `known` lock is held (including this one), leaving them in the queue.
            let oldest = all.iter().position(|copy| {
                copy.upgrade().is_none_or(|copy| {
                    let known = copy.known.try_lock();
                    known.map(|mut known| *known = None).is_ok()
                })
            });
            if let Some(oldest) = oldest {
                all.remove(oldest);
            }
        }
    }
}

impl SyncTurns {
    /// Opens the sync's local directory. If the directory is no longer in place, reports that to the watch
    /// in case the watcher missed it.
    pub fn open_root(
        &self,
        directory: &LocalDirectory,
    ) -> Result<Option<OpenDirectory>, ScanError> {
        let root = directory.open().map_err(ScanError::Root)?;
        if root.is_none() {
            self.changes.report_missing_root();
        }

        Ok(root)
    }

    /// Waits for an exclusive turn on the sync, blocking flushes and other turn-taking commands until
    /// dropped. Signals automatic flushes and abandoned command flushes to yield.
    pub async fn alone(&self) -> LoneTurn {
        let claim = self.lone_commands.claim();
        LoneTurn {
            _turn: Arc::clone(&self.sync).write_owned().await,
            _claim: claim,
        }
    }

    /// Immediately takes the first exclusive turn on a newly registered sync that no other task can see yet.
    pub fn first(&self) -> LoneTurn {
        LoneTurn {
            _turn: Arc::clone(&self.sync)
                .try_write_owned()
                .expect("nobody else knows the sync"),
            _claim: self.lone_commands.claim(),
        }
    }

    /// Takes a shared turn on the sync, waiting until no exclusive command holds it.
    pub async fn shared(&self) -> OwnedRwLockReadGuard<()> {
        Arc::clone(&self.sync).read_owned().await
    }

    pub fn copy(&self, server: &ServerName) -> Arc<ServerCopy> {
        let mut copies = self.copies.lock().unwrap();
        Arc::clone(copies.entry(server.clone()).or_default())
    }

    /// Clears cached server state for `server` because it may now hold an empty sync directory, forcing the
    /// next flush to compare and waking automatic flushes. Only the holder of a [`LoneTurn`] may call this.
    pub fn start_empty(&self, server: &ServerName) {
        let copy = self.copy(server);
        *copy.known.try_lock().expect("no flush runs") = None;
        copy.forget_copied();
        *copy.postponed.lock().unwrap() = Postponed::default();
        copy.repaired.notify_one();
    }

    /// Clears all cached server indexes, automatic-flush history and postponed files for this sync. Only the
    /// holder of a [`LoneTurn`] may call this.
    pub fn forget_automatic(&self) {
        for copy in self.copies.lock().unwrap().values() {
            *copy.known.try_lock().expect("no flush runs") = None;
            *copy.automatic.lock().unwrap() = History::default();
            *copy.postponed.lock().unwrap() = Postponed::default();
        }
    }
}

impl ServerCopy {
    pub fn is_flushing(&self) -> bool {
        self.flush_count.load(Ordering::Relaxed) > 0
    }

    /// Increments the active flush count until the returned [`Flushing`] guard is dropped.
    pub fn start_flush(self: &Arc<Self>) -> Flushing {
        self.flush_count.fetch_add(1, Ordering::Relaxed);
        Flushing(Arc::clone(self))
    }

    /// Returns the [`Changes`] count known to have been copied over `current`, or `0` if unknown or from an
    /// earlier connection.
    pub fn copied(&self, current: Option<&Arc<Primary>>) -> u64 {
        let copied = self.copied.lock().unwrap();
        let known = copied.as_ref().filter(|copied| {
            current
                .is_some_and(|current| std::ptr::eq(copied.primary.as_ptr(), Arc::as_ptr(current)))
        });
        known.map_or(0, |copied| copied.change_count)
    }

    /// Returns when a flush last brought this server copy up to date (or confirmed it already was).
    pub fn compared_at(&self) -> Option<Instant> {
        self.copied.lock().unwrap().as_ref().map(|copied| copied.at)
    }

    /// Clears the recorded copied state so the watcher flushes again even without new local change events.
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
