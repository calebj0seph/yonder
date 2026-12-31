//! Persistent registry holding every sync known to this client.
//!
//! Stored as one small JSON file replaced as a whole. Each sync's scan [cache](crate::sync::scan) can be
//! rebuilt and lives in its own file, whereas the registry cannot be rebuilt and stays human-readable.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use serde::{Deserialize, Serialize};
use tracing::warn;

use super::local::LocalDirectory;
use crate::{
    config::{Route, ServerName},
    ipc::flush::PathList,
    protocol::message::SyncKey,
    replace::replace,
    sync::{id::Id, name::SyncName},
};

#[cfg(test)]
mod tests;

/// Version of the file's structure. After the first release, raise it whenever an older version of Yonder would
/// misread the file or lose something from it.
const FORMAT: u32 = 1;

/// The part of the file that every version of Yonder can read.
#[derive(Deserialize)]
struct Header {
    format: u32,
}

/// Reason the registry could not be opened.
#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("the file is damaged: {0}")]
    Damaged(#[from] serde_json::Error),
    #[error(
        "a newer version of Yonder has used this file (it has format {0}, and this version only knows \
         format {FORMAT})"
    )]
    TooNew(u32),
}

pub struct Registry {
    path: PathBuf,
    content: Content,
    sightings: Sightings,
}

/// Sync IDs where a `.yonderignore` file has been seen but not yet persisted. Recorded on the next registry
/// write so a watcher can note a sighting without waiting on the registry lock or disk.
#[derive(Clone, Default)]
pub struct Sightings(Arc<Mutex<BTreeSet<Id>>>);

impl Sightings {
    pub fn add(&self, sync: &Id) {
        self.0.lock().unwrap().insert(sync.clone());
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Content {
    /// Always [`FORMAT`]. Comes first so that people who open the file see it.
    format: u32,

    /// Identifies this client to servers. Must persist across daemon restarts because each data root belongs
    /// to one client.
    client: Id,

    pub syncs: Syncs,
    pub owed_deletions: Vec<OwedDeletion>,
}

pub type Syncs = BTreeMap<SyncName, Sync>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sync {
    pub id: Id,
    pub directory: LocalDirectory,

    /// Servers and the copy ID on each. Re-adding a server assigns a new copy ID so requests meant for an old
    /// copy cannot affect the new one.
    pub servers: BTreeMap<ServerName, Id>,

    pub direction: Direction,
    pub state: SyncState,

    /// Whether the remote copies stay when the local directory is deleted while it is watched.
    pub keeps_remote: bool,

    /// Whether a `.yonderignore` file has been seen in the local directory. If it disappears later, Yonder
    /// stops copying until the file returns or `yonder flush --without-ignore-file` clears this flag.
    pub has_seen_ignore_file: bool,

    /// Base sync copies from which servers can copy matching files until a flush succeeds with no failed
    /// paths. The base sync may have been deleted since, and a different sync may now reuse its name.
    pub base: BTreeMap<ServerName, SyncKey>,

    /// Paths restored by flushes on each server that no command has shown to the user yet.
    pub unseen: BTreeMap<ServerName, Unseen>,
}

/// Maximum number of paths stored explicitly per server copy in [`Unseen`].
pub const MAX_UNSEEN: usize = 10_000;

/// Restored paths not yet reported to the user.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unseen {
    paths: BTreeSet<String>,
    /// Count of additional paths beyond [`MAX_UNSEEN`] that were not stored individually.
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

    /// Removes the paths and overflow count already reported in `seen`.
    pub fn remove(&mut self, seen: &PathList) {
        for path in &seen.paths {
            self.paths.remove(path);
        }

        let seen_more_count = seen.count.saturating_sub(seen.paths.len());
        self.more_count = self.more_count.saturating_sub(seen_more_count);
    }
}

/// Sync copy deleted locally that still needs to be deleted on the server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwedDeletion {
    pub key: SyncKey,
    pub directory: LocalDirectory,
    pub server: ServerName,

    /// Configured route to the server when the copy was deleted. If the server name later points elsewhere,
    /// that other machine does not owe this deletion.
    pub route: Route,
}

/// Server copy IDs that are known to this client and therefore not orphans.
#[derive(Default)]
pub struct KnownCopies {
    /// Copy IDs belonging to registered syncs. Recognised on any server name because a server can be renamed
    /// or configured under more than one name.
    pub synced: BTreeSet<Id>,

    /// The copies that servers still have to delete.
    pub owed: BTreeSet<(Id, ServerName)>,
}

impl KnownCopies {
    pub fn has(&self, id: &Id, server: &ServerName) -> bool {
        self.synced.contains(id) || self.owed.contains(&(id.clone(), server.clone()))
    }
}

/// Direction in which a sync propagates changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Direction {
    ClientToServer,
}

/// Desired running state of a sync as last set by the user.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SyncState {
    /// The daemon watches the directory and copies changes automatically.
    Started,
    /// Only explicit commands (`yonder flush` and `yonder exec`) copy changes.
    StartedWithoutWatching,
    Stopped,
}

/// Identifies a sync locally. Each server knows only its own copy's [`SyncKey`], which has a separate ID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalKey {
    pub name: SyncName,
    pub id: Id,
}

impl Sync {
    pub fn key(&self, name: &SyncName) -> LocalKey {
        LocalKey {
            name: name.clone(),
            id: self.id.clone(),
        }
    }

    /// Returns the key of the copy on one of the servers.
    pub fn copy(&self, name: &SyncName, server: &ServerName) -> SyncKey {
        SyncKey {
            name: name.clone(),
            id: self.servers[server].clone(),
        }
    }
}

impl Content {
    /// Returns a mutable reference to the sync for `key`, or `None` if it was deleted or another sync now has
    /// its name.
    pub fn sync_mut(&mut self, key: &LocalKey) -> Option<&mut Sync> {
        self.syncs
            .get_mut(&key.name)
            .filter(|sync| sync.id == key.id)
    }
}

impl SyncState {
    pub fn started(is_watched: bool) -> Self {
        if is_watched {
            Self::Started
        } else {
            Self::StartedWithoutWatching
        }
    }

    /// Returns whether the sync is started and can be flushed.
    pub fn is_started(self) -> bool {
        match self {
            Self::Started | Self::StartedWithoutWatching => true,
            Self::Stopped => false,
        }
    }
}

impl Registry {
    /// Loads the registry from `path` without writing anything. A missing file starts an empty registry with a
    /// new client ID.
    pub fn open(path: PathBuf) -> Result<Self, OpenError> {
        let content = match fs::read(&path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Content {
                format: FORMAT,
                client: Id::random(),
                syncs: Syncs::new(),
                owed_deletions: Vec::new(),
            },
            bytes => {
                let bytes = bytes?;
                let Header { format } = serde_json::from_slice(&bytes)?;
                if format != FORMAT {
                    return Err(OpenError::TooNew(format));
                }
                serde_json::from_slice(&bytes)?
            }
        };

        Ok(Self {
            path,
            content,
            sightings: Sightings::default(),
        })
    }

    pub fn client(&self) -> &Id {
        &self.content.client
    }

    pub fn syncs(&self) -> &Syncs {
        &self.content.syncs
    }

    /// Returns the sync for `key`, or `None` if it was deleted or another sync now has its name.
    pub fn sync(&self, key: &LocalKey) -> Option<&Sync> {
        self.syncs().get(&key.name).filter(|sync| sync.id == key.id)
    }

    pub fn owed_deletions(&self) -> &[OwedDeletion] {
        &self.content.owed_deletions
    }

    pub fn known_copies(&self) -> KnownCopies {
        let synced = self
            .syncs()
            .values()
            .flat_map(|sync| sync.servers.values())
            .cloned()
            .collect();
        let owed = self
            .owed_deletions()
            .iter()
            .map(|deletion| (deletion.key.id.clone(), deletion.server.clone()))
            .collect();

        KnownCopies { synced, owed }
    }

    pub fn sightings(&self) -> &Sightings {
        &self.sightings
    }

    /// Returns whether a `.yonderignore` has been seen for this sync, even if not yet persisted.
    pub fn has_seen_ignore_file(&self, key: &LocalKey) -> bool {
        self.sightings.0.lock().unwrap().contains(&key.id) || self.has_stored_ignore_file(key)
    }

    fn has_stored_ignore_file(&self, key: &LocalKey) -> bool {
        self.sync(key).is_some_and(|sync| sync.has_seen_ignore_file)
    }

    /// Records that a `.yonderignore` was seen and persists it. If writing fails, the sighting stays in
    /// memory until the daemon stops and is written on the next registry change.
    pub fn note_ignore_file(&mut self, key: &LocalKey) -> io::Result<()> {
        self.sightings.add(&key.id);
        self.store_sighting(key)
    }

    /// Persists a pending `.yonderignore` sighting for `key`, unless it is already stored or no longer
    /// pending (for example because the user continued without the ignore file).
    pub fn store_sighting(&mut self, key: &LocalKey) -> io::Result<()> {
        // Usually the sighting is already persisted.
        if self.has_stored_ignore_file(key) || !self.has_seen_ignore_file(key) {
            return Ok(());
        }

        self.change(|_| ())
    }

    /// Records paths restored by a flush and returns all restored paths not yet shown to the user. If saving
    /// the registry fails, the new paths still appear in the returned list but are not persisted.
    pub fn add_unseen(
        &mut self,
        key: &LocalKey,
        server: &ServerName,
        restored: Vec<String>,
    ) -> PathList {
        let mut unseen = self
            .sync(key)
            .and_then(|sync| sync.unseen.get(server))
            .cloned()
            .unwrap_or_default();
        if restored.is_empty() {
            return unseen.list();
        }

        unseen.add(restored);
        let list = unseen.list();

        let changed = self.change(|content| {
            if let Some(sync) = content.sync_mut(key) {
                sync.unseen.insert(server.clone(), unseen);
            }
        });
        if let Err(error) = changed {
            warn!("could not save the list of files that a flush restored: {error}");
        }

        list
    }

    /// Applies `change` to a copy of the registry and replaces the file on disk. On error, in-memory state
    /// stays unchanged and the next successful write replaces whatever reached disk.
    pub fn change(&mut self, change: impl FnOnce(&mut Content)) -> io::Result<()> {
        let mut content = self.content.clone();

        // Snapshot pending sightings so any sighting added concurrently by a watcher is kept for the next
        // write.
        let pending = self.sightings.0.lock().unwrap().clone();
        for sync in content.syncs.values_mut() {
            sync.has_seen_ignore_file |= pending.contains(&sync.id);
        }

        change(&mut content);
        replace(&self.path, &serde_json::to_vec_pretty(&content)?)?;

        self.content = content;
        self.sightings
            .0
            .lock()
            .unwrap()
            .retain(|sync| !pending.contains(sync));
        Ok(())
    }
}
