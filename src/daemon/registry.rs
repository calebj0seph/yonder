//! The registry, which holds every sync of this client.
//!
//! It is one small JSON file that we replace as a whole. The [cache](crate::sync::scan) of each sync can be
//! rebuilt and has a file of its own. The registry cannot, so it stays readable for people.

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

pub struct Registry {
    path: PathBuf,
    content: Content,
    sightings: Sightings,
}

/// The syncs in which somebody has found a `.yonderignore`, and that is not stored yet. The next change of the
/// registry stores it. A watcher adds to this without a wait for the registry or the disk.
#[derive(Clone, Default)]
pub struct Sightings(Arc<Mutex<BTreeSet<Id>>>);

impl Sightings {
    pub fn add(&self, sync: &Id) {
        self.0.lock().unwrap().insert(sync.clone());
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Content {
    /// Identifies this client to the servers. It must outlive the daemon, because each data root
    /// belongs to one client.
    client: Id,
    pub syncs: Syncs,
    pub owed_deletions: Vec<OwedDeletion>,
}

pub type Syncs = BTreeMap<SyncName, Sync>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sync {
    pub id: Id,
    pub directory: LocalDirectory,
    /// The servers with the ID of the copy on each. A server that is added again gets another ID, so nothing that
    /// was meant for the old copy can reach the new one.
    pub servers: BTreeMap<ServerName, Id>,
    pub direction: Direction,
    pub state: SyncState,
    /// Whether somebody has found a `.yonderignore` in the directory. If the file then goes away, nothing is
    /// copied until it is back or `yonder flush --without-ignore-file` clears this.
    pub has_seen_ignore_file: bool,
    /// The copies of another sync from which a new one takes the files that both have, for the servers to which no
    /// flush has succeeded yet. The other sync can be deleted, and another one can have its name.
    pub base: BTreeMap<ServerName, SyncKey>,
    /// The paths that flushes to each server restored and that no command has shown yet.
    pub unseen: BTreeMap<ServerName, Unseen>,
}

/// The number of paths that a copy can have in [`Unseen`].
pub const MAX_UNSEEN: usize = 10_000;

/// Paths that a user still has to learn about.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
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

/// A copy of a sync that this client has deleted, and that the server still has.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwedDeletion {
    pub key: SyncKey,
    pub directory: LocalDirectory,
    pub server: ServerName,
    /// How the configuration led to the server when the client deleted the copy. The name can lead to another
    /// machine later, which owes nothing.
    pub route: Route,
}

/// The copies on servers that are no orphans.
#[derive(Default)]
pub struct KnownCopies {
    /// The IDs of the copies of the syncs. A server can have got another name, or have two, so such a copy is
    /// known on every server.
    pub synced: BTreeSet<Id>,
    /// The copies that servers still have to delete.
    pub owed: BTreeSet<(Id, ServerName)>,
}

impl KnownCopies {
    pub fn has(&self, id: &Id, server: &ServerName) -> bool {
        self.synced.contains(id) || self.owed.contains(&(id.clone(), server.clone()))
    }
}

/// The side whose changes a sync carries to the other side.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Direction {
    ClientToServer,
}

/// What the user last asked of a sync.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SyncState {
    /// The daemon watches the directory and copies changes by itself.
    Started,
    /// Only `yonder flush` copies changes.
    StartedWithoutWatching,
    Stopped,
}

/// Identifies a sync on this machine. A server knows only the [`SyncKey`] of its copy, which has another ID.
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
    /// Returns a sync to change, unless another one has its name now.
    pub fn sync_mut(&mut self, key: &LocalKey) -> Option<&mut Sync> {
        let sync = self.syncs.get_mut(&key.name);
        sync.filter(|sync| sync.id == key.id)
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

    /// Whether a flush copies the sync.
    pub fn is_started(self) -> bool {
        match self {
            Self::Started | Self::StartedWithoutWatching => true,
            Self::Stopped => false,
        }
    }
}

impl Registry {
    /// Reads the registry. A file that does not exist holds no syncs, and a damaged one gives
    /// [`io::ErrorKind::InvalidData`].
    pub fn open(path: PathBuf) -> io::Result<Self> {
        let content = match fs::read(&path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Content {
                client: Id::random(),
                syncs: Syncs::new(),
                owed_deletions: Vec::new(),
            },
            bytes => serde_json::from_slice(&bytes?)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?,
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

    /// Returns a sync, unless another one has its name now.
    pub fn sync(&self, key: &LocalKey) -> Option<&Sync> {
        let sync = self.syncs().get(&key.name);
        sync.filter(|sync| sync.id == key.id)
    }

    pub fn owed_deletions(&self) -> &[OwedDeletion] {
        &self.content.owed_deletions
    }

    pub fn known_copies(&self) -> KnownCopies {
        let owed = self.owed_deletions().iter();
        let owed = owed.map(|owed| (owed.key.id.clone(), owed.server.clone()));
        let synced = self.syncs().values().flat_map(|sync| sync.servers.values());
        KnownCopies {
            synced: synced.cloned().collect(),
            owed: owed.collect(),
        }
    }

    pub fn sightings(&self) -> &Sightings {
        &self.sightings
    }

    /// Whether somebody has found a `.yonderignore` in the directory of a sync, also if that is not stored.
    pub fn has_seen_ignore_file(&self, key: &LocalKey) -> bool {
        self.sightings.0.lock().unwrap().contains(&key.id) || self.has_stored_ignore_file(key)
    }

    fn has_stored_ignore_file(&self, key: &LocalKey) -> bool {
        self.sync(key).is_some_and(|sync| sync.has_seen_ignore_file)
    }

    /// Notes that somebody has found a `.yonderignore`. After an error, the registry still knows it until the
    /// daemon ends, and the next change stores it.
    pub fn note_ignore_file(&mut self, key: &LocalKey) -> io::Result<()> {
        self.sightings.add(&key.id);
        self.store_sighting(key)
    }

    /// Stores that a watcher has found a `.yonderignore`, unless the user has gone on without the file since.
    pub fn store_sighting(&mut self, key: &LocalKey) -> io::Result<()> {
        // Mostly, it is stored already.
        if self.has_stored_ignore_file(key) || !self.has_seen_ignore_file(key) {
            return Ok(());
        }
        self.change(|_| ())
    }

    /// Notes the paths that a flush has restored, and returns all that no command has shown yet. When this
    /// cannot store the new ones, only the returned list has them.
    pub fn add_unseen(
        &mut self,
        key: &LocalKey,
        server: &ServerName,
        restored: Vec<String>,
    ) -> PathList {
        let stored = self.sync(key).and_then(|sync| sync.unseen.get(server));
        let mut unseen = stored.cloned().unwrap_or_default();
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
            warn!("could not store what a flush restored: {error}");
        }
        list
    }

    /// Changes the content, and returns when the change is on the disk. After an error the content is the
    /// same as before, and the next change replaces whatever reached the disk.
    pub fn change(&mut self, change: impl FnOnce(&mut Content)) -> io::Result<()> {
        let mut content = self.content.clone();
        // A watcher can add another one meanwhile.
        let stored = self.sightings.0.lock().unwrap().clone();
        for sync in content.syncs.values_mut() {
            sync.has_seen_ignore_file |= stored.contains(&sync.id);
        }
        change(&mut content);
        replace(&self.path, &serde_json::to_vec_pretty(&content)?)?;
        self.content = content;
        self.sightings
            .0
            .lock()
            .unwrap()
            .retain(|sync| !stored.contains(sync));
        Ok(())
    }
}
