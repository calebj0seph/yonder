//! The registry, which holds every sync of this client.
//!
//! It is one small JSON file that we replace as a whole. The indexes of files will be databases of
//! their own, which can be rebuilt. The registry cannot, so it stays readable for people and does
//! not share a file with them.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use serde::{Deserialize, Serialize};

use super::local::LocalDirectory;
use crate::{
    config::ServerName,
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
struct Content {
    /// Identifies this client to the servers. It must outlive the daemon, because each data root
    /// belongs to one client.
    client: Id,
    syncs: Syncs,
}

pub type Syncs = BTreeMap<SyncName, Sync>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sync {
    pub id: Id,
    pub directory: LocalDirectory,
    pub servers: BTreeSet<ServerName>,
    pub direction: Direction,
    pub state: SyncState,
    /// Whether somebody has found a `.yonderignore` in the directory. If the file then goes away, nothing is
    /// copied until it is back or `yonder flush --without-ignore-file` clears this.
    pub has_seen_ignore_file: bool,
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
    /// Some servers may have deleted their directory already.
    Deleting,
}

impl Sync {
    pub fn key(&self, name: &SyncName) -> SyncKey {
        SyncKey {
            name: name.clone(),
            id: self.id.clone(),
        }
    }
}

/// Returns a sync to change, unless another one has its name now.
pub fn sync_mut<'a>(syncs: &'a mut Syncs, key: &SyncKey) -> Option<&'a mut Sync> {
    let sync = syncs.get_mut(&key.name);
    sync.filter(|sync| sync.id == key.id)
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
            Self::Stopped | Self::Deleting => false,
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
    pub fn sync(&self, key: &SyncKey) -> Option<&Sync> {
        let sync = self.syncs().get(&key.name);
        sync.filter(|sync| sync.id == key.id)
    }

    pub fn sightings(&self) -> &Sightings {
        &self.sightings
    }

    /// Whether somebody has found a `.yonderignore` in the directory of a sync, also if that is not stored.
    pub fn has_seen_ignore_file(&self, key: &SyncKey) -> bool {
        self.sightings.0.lock().unwrap().contains(&key.id) || self.has_stored_ignore_file(key)
    }

    fn has_stored_ignore_file(&self, key: &SyncKey) -> bool {
        self.sync(key).is_some_and(|sync| sync.has_seen_ignore_file)
    }

    /// Notes that somebody has found a `.yonderignore`. After an error, the registry still knows it until the
    /// daemon ends, and the next change stores it.
    pub fn note_ignore_file(&mut self, key: &SyncKey) -> io::Result<()> {
        self.sightings.add(&key.id);
        self.store_sighting(key)
    }

    /// Stores that a watcher has found a `.yonderignore`, unless the user has gone on without the file since.
    pub fn store_sighting(&mut self, key: &SyncKey) -> io::Result<()> {
        // Mostly, it is stored already.
        if self.has_stored_ignore_file(key) || !self.has_seen_ignore_file(key) {
            return Ok(());
        }
        self.change(|_| ())
    }

    /// Changes the syncs, and returns when the change is on the disk. After an error the syncs are the
    /// same as before, and the next change replaces whatever reached the disk.
    pub fn change(&mut self, change: impl FnOnce(&mut Syncs)) -> io::Result<()> {
        let mut content = self.content.clone();
        // A watcher can add another one meanwhile.
        let stored = self.sightings.0.lock().unwrap().clone();
        for sync in content.syncs.values_mut() {
            sync.has_seen_ignore_file |= stored.contains(&sync.id);
        }
        change(&mut content.syncs);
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
