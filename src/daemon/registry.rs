//! The registry, which holds every sync of this client.
//!
//! It is one small JSON file that we replace as a whole. The indexes of files will be databases of
//! their own, which can be rebuilt. The registry cannot, so it stays readable for people and does
//! not share a file with them.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::PathBuf,
};

use serde::{Deserialize, Serialize};

use super::local::LocalDirectory;
use crate::{
    config::ServerName,
    replace::replace,
    sync::{id::Id, name::SyncName},
};

#[cfg(test)]
mod tests;

pub struct Registry {
    path: PathBuf,
    content: Content,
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
    Started,
    Stopped,
    /// Some servers may have deleted their directory already.
    Deleting,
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
        Ok(Self { path, content })
    }

    pub fn client(&self) -> &Id {
        &self.content.client
    }

    pub fn syncs(&self) -> &Syncs {
        &self.content.syncs
    }

    /// Changes the syncs, and returns when the change is on the disk. After an error the syncs are the
    /// same as before, and the next change replaces whatever reached the disk.
    pub fn change(&mut self, change: impl FnOnce(&mut Syncs)) -> io::Result<()> {
        let mut content = self.content.clone();
        change(&mut content.syncs);
        replace(&self.path, &serde_json::to_vec_pretty(&content)?)?;
        self.content = content;
        Ok(())
    }
}
