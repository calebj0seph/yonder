//! What commands ask about syncs, and what the daemon answers.

use std::{collections::BTreeSet, path::PathBuf};

use serde::{Deserialize, Serialize};

use crate::{
    config::ServerName,
    daemon::registry::Direction,
    error::CliError,
    sync::{id::Id, name::SyncName, scan::LeftOut},
};

/// A request about syncs. The daemon answers with a `Result`, whose value depends on the request
/// and whose error is a [`CliError`].
///
/// The daemon finishes a request even when the command goes away in the middle.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SyncRequest {
    /// Returns a [`SyncReport`].
    Create {
        name: SyncName,
        /// An absolute path, because the daemon has another working directory.
        directory: PathBuf,
        servers: BTreeSet<ServerName>,
    },
    /// Returns [`Reports`] of every sync, including those that only a server knows.
    List,
    /// Compares the files of one sync with those on its servers. Returns [`Reports`] with that sync.
    Status { name: SyncName },
    /// Returns nothing.
    Stop { name: SyncName },
    /// Returns nothing.
    Start { name: SyncName },
    /// Returns a [`Deletion`].
    Delete {
        name: SyncName,
        /// Goes on when a server cannot be reached.
        skips_unreachable: bool,
        is_confirmed: bool,
    },
    /// Deletes a sync that only a server knows. Returns a [`Deletion`].
    DeleteOrphan {
        name: SyncName,
        server: ServerName,
        is_confirmed: bool,
    },
    /// Returns the sync's directory on a server. The server can be left out when there is only one.
    Path {
        name: SyncName,
        server: Option<ServerName>,
    },
    /// Says that a command has just reached a server or removed it from the configuration. The daemon
    /// then forgets a failure to connect, and closes the connection to a removed server. Returns
    /// the names of the syncs that use the server.
    ServerChanged { server: ServerName },
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Reports {
    pub syncs: Vec<SyncReport>,
    /// Why a server did not answer, or could not say which files it has.
    pub unavailable_servers: Vec<UnavailableServer>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct UnavailableServer {
    pub server: ServerName,
    pub error: CliError,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SyncReport {
    pub name: SyncName,
    pub id: Id,
    /// Missing for an orphan, because only the client that created a sync knows this.
    pub directory: Option<String>,
    pub direction: Option<Direction>,
    /// Missing unless the request was [`SyncRequest::Status`] and the directory is in place.
    pub local_files: Option<LocalFiles>,
    pub servers: Vec<ServerReport>,
}

/// What a sync covers on this machine.
#[derive(Debug, Serialize, Deserialize)]
pub struct LocalFiles {
    /// The number of files and symlinks, without directories.
    pub count: usize,
    /// In bytes.
    pub size: u64,
    /// Whether there is a `.yonderignore`.
    pub has_ignore_file: bool,
    /// What Yonder does not sync, apart from what `.yonderignore` leaves out.
    pub left_out: Vec<LeftOut>,
}

/// A sync on one server.
#[derive(Debug, Serialize, Deserialize)]
pub struct ServerReport {
    pub server: ServerName,
    pub state: State,
    /// The directory on the server, when the server has answered and has the directory.
    pub path: Option<String>,
    /// Missing unless the files were compared.
    pub differences: Option<DifferentPaths>,
}

/// The paths that differ, as [`compare`](crate::sync::compare) describes them. Those of directories end
/// with `/`. In `change`, that says what the path is on the client. `keep` has everything that stays on
/// the server, with the directories that hold it.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DifferentPaths {
    pub create: Vec<String>,
    pub change: Vec<String>,
    pub remove: Vec<String>,
    pub keep: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum State {
    /// The server has the sync.
    Connected,
    Disconnected,
    /// The server answers and does not have the sync or its directory.
    NotCreated,
    Stopped,
    Deleting,
    /// The server has the sync, and has lost its list of the files that Yonder copied. Only
    /// [`SyncRequest::Status`] finds this out.
    IndexLost,
    /// The directory on the client is missing, or another one is in its place.
    LocalRootMissing,
    /// A server has the sync, and this client does not know it.
    Orphan,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Deletion {
    /// The directories that this request deleted. An earlier one can have deleted others.
    pub deleted: Vec<RemoteDirectory>,
    /// The servers that could not be reached, which may still have the sync.
    pub skipped: Vec<ServerName>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RemoteDirectory {
    pub server: ServerName,
    pub path: String,
}
