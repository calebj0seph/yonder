//! What commands ask about syncs, and what the daemon answers.

use std::{collections::BTreeSet, path::PathBuf, time::Duration};

use serde::{Deserialize, Serialize};

use crate::{
    config::ServerName,
    daemon::registry::Direction,
    error::CliError,
    sync::{git, id::Id, name::SyncName, path::WirePath, scan::LeftOut},
};

/// A request about syncs. The daemon answers with a `Result`, whose value depends on the request
/// and whose error is a [`CliError`].
///
/// The daemon finishes a request that changes something even when the command goes away in the middle.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SyncRequest {
    /// Returns a [`Creation`].
    Create {
        name: SyncName,
        /// An absolute path, because the daemon has another working directory.
        directory: PathBuf,
        servers: BTreeSet<ServerName>,
        /// Whether the daemon copies changes by itself. An existing sync must not differ in this, unless it
        /// is stopped or this is `true`.
        is_watched: bool,
        /// Another sync, from whose copies the servers take the files that both have.
        base: Option<SyncName>,
        /// The paths to skip in a copy of what Yonder did not put into the base, or `None` without such a copy.
        skipped: Option<Vec<WirePath>>,
    },
    /// Returns [`Reports`] of every sync, including those that only a server knows.
    List,
    /// Compares the files of one sync with those on its servers. Returns [`Reports`] with that sync.
    Status { name: SyncName },
    /// Makes the copies on the servers equal to the directories. Returns a
    /// [`FlushReport`](super::flush::FlushReport), also when a server is not up to date.
    Flush {
        syncs: FlushedSyncs,
        /// The servers to flush to, or none for all servers of each sync.
        servers: BTreeSet<ServerName>,
        /// The longest wait for the result. The flush goes on after it.
        time_limit: Option<Duration>,
    },
    /// Reads every file on both sides. Returns a [`Verification`](super::flush::Verification).
    Verify {
        name: SyncName,
        servers: BTreeSet<ServerName>,
    },
    /// Returns [`Stopped`].
    Stop { name: SyncName },
    /// Returns [`Started`], also when a server cannot be reached.
    Start { name: SyncName, is_watched: bool },
    /// Returns a [`Deletion`].
    Delete {
        name: SyncName,
        /// The servers to delete the sync on, or none for all of them and the sync itself.
        servers: BTreeSet<ServerName>,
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
pub struct Creation {
    pub sync: SyncReport,
    /// Whether the sync did not exist before.
    pub is_new: bool,
    /// The servers that an existing sync did not have before.
    pub added: Vec<ServerName>,
    /// What the copy from the base lacks on each server.
    pub left_out: Vec<(ServerName, Vec<LeftOut>)>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Stopped {
    /// The servers that have not confirmed the last changes, so files can still change there.
    pub unfinished_servers: Vec<ServerName>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Started {
    pub watching: Watching,
    /// The servers to which nothing is copied until they can be reached.
    pub unavailable_servers: Vec<UnavailableServer>,
    /// As in [`Stopped`], for a sync that is not watched any more.
    pub unfinished_servers: Vec<ServerName>,
}

/// The syncs that a flush is for.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FlushedSyncs {
    /// This one, which goes on without the `.yonderignore` that is gone, on all its servers.
    WithoutIgnoreFile(SyncName),
    Named(BTreeSet<SyncName>),
    /// The one whose directory holds this absolute path.
    Around(PathBuf),
    /// All that are started.
    All,
}

impl SyncRequest {
    /// Whether the daemon stops waiting for the answer when the command has gone. A flush that has started then
    /// goes on until a command needs the sync alone.
    pub fn ends_with_command(&self) -> bool {
        match self {
            Self::List
            | Self::Status { .. }
            | Self::Path { .. }
            | Self::Verify { .. }
            | Self::Flush { .. } => true,
            Self::Create { .. }
            | Self::Stop { .. }
            | Self::Start { .. }
            | Self::Delete { .. }
            | Self::DeleteOrphan { .. }
            | Self::ServerChanged { .. } => false,
        }
    }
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
    /// Missing for an orphan and for a sync that Yonder still deletes on a server.
    pub direction: Option<Direction>,
    /// Missing as `direction` is.
    pub watching: Option<Watching>,
    /// Missing unless the request was [`SyncRequest::Status`] and the directory is in place.
    pub local_files: Option<LocalFiles>,
    pub servers: Vec<ServerReport>,
}

/// Whether the daemon notices changes in the directory of a sync, and copies them by itself.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum Watching {
    On,
    /// The daemon has just started, and watches the directory in a moment.
    Starting,
    /// The user wants it so, or the sync is not started.
    #[default]
    Off,
    /// The daemon cannot watch the directory, and tries again from time to time.
    Failed {
        error: CliError,
    },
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
    /// Why Yonder does not know whether some files are executable. It keeps the executable bits that
    /// it copied last.
    pub executable_problem: Option<git::Problem>,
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
    /// Missing until there was one.
    pub automatic_flushes: Option<AutomaticFlushes>,
    /// The reason that the last attempt failed to delete the sync there. Missing in every other state than
    /// [`State::Deleting`].
    pub deletion_error: Option<CliError>,
}

/// The flushes of a sync to one server that no command asked for, since the daemon started or the sync was
/// started.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutomaticFlushes {
    /// Missing when a command has flushed the sync after the last one failed.
    pub last_seconds_ago: Option<u64>,
    /// The reason that the last one failed.
    pub error: Option<CliError>,
    pub flush_count: u64,
    pub sent_files: u64,
    /// The size of the content of these files after the compression.
    pub sent_bytes: u64,
    /// The paths that were sent most often, and at least twice.
    pub most_sent: Vec<SentPath>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SentPath {
    pub path: String,
    /// The path was sent at least so often. The number can be too low after many other paths were sent.
    pub count: u64,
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
    /// As [`Connected`](Self::Connected), and a flush runs or waits for its turn.
    Flushing,
    Disconnected,
    /// The server answers and does not have the sync or its directory.
    NotCreated,
    Stopped,
    /// This client has deleted the sync, and tries again until the server has done the same.
    Deleting,
    /// The server has the sync, and has lost its list of the files that Yonder copied. Only
    /// [`SyncRequest::Status`] finds this out.
    IndexLost,
    /// The directory on the client is missing, or another one is in its place.
    LocalRootMissing,
    /// A server has the sync, and this client does not know it.
    Orphan,
    /// The server has the copy of the sync, which knows that server under another name or not at all.
    InUse,
    /// The server has the sync, but the daemon copies nothing there by itself before a command has tried the
    /// server. Only `yonder sync status` shows this, because `yonder sync list` tries every server.
    NotTried,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Deletion {
    /// The directories that this request deleted. An earlier one can have deleted others.
    pub deleted: Vec<RemoteDirectory>,
    /// The servers that could not be reached, which may still have the sync.
    pub skipped: Vec<ServerName>,
    /// Those among them that delete their copy as soon as they are back.
    pub owing: Vec<ServerName>,
    /// The servers that answered that they do not have the copy. An earlier request can have deleted it.
    pub missing: Vec<ServerName>,
    /// The servers that the sync still has, or none when it is gone.
    pub remaining: Vec<ServerName>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RemoteDirectory {
    pub server: ServerName,
    pub path: String,
}
