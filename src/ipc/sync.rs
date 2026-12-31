//! Sync requests sent by commands and the replies returned by the daemon.

use std::{collections::BTreeSet, path::PathBuf, time::Duration};

use serde::{Deserialize, Serialize};

use crate::{
    config::ServerName,
    daemon::registry::Direction,
    error::CliError,
    sync::{git, id::Id, name::SyncName, path::WirePath, scan::LeftOut},
};

/// Request about syncs. The daemon replies with a `Result<T, CliError>` whose success type depends on the
/// variant.
///
/// The daemon finishes state-changing requests (those where [`ends_with_command`](Self::ends_with_command)
/// returns `false`) even if the command disconnects mid-request.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SyncRequest {
    /// Returns a [`Creation`].
    Create(NewSync),

    /// Returns [`Reports`] for every sync, including orphans that only a server knows about.
    List,

    /// Compares one sync's local files with its copies on the servers. Returns [`Reports`] for that sync.
    Status { name: SyncName },

    /// Brings the server copies up to date with the local directories. Returns a
    /// [`FlushReport`](super::flush::FlushReport), even when a server is not up to date.
    Flush {
        syncs: FlushedSyncs,
        /// Servers to flush to, or empty to flush all servers of each sync.
        servers: BTreeSet<ServerName>,
        /// Maximum time to wait for the result. The flush continues in the background after this limit.
        time_limit: Option<Duration>,
    },

    /// Reads every file on both sides. Returns a [`Verification`](super::flush::Verification).
    Verify {
        name: SyncName,
        servers: BTreeSet<ServerName>,
    },

    /// Returns [`Stopped`].
    Stop { name: SyncName },

    /// Returns [`Started`], even when a server cannot be reached.
    Start {
        name: SyncName,
        is_watched: bool,
        /// Whether the remote copies stay when the watched directory is deleted, or `None` to leave that as
        /// it is.
        keeps_remote: Option<bool>,
    },

    /// Returns a [`Deletion`].
    Delete {
        name: SyncName,

        /// Servers to delete the sync from, or empty to delete it from all servers and remove the sync
        /// itself.
        servers: BTreeSet<ServerName>,

        /// Whether to continue when a server cannot be reached.
        skips_unreachable: bool,

        is_confirmed: bool,
    },

    /// Deletes an orphan sync that only a server knows about. Returns a [`Deletion`].
    DeleteOrphan {
        name: SyncName,
        server: ServerName,
        is_confirmed: bool,
    },

    /// Returns the sync's directory path on a server. `server` can be omitted when the sync has only one.
    Path {
        name: SyncName,
        server: Option<ServerName>,
    },

    /// Notifies the daemon that a command has just reached a server or removed it from the configuration.
    /// The daemon forgets any earlier connection failure and closes its connection to a removed server.
    /// Returns the names of the syncs that use the server.
    ServerChanged { server: ServerName },
}

/// What `yonder sync create` asks for.
#[derive(Debug, Serialize, Deserialize)]
pub struct NewSync {
    pub name: SyncName,

    /// Absolute path, because the daemon has a different working directory.
    pub directory: PathBuf,

    pub servers: BTreeSet<ServerName>,

    /// Whether the daemon watches the directory and copies changes automatically. For an existing
    /// watched sync at the same path, passing `false` is rejected. It is accepted if the sync is
    /// stopped, unwatched or renamed, or if `is_watched` is `true`.
    pub is_watched: bool,

    /// Whether the remote copies stay when the watched directory is deleted. For an existing sync, `true`
    /// turns this on, and `false` leaves it as it is.
    pub keeps_remote: bool,

    /// Existing sync whose server copies can supply files that both syncs share.
    pub base: Option<SyncName>,

    /// Paths to skip when copying entries that Yonder did not put into the base, or `None` not to copy
    /// those entries.
    pub skipped: Option<Vec<WirePath>>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Creation {
    pub sync: SyncReport,
    /// Whether the sync did not exist before.
    pub is_new: bool,
    /// Servers newly added to an existing sync.
    pub added: Vec<ServerName>,
    /// Paths that could not be copied from the base on each server.
    pub left_out: Vec<(ServerName, Vec<LeftOut>)>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Stopped {
    /// Servers that have not yet confirmed the last changes, so files there can still change.
    pub unfinished_servers: Vec<ServerName>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Started {
    pub watching: Watching,

    /// Servers that failed the check when watching started, so nothing is copied to them until they can be
    /// used.
    pub unavailable_servers: Vec<UnavailableServer>,

    /// Same as [`Stopped::unfinished_servers`], for a sync that is no longer watched.
    pub unfinished_servers: Vec<ServerName>,
}

/// Selection of syncs to flush.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FlushedSyncs {
    /// Named sync, accepting that its `.yonderignore` file is gone and continuing without it on all its
    /// servers.
    WithoutIgnoreFile(SyncName),

    Named(BTreeSet<SyncName>),

    /// Sync whose local directory contains this absolute path.
    Around(PathBuf),

    /// All started syncs.
    All,
}

impl SyncRequest {
    /// Returns whether the daemon cancels waiting for the reply if the command disconnects. A flush that
    /// has already started still continues in the background until another command needs exclusive access
    /// to the sync.
    pub fn ends_with_command(&self) -> bool {
        match self {
            Self::List
            | Self::Status { .. }
            | Self::Path { .. }
            | Self::Verify { .. }
            | Self::Flush { .. } => true,
            Self::Create(_)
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
    /// Errors for servers that did not answer or could not report their files.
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
    /// `None` for an orphan sync, because only the client that created a sync knows its local directory.
    pub directory: Option<String>,
    /// `None` for an orphan sync or for a sync that Yonder is still deleting on a server.
    pub direction: Option<Direction>,
    /// `None` in the same cases as `direction`.
    pub watching: Option<Watching>,
    /// Whether the remote copies stay when the watched directory is deleted. `None` in the same cases as
    /// `direction`.
    pub keeps_remote: Option<bool>,
    /// `None` unless the request was [`SyncRequest::Status`] and the local directory exists in place.
    pub local_files: Option<LocalFiles>,
    pub servers: Vec<ServerReport>,
}

/// Status of automatic watching and copying for a sync's local directory.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum Watching {
    On,
    /// The daemon is starting the watch for this directory.
    Starting,
    /// Watching is disabled by the user, or the sync is not started.
    #[default]
    Off,
    /// The daemon cannot watch the directory and retries periodically.
    Failed {
        error: CliError,
    },
}

/// Summary of the local files covered by a sync.
#[derive(Debug, Serialize, Deserialize)]
pub struct LocalFiles {
    /// Number of files and symlinks, excluding directories.
    pub count: usize,

    /// Total size in bytes.
    pub size: u64,

    /// Whether the local directory has a `.yonderignore` file.
    pub has_ignore_file: bool,

    /// Paths Yonder does not sync, excluding those ignored by `.yonderignore`.
    pub left_out: Vec<LeftOut>,

    /// Reason Yonder cannot determine whether some files are executable or symlinks. Yonder keeps the
    /// executable bits and symlinks it last copied.
    pub executable_problem: Option<git::Problem>,
}

/// State of a sync on one server.
#[derive(Debug, Serialize, Deserialize)]
pub struct ServerReport {
    pub server: ServerName,
    pub state: State,

    /// Sync directory path on the server, when the server answered and has the directory.
    pub path: Option<String>,

    /// `None` unless the files were compared.
    pub differences: Option<DifferentPaths>,

    /// `None` until at least one automatic flush has finished.
    pub automatic_flushes: Option<AutomaticFlushes>,

    /// Error from the last failed attempt to delete the sync on this server. Always `None` unless `state`
    /// is [`State::Deleting`].
    pub deletion_error: Option<CliError>,
}

/// Statistics for automatic flushes of a sync to one server since the daemon started or the sync was
/// started.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutomaticFlushes {
    /// Seconds since the last automatic flush finished, or `None` if a command flushed the sync after the
    /// last automatic flush failed.
    pub last_seconds_ago: Option<u64>,

    /// Error from the last automatic flush, if it failed.
    pub error: Option<CliError>,

    pub flush_count: u64,
    pub sent_files: u64,

    /// Total compressed size of the sent file contents, in bytes.
    pub sent_bytes: u64,

    /// Most frequently sent paths, including only those sent at least twice.
    pub most_sent: Vec<SentPath>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SentPath {
    pub path: String,

    /// Lower bound on how many times this path was sent. The count can under-report after many other paths
    /// have been sent.
    pub count: u64,
}

/// Paths that differ between client and server, as [`compare`](crate::sync::compare) classifies them.
/// Directory paths end with `/`, and in `change` that reflects the entry's type on the client. `keep`
/// holds every path that stays on the server along with its parent directories.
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

    /// Like [`Connected`](Self::Connected), with a flush running or waiting for its turn.
    Flushing,

    Disconnected,

    /// The server answered, and does not have a completed copy of the sync.
    NotCreated,

    Stopped,

    /// This client has deleted the sync and keeps retrying until the server deletes its copy too.
    Deleting,

    /// The server has the sync, but its index of copied files is missing or damaged. Only
    /// [`SyncRequest::Status`] detects this state.
    IndexLost,

    /// The local directory on the client is missing, or a different directory is at its path.
    LocalRootMissing,

    /// The server has a sync that this client does not know about.
    Orphan,

    /// The server holds a copy of this sync, but the sync knows that server under another name or not at
    /// all.
    InUse,

    /// The server has the sync, but the daemon does not copy changes automatically until a command has
    /// tried to reach the server. Only `yonder sync status` shows this, because `yonder sync list`
    /// contacts every server.
    NotTried,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Deletion {
    /// Remote directories deleted by this request. An earlier request can have deleted others.
    pub deleted: Vec<RemoteDirectory>,

    /// Servers that could not be reached and may still hold the sync.
    pub skipped: Vec<ServerName>,

    /// Unreachable servers from `skipped` whose copies the daemon will delete as soon as they can be
    /// reached again.
    pub owing: Vec<ServerName>,

    /// Servers that replied they do not have the copy. An earlier request can have deleted it.
    pub missing: Vec<ServerName>,

    /// Servers still attached to the sync, or empty if the sync itself was removed.
    pub remaining: Vec<ServerName>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RemoteDirectory {
    pub server: ServerName,
    pub path: String,
}
