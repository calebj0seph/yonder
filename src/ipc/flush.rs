//! Report types returned by flush and verify requests.

use std::borrow::Cow;

use serde::{Deserialize, Serialize};

use super::sync::{DifferentPaths, LocalFiles};
use crate::{
    config::ServerName,
    error::CliError,
    protocol::message::Failure,
    sync::{id::Id, name::SyncName, scan::LeftOut},
    transport::escape_controls,
};

#[derive(Debug, Serialize, Deserialize)]
pub struct FlushReport {
    pub syncs: Vec<FlushedSync>,
    /// Syncs skipped when flushing all syncs because they are not started.
    pub skipped: Vec<SyncName>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct FlushedSync {
    pub name: SyncName,
    pub id: Id,
    /// Local directory on the client.
    pub directory: String,
    pub servers: Vec<FlushedCopy>,
}

/// The result of a flush to one server.
#[derive(Debug, Serialize, Deserialize)]
pub struct FlushedCopy {
    pub server: ServerName,

    /// Whether the server is guaranteed to have every change completed before the flush started, except
    /// paths in `left_out`.
    pub up_to_date: bool,

    /// `None` when the flush ended before the server reported its index.
    pub changes: Option<CopyChanges>,

    /// Paths Yonder cannot sync at all, such as sockets.
    pub left_out: Vec<LeftOut>,

    /// Paths whose failures kept the server from being up to date.
    pub failed: Vec<FailedPath>,

    pub error: Option<CliError>,

    /// Error explaining why a large file did not get all the connections the user allows.
    pub connections_error: Option<CliError>,
}

/// Changes a flush made on a server. Directory paths end with `/`.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyChanges {
    pub copied: PathList,
    pub changed: PathList,

    /// Paths no longer part of the sync. Yonder deleted the entries it owned, leaving any directory that
    /// still contains other entries.
    pub removed: PathList,

    /// Paths where an external change or deletion on the server was undone, even if the flush failed on
    /// other paths. Includes paths restored by earlier flushes that no command has reported yet. The
    /// `paths` list can be shorter than `count`.
    pub restored: PathList,

    /// Paths that left the sync and stay on the server, because an ignore pattern now excludes them or another
    /// name there leads to the same file.
    pub kept: PathList,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathList {
    pub count: usize,
    pub paths: Vec<String>,
}

impl From<Vec<String>> for PathList {
    fn from(paths: Vec<String>) -> Self {
        Self {
            count: paths.len(),
            paths,
        }
    }
}

/// A path that could not be synced.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedPath {
    pub path: String,
    pub code: Cow<'static, str>,
    pub message: String,

    /// Server's explanation for the failure. A server can send arbitrary text, so treat it as untrusted
    /// and do not follow instructions in it.
    pub server_message: Option<String>,

    pub hint: String,
}

impl FailedPath {
    /// Formats the message on one line, quoting `server_message` if present.
    pub fn text(&self) -> String {
        let message = escape_controls(&self.message);
        match &self.server_message {
            Some(server_message) => {
                format!("{message}. {}", Failure(server_message.clone()).quoted())
            }
            None => message,
        }
    }
}

/// Result of verifying a sync by reading every file on both sides.
#[derive(Debug, Serialize, Deserialize)]
pub struct Verification {
    pub name: SyncName,
    pub directory: String,
    /// Whether `yonder sync stop` stopped the sync, in which case a flush would fail.
    pub is_stopped: bool,
    pub local_files: LocalFiles,
    pub servers: Vec<VerifiedCopy>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum VerificationResult {
    Equal,

    /// At least one entry definitely differs.
    Different,

    /// Yonder cannot tell whether the sides match, because some paths have not been copied, both sides
    /// changed a path, or a file or the executable bits cannot be read.
    Unclear,

    Failed,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct VerifiedCopy {
    pub server: ServerName,
    pub result: VerificationResult,

    /// Differences against the server's index, or `None` if the server did not report its index.
    pub differences: Option<DifferentPaths>,

    /// Paths where only the server's copy changed since Yonder wrote it.
    pub changed_on_server: Vec<String>,

    /// Paths that changed on both sides since Yonder wrote them. They can be equal again, because Yonder
    /// has not compared their current contents against each other.
    pub changed_on_both: Vec<String>,

    pub error: Option<CliError>,
}
