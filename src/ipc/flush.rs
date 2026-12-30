//! What a flush and a verification report.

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
    /// The syncs that a flush of all syncs left out, because they are not started.
    pub skipped: Vec<SyncName>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct FlushedSync {
    pub name: SyncName,
    pub id: Id,
    /// The directory on the client.
    pub directory: String,
    pub servers: Vec<FlushedCopy>,
}

/// The result of a flush to one server.
#[derive(Debug, Serialize, Deserialize)]
pub struct FlushedCopy {
    pub server: ServerName,
    /// Whether the server certainly has every change that was complete before the flush started, except
    /// what is in `left_out`.
    pub up_to_date: bool,
    /// Missing when the flush ended before the server said what it has.
    pub changes: Option<CopyChanges>,
    /// What Yonder cannot sync at all, such as a socket.
    pub left_out: Vec<LeftOut>,
    /// The paths that kept the server from being up to date.
    pub failed: Vec<FailedPath>,
    pub error: Option<CliError>,
    /// Why a large file did not get all connections that the user allows.
    pub connections_error: Option<CliError>,
}

/// What a flush did on a server. The paths of directories end with `/`.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyChanges {
    pub copied: PathList,
    pub changed: PathList,
    /// Paths that are not part of the sync any more. Yonder deleted what it had put there, and left a
    /// directory in which something else is.
    pub removed: PathList,
    /// Paths where something had changed or deleted the server's copy, and where Yonder has undone that,
    /// even if it then failed around them. It also has those of earlier flushes whose result no command
    /// got. The list can be shorter than the count.
    pub restored: PathList,
    /// Paths that a pattern leaves out now. The files stay on the server, and Yonder does not touch them
    /// any more.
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
    /// What the server says about it. A server can send any text, so nothing should follow it.
    pub server_message: Option<String>,
    pub hint: String,
}

impl FailedPath {
    /// Returns the message on one line, with the text of the server as a quotation.
    pub fn text(&self) -> String {
        let message = escape_controls(&self.message);
        match &self.server_message {
            Some(server) => format!("{message}. {}", Failure(server.clone()).quoted()),
            None => message,
        }
    }
}

/// The result of reading every file on both sides.
#[derive(Debug, Serialize, Deserialize)]
pub struct Verification {
    pub name: SyncName,
    pub directory: String,
    /// Whether `yonder sync stop` stopped the sync, so that a flush would fail.
    pub is_stopped: bool,
    pub local_files: LocalFiles,
    pub servers: Vec<VerifiedCopy>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum VerificationResult {
    Equal,
    /// At least one file certainly differs.
    Different,
    /// Yonder cannot tell, because it has not copied something, because both sides changed something, or
    /// because a file or the executable bits cannot be read.
    Unclear,
    Failed,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct VerifiedCopy {
    pub server: ServerName,
    pub result: VerificationResult,
    /// What differs from the server's index. Missing when the server did not say what it has.
    pub differences: Option<DifferentPaths>,
    /// Paths where only the server's copy changed since Yonder wrote it.
    pub changed_on_server: Vec<String>,
    /// Paths that changed on both sides since then. They can be equal again, which nobody has compared.
    pub changed_on_both: Vec<String>,
    pub error: Option<CliError>,
}
