//! Messages carried in frames after the hello handshake.
//!
//! Each side chooses the request IDs it sends, and each reply repeats its request's ID so several requests
//! can be in flight concurrently. The server handles requests for the same sync sequentially in the order
//! received, while replies to requests for different syncs or without a sync can arrive out of order.
//! Multi-part replies occur only for [`Request::CompareIndex`] and [`Request::AddToRecipe`], and
//! [`Reply::Working`] can precede the final reply to any request about a sync.
//!
//! From the first release onwards, bump [`PROTOCOL_VERSION`](super::hello::PROTOCOL_VERSION) for every
//! change here. A side that receives an unrecognised message closes the connection.

use serde::{Deserialize, Serialize};

use super::{
    change::{Changes, ContentSource, FailedPath, Removal, at_most_max_changes},
    content::Compressed,
    recipe::{Chunk, ChunkSet},
};
use crate::{
    sync::{
        blocks::{CopiedBlocks, block_length},
        id::Id,
        index::{Digest, Entry},
        name::SyncName,
        path::WirePath,
        scan::LeftOut,
    },
    transport::escape_controls,
};

#[cfg(test)]
mod tests;

/// Top-level message sent in a frame. `M` is [`Request`] from the client and [`Reply`] from the server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message<M> {
    /// Asks the other side for a [`Pong`](Self::Pong).
    Ping,
    Pong,
    Content(M),
}

/// Requests sent from a client to a server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    /// Acquires the lock on the data root and holds it until the connection ends. The server waits for
    /// another client's lock before replying. If it cannot acquire the lock or the data root belongs to
    /// another client, it closes the connection after sending the reply.
    ///
    /// Repeating this request changes nothing, so a client can use it to check whether the server still
    /// responds.
    ///
    /// Every other request except [`CheckOwner`](Self::CheckOwner) requires the lock. A client that only checks
    /// a server sends `CheckOwner` instead of `OpenRoot`, so it never waits on another client.
    OpenRoot { client: Id },

    /// Asks whether `client` can use the data root. The server replies with [`Reply::RootAvailable`] or
    /// [`Reply::RootOfOtherClient`], and changes nothing.
    CheckOwner { client: Id },

    /// Adds an extra connection, which the client has opened with [`Role::Extra`](super::hello::Role::Extra),
    /// to this one. `name` is the name of the pipes in that connection's hello. The server replies with
    /// [`Reply::RelayAdded`], and refuses more than
    /// [`MAX_CONNECTIONS`](crate::transport::stream::MAX_CONNECTIONS) connections.
    AddRelay { name: Id },

    /// Requests the [`ServerSync`] record of every sync in the data root.
    ListSyncs,

    /// Creates a sync's record and directory. Repeating this request finishes an interrupted attempt and
    /// changes nothing after a completed one. If someone deleted the directory since creation, the server
    /// recreates it and clears the index as well, because a client can rely on the index without reading
    /// the files.
    ///
    /// Creating the first sync binds the data root to this client.
    CreateSync(SyncKey),

    /// Records the paths Yonder put into sync `key`, including forgotten ones, starting a
    /// [`CreateWithCopy`](Self::CreateWithCopy) for the new sync with ID `new`. The server replies with
    /// [`Reply::PathsListed`].
    ListPaths { key: SyncKey, new: Id },

    /// Creates a sync as [`CreateSync`](Self::CreateSync) does. If the sync does not exist yet, the server
    /// copies entries from `base` that Yonder did not put there. A [`ListPaths`](Self::ListPaths) for this
    /// sync must precede this request.
    CreateWithCopy {
        key: SyncKey,
        base: SyncKey,
        /// Paths to skip during the copy, together with everything under them.
        skipped: Vec<WirePath>,
    },

    /// Deletes a sync's directory and everything inside it, then removes its record. Succeeds if no such
    /// sync exists, so repeating the request finishes an interrupted deletion.
    DeleteSync(SyncKey),

    /// Requests the server's index for a sync unless its digest matches `digest`. The server replies with
    /// [`Reply::IndexEqual`], or with zero or more [`Reply::IndexPart`] replies followed by
    /// [`Reply::IndexEnd`].
    ///
    /// The index records what Yonder wrote, and external changes can have modified files since then. When
    /// `check` makes the server read files, [`Reply::Compares`] arrives first, followed by a
    /// [`Reply::Drifted`] or [`Reply::OtherModes`] reply for each part of the changed paths. Both sides are
    /// equal only when the server replies [`Reply::IndexEqual`] with neither [`Reply::Drifted`] nor
    /// [`Reply::OtherModes`] before it.
    CompareIndex {
        key: SyncKey,
        /// The digest of the client's index.
        digest: Digest,
        check: FileCheck,
    },

    /// Applies file and directory changes. The server replies with [`Reply::Changed`].
    Apply {
        key: SyncKey,

        /// Base sync from whose directory the server copies [`ContentSource::Base`] entries. This sync does
        /// not need to still exist.
        base: Option<SyncKey>,

        changes: Changes,
    },

    /// Starts transferring a file that is too large for [`Apply`](Self::Apply). The server replies with
    /// [`Reply::Changed`], listing `path` in `failed` immediately if it refuses the file (for example
    /// because something is in the way). If the server runs out of disk space later, the reply to that
    /// later part lists `path` in `failed`. The client does not have to wait for each reply before sending
    /// more parts, because once a file is refused the server discards subsequent parts and
    /// [`EndFile`](Self::EndFile) without storing data or reporting further failures for them.
    ///
    /// Only one large file per sync can be in flight at a time. The next flush request that is not part of
    /// the file cancels it, as [`gives_up_file`](Self::gives_up_file) defines. Otherwise the server keeps
    /// the staged file for the life of the connection, so a client that aborts mid-transfer sends
    /// [`GiveUpFile`](Self::GiveUpFile).
    StartFile {
        key: SyncKey,
        /// Sequence number unique among large files sent on this connection.
        number: u64,
        path: WirePath,
        size: u64,
        transfer: Transfer,
    },

    /// Appends chunks to the active file's recipe for [`Transfer::Missing`]. The server replies with
    /// [`Reply::Changed`]. Once the chunks' lengths sum to the file's size, the server reuses matching chunks
    /// from its own existing file at that path and sends [`Reply::Missing`] before [`Reply::Changed`] if any
    /// chunks are still needed.
    AddToRecipe { key: SyncKey, chunks: Vec<Chunk> },

    /// Sends the next part of the file, or the next chunks the server requested, in order and each as a
    /// whole chunk. The server replies with [`Reply::Changed`] once the content is stored.
    FileData { key: SyncKey, content: Compressed },

    /// Moves the staged large file into place if its size and content match `entry`. The server replies
    /// with [`Reply::Changed`].
    EndFile { key: SyncKey, entry: Entry },

    /// Aborts the in-flight large file with `number`. If the next flush has already started another file,
    /// this request leaves that newer file untouched. The server replies with [`Reply::FileGivenUp`].
    GiveUpFile { key: SyncKey, number: u64 },
}

/// Maximum number of syncs a server keeps open concurrently for one client. Requests for other syncs wait
/// until one of the open syncs becomes idle, which cannot happen while a large file transfer is in progress,
/// so a client flushes at most this many syncs concurrently.
pub const MAX_OPEN_SYNCS: usize = 32;

/// Maximum total [`Request::weight`] in bytes of unanswered requests for a single sync. The server closes
/// the connection if a client exceeds this limit. An answer takes at least a round trip, so at 200 ms this
/// lets one sync use more than 1 Gbit/s.
pub const MAX_UNANSWERED: usize = 32 * 1024 * 1024;

/// Maximum total [`Request::weight`] in bytes of unanswered requests across all syncs combined.
pub const MAX_ALL_UNANSWERED: usize = 64 * 1024 * 1024;

/// Extra byte budget allowed for [`Request::GiveUpFile`] above both unanswered limits. Only this request can
/// free a sync slot when queued syncs have already exhausted the normal budgets.
const GIVE_UP_ROOM: usize = 1024 * 1024;

impl Request {
    /// Returns whether a flush sends this request only after finishing or giving up any active large file.
    /// Another command can still request an index comparison in the middle of a flush.
    pub fn gives_up_file(&self) -> bool {
        match self {
            Self::Apply { .. } | Self::StartFile { .. } => true,
            Self::CompareIndex { check, .. } => {
                !matches!(check, FileCheck::None | FileCheck::Modes)
            }
            Self::AddToRecipe { .. }
            | Self::FileData { .. }
            | Self::EndFile { .. }
            | Self::GiveUpFile { .. }
            | Self::OpenRoot { .. }
            | Self::CheckOwner { .. }
            | Self::AddRelay { .. }
            | Self::ListSyncs
            | Self::CreateSync(_)
            | Self::ListPaths { .. }
            | Self::CreateWithCopy { .. }
            | Self::DeleteSync(_) => false,
        }
    }

    /// Returns the sync this request targets, if any.
    pub fn key(&self) -> Option<&SyncKey> {
        match self {
            Self::OpenRoot { .. }
            | Self::CheckOwner { .. }
            | Self::AddRelay { .. }
            | Self::ListSyncs => None,
            Self::CreateSync(key)
            | Self::ListPaths { key, .. }
            | Self::CreateWithCopy { key, .. }
            | Self::DeleteSync(key)
            | Self::CompareIndex { key, .. }
            | Self::Apply { key, .. }
            | Self::StartFile { key, .. }
            | Self::AddToRecipe { key, .. }
            | Self::FileData { key, .. }
            | Self::EndFile { key, .. }
            | Self::GiveUpFile { key, .. } => Some(key),
        }
    }

    /// Returns the per-sync and all-syncs unanswered byte limits that apply once this request is sent.
    pub fn limits(&self) -> [usize; 2] {
        let extra = match self {
            Self::GiveUpFile { .. } => GIVE_UP_ROOM,
            _ => 0,
        };

        [MAX_UNANSWERED + extra, MAX_ALL_UNANSWERED + extra]
    }

    /// Returns the approximate memory weight in bytes of this request while unanswered. Both sides must
    /// compute the same value, so in-memory Rust type sizes are not used.
    pub fn weight(&self) -> usize {
        const BYTES_PER_REQUEST: usize = 1024;
        const BYTES_PER_PATH: usize = 128;
        const BYTES_PER_CHUNK: usize = 40;
        const BYTES_PER_COPY: usize = 16;
        // Less than a path takes up, because a frame can hold 500,000 short paths and has to stay within
        // `MAX_UNANSWERED` on its own.
        const BYTES_PER_SKIPPED_PATH: usize = 12;

        let path_weight = |path: &WirePath| BYTES_PER_PATH + path.as_str().len();

        let content = match self {
            Self::Apply { changes, .. } => {
                let removed_paths = changes.removals.iter().map(Removal::path);
                let put_paths = changes.puts.iter().map(|put| &put.path);
                let copy_sources = changes.puts.iter().filter_map(|put| match &put.source {
                    ContentSource::Copy { from, .. } => Some(from),
                    _ => None,
                });

                let paths = removed_paths.chain(put_paths).chain(copy_sources);
                let paths_weight: usize = paths.map(path_weight).sum();
                changes.contents.compressed_length() + paths_weight
            }

            Self::CreateWithCopy { skipped, .. } => {
                let lengths = skipped.iter().map(|path| path.as_str().len());
                skipped.len() * BYTES_PER_SKIPPED_PATH + lengths.sum::<usize>()
            }
            Self::StartFile { path, transfer, .. } => {
                let copy_count = match transfer {
                    Transfer::Blocks { copies, .. } => copies.len(),
                    Transfer::Missing { .. } => 0,
                };
                path_weight(path) + copy_count * BYTES_PER_COPY
            }
            Self::AddToRecipe { chunks, .. } => chunks.len() * BYTES_PER_CHUNK,
            Self::FileData { content, .. } => content.compressed_length(),
            _ => 0,
        };

        BYTES_PER_REQUEST + content
    }
}

/// How the content of a large file is transferred to the server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Transfer {
    /// The server copies these blocks from its own version of the file, and the client sends all others in
    /// sequence. If the server's version does not have the content, the hash of the whole file does not
    /// match.
    Blocks {
        /// Length of all blocks except the last. At least as long as [`block_length`] returns for the file.
        block_length: u64,
        copies: Vec<CopiedBlocks>,
    },

    /// The client sends a recipe, then only the chunks missing from the server's existing file. The server
    /// reserves recipe space up front and refuses the file if all active sync recipes together would exceed
    /// [`MAX_CHUNKS`](super::recipe::MAX_CHUNKS).
    Missing {
        /// Maximum number of chunks the recipe will contain.
        chunk_count: u32,
    },
}

impl Transfer {
    /// The client sends every block of a file of `size` bytes.
    pub fn whole(size: u64) -> Self {
        Self::Blocks {
            block_length: block_length(size),
            copies: Vec::new(),
        }
    }
}

/// How thoroughly the server checks files on disk against its index during [`Request::CompareIndex`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileCheck {
    /// Compares the index without reading files on disk.
    None,

    /// Checks changed files like [`Changed`](Self::Changed), and also fills in each file's current
    /// executable bit in [`Reply::IndexPart`] where the index does not specify one. The returned parts are
    /// therefore for display and not for planning changes. This check can run in the middle of a flush.
    Modes,

    /// Reads files whose size, modification time or inode indicates they may have changed on disk.
    Changed,

    /// Reads every file, populates unspecified modes like [`Modes`](Self::Modes), and separates mode-only
    /// changes into [`Reply::OtherModes`] instead of [`Reply::Drifted`].
    All,
}

/// Identifies a sync by name and ID. The server never touches a sync directory that shares the same name but
/// has a different ID.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SyncKey {
    pub name: SyncName,
    pub id: Id,
}

/// Identifies a directory on a single machine until that machine restarts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryId {
    pub device: u64,
    pub inode: u64,

    /// Directory creation timestamp as seconds since 1970 and nanoseconds, used because a new directory can
    /// reuse a deleted directory's inode. `None` on file systems that do not report creation time.
    pub created_at: Option<(i64, u32)>,
}

/// Replies sent from a server to a client.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reply {
    RootOpened,

    /// The data root belongs to this client or to none.
    RootAvailable,

    /// Another client held the data root lock past the wait limit.
    RootLocked {
        /// Process ID of the server process holding the lock, if known.
        process_id: Option<u32>,
    },

    /// The syncs in the data root belong to a different client.
    RootOfOtherClient,

    /// A newer version of Yonder has used the data root while this server waited for the lock. Before that, the
    /// server reports it as [`Refusal::RootTooNew`](super::hello::Refusal::RootTooNew).
    RootTooNew,

    /// Someone deleted or replaced the data root after the client opened it, so the server did not perform
    /// the request and closes the connection after this reply. A new connection uses whichever directory is
    /// at that path now.
    RootReplaced,

    RelayAdded,

    /// Progress heartbeat showing the server is still making progress (on this request, or on another sync
    /// while this request waits for an open-sync slot). Further replies to the same request follow.
    Working,

    Syncs(Vec<ServerSync>),

    /// Sync created, listing any paths that could not be copied from the base.
    SyncCreated(#[serde(deserialize_with = "at_most_max_changes")] Vec<LeftOut>),

    PathsListed,
    CreationRefused(CreationRefusal),
    SyncDeleted {
        /// Whether this request deleted a directory. An earlier request can have deleted it already.
        had_directory: bool,
    },

    /// The sync directory was not deleted because a `yonder exec` program is still running in it. The client
    /// can retry the request.
    ProgramRuns,

    /// Identity of the directory being checked against the index when the request's [`FileCheck`] reads
    /// files. Further replies to the same request follow.
    Compares(DirectoryId),

    /// Non-empty batch of paths whose entries on disk differ from the server's index. Further replies to the
    /// same request follow.
    Drifted(Vec<WirePath>),

    /// Non-empty batch of paths where only a file's executable bit differs from the server's index. Sent
    /// only for [`FileCheck::All`], and otherwise included in [`Drifted`](Self::Drifted). Further replies to
    /// the same request follow.
    OtherModes(Vec<WirePath>),

    IndexEqual,

    /// Non-empty batch of entries from the server's index. Further replies to the same request follow.
    IndexPart(Vec<(WirePath, Entry)>),

    IndexEnd,

    /// The server's index for a sync is missing or damaged even though the sync had one since creation. This
    /// can also follow one or more [`IndexPart`](Self::IndexPart) replies.
    IndexLost(Failure),

    /// Non-empty set of recipe chunks the server still needs. A chunk that appears several times in the
    /// recipe is marked only at its first position. [`Changed`](Self::Changed) follows.
    Missing(ChunkSet),

    /// The server applied the requested file changes except for the paths in `failed`.
    Changed {
        failed: Vec<FailedPath>,

        /// Paths where an external change or deletion to a Yonder-owned entry was undone by this request
        /// (replaced, recreated or deleted), regardless of failures at other paths.
        overwritten: Vec<WirePath>,
    },

    /// Confirms the in-flight large file has been cancelled.
    FileGivenUp,

    /// The request failed because the server's disk is full (for example when updating the index). Running
    /// out of space for a single file reports [`Changed`](Self::Changed) instead. Otherwise behaves like
    /// [`Failed`](Self::Failed).
    DiskFull(Failure),

    /// The request failed for a reason the client cannot handle automatically, only report to the user. The
    /// server may have completed part of the request and has cancelled any in-flight large file.
    Failed(Failure),
}

/// Sync record as reported by the server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerSync {
    pub key: SyncKey,
    pub state: RecordState,
}

/// Lifecycle state of a sync record on the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RecordState {
    /// Creation started, so the directory may be missing or empty.
    Creating,
    Created,
    /// Deletion started, so some of the directory's content may already be gone.
    Deleting,
}

/// Reason a server refused to create a sync.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CreationRefusal {
    /// An entry with the sync's name already exists in the data root and does not belong to any recorded
    /// sync.
    DirectoryExists,

    /// Another sync already uses this name, or an earlier sync's deletion was interrupted.
    NameTaken,
}

/// Server-supplied failure explanation. Because a server can send arbitrary text and the reader may be a
/// program that acts on what it reads, display it via [`quoted`](Self::quoted) alongside our own wording.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{}", self.quoted())]
#[serde(from = "String")]
pub struct Failure(pub String);

/// Maximum number of characters kept and shown from a [`Failure`].
const MAX_EXPLANATION_LENGTH: usize = 500;

impl From<String> for Failure {
    /// Truncates to [`MAX_EXPLANATION_LENGTH`] characters so many stored failures cannot consume unbounded
    /// memory.
    fn from(mut text: String) -> Self {
        if let Some((end, _)) = text.char_indices().nth(MAX_EXPLANATION_LENGTH) {
            text.truncate(end);
            text.shrink_to_fit();
        }

        Self(text)
    }
}

impl Failure {
    /// Returns the first [`MAX_EXPLANATION_LENGTH`] characters on one line with control characters escaped.
    pub fn text(&self) -> String {
        let start: String = self.0.chars().take(MAX_EXPLANATION_LENGTH).collect();
        escape_controls(&start)
    }

    /// Formats the failure text as a quotation attributed to the server.
    pub fn quoted(&self) -> String {
        format!("The server says: \"{}\"", self.text().replace('"', "'"))
    }
}
