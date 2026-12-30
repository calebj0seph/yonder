//! The messages that travel in frames after the hello.
//!
//! Each side chooses the IDs of the requests that it sends. A reply repeats the ID of its request,
//! so several requests can be in progress at once. The server handles the requests that name the same
//! sync one after the other, in the order in which it receives them. Other replies can arrive in
//! another order than their requests. Several replies come only to [`Request::CompareIndex`] and
//! [`Request::AddToRecipe`], and [`Reply::Working`] can come before the reply to any request about a sync.
//!
//! From the first release on, raise [`PROTOCOL_VERSION`](super::hello::PROTOCOL_VERSION) with every change
//! here. A side that receives a message that it does not know ends the connection.

use serde::{Deserialize, Serialize};

use super::{
    change::{Changes, ContentSource, FailedPath, Removal, at_most_max_changes},
    content::Compressed,
    recipe::{Chunk, ChunkSet},
};
use crate::{
    sync::{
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

/// Anything that a side can send. `M` is [`Request`] from the client and [`Reply`] from the server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message<M> {
    /// Asks the other side for a [`Pong`](Self::Pong).
    Ping,
    Pong,
    Content(M),
}

/// What a client asks of a server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    /// Takes the lock on the data root, and keeps it until the connection ends. The server waits
    /// for another client's lock before it replies. When it cannot take the lock, or when the data
    /// root belongs to another client, it ends the connection after the reply.
    ///
    /// Repeating the request changes nothing, so a client can use it to find out whether the server
    /// still answers.
    ///
    /// Every other request needs the lock. A client that only checks a server does not send this
    /// request, so it never has to wait for another client.
    OpenRoot { client: Id },
    /// Asks for the record of every sync in the data root.
    ListSyncs,
    /// Creates a sync's record and directory. Repeating the request finishes an attempt that was
    /// interrupted, and changes nothing after one that succeeded. If someone has deleted the directory since
    /// then, it is created again and the index becomes empty too, because a client can rely on the index
    /// without a look at the files.
    ///
    /// The first sync makes the data root belong to the client.
    CreateSync(SyncKey),
    /// Notes everything that Yonder put into the sync `key`, for a [`CreateWithCopy`](Self::CreateWithCopy) of the
    /// sync with the ID `new`. The copy starts at this moment. The server answers with [`Reply::PathsListed`].
    ListPaths { key: SyncKey, new: Id },
    /// Creates a sync as [`CreateSync`](Self::CreateSync) does. If it is not created yet, it gets a copy of what
    /// something else than Yonder made in the directory of `base`. A [`ListPaths`](Self::ListPaths) for it has
    /// to come before this.
    CreateWithCopy {
        key: SyncKey,
        base: SyncKey,
        /// The paths that stay behind, with everything in them.
        skipped: Vec<WirePath>,
    },
    /// Deletes a sync's directory with everything in it, and then its record. It succeeds when there
    /// is no such sync, so repeating the request finishes an attempt that was interrupted.
    DeleteSync(SyncKey),
    /// Asks for the server's index of a sync, unless it is equal to the client's. The server answers
    /// with [`Reply::IndexEqual`], or with a [`Reply::IndexPart`] for each part and then
    /// [`Reply::IndexEnd`].
    ///
    /// The index says what Yonder wrote, and something else can have changed the files since. When the server
    /// reads files for the `check`, [`Reply::Compares`] comes first, and then a [`Reply::Drifted`] or
    /// [`Reply::OtherModes`] for each part of the paths where that happened. Both sides are equal only when the
    /// server answers [`Reply::IndexEqual`] and neither of them before it.
    CompareIndex {
        key: SyncKey,
        /// The digest of the client's index.
        digest: Digest,
        check: FileCheck,
    },
    /// Changes files and directories. The server answers with [`Reply::Changed`].
    Apply {
        key: SyncKey,
        /// Another sync, from whose directory the server copies what comes from
        /// [`ContentSource::Base`](super::change::ContentSource::Base). It does not have to exist any more.
        base: Option<SyncKey>,
        changes: Changes,
    },
    /// Starts to send a file that is too large for [`Apply`](Self::Apply). The server answers with
    /// [`Reply::Changed`], which already names the path when the server refuses the file, for example because
    /// something is in the way. An answer to a later part names it when the disk has no space for the file.
    /// The client does not have to wait for that, because the server then takes the other parts and the end of
    /// the file without storing anything, and names no other failure for them.
    ///
    /// Only one such file of a sync can be on its way. The next request of the flush that is no part of
    /// the file gives it up, as [`gives_up_file`](Self::gives_up_file) says. Without one, the server keeps
    /// the file as long as the connection lives, so a client that stops in the middle sends
    /// [`GiveUpFile`](Self::GiveUpFile).
    StartFile {
        key: SyncKey,
        /// No other file on the connection has the same number.
        number: u64,
        path: WirePath,
        size: u64,
        transfer: Transfer,
    },
    /// Sends the next chunks of the file's recipe, for [`Transfer::Missing`]. The server answers with
    /// [`Reply::Changed`]. The recipe is complete when its chunks have the size of the file together. The
    /// server then takes what it can from the file that Yonder has at the path, and says with a
    /// [`Reply::Missing`] before its answer which chunks it needs.
    AddToRecipe { key: SyncKey, chunks: Vec<Chunk> },
    /// Sends the next part of the file, or the next of the chunks that the server needs, in their order and
    /// each as a whole. The server answers with [`Reply::Changed`] when the content is stored.
    FileData { key: SyncKey, content: Compressed },
    /// Puts the file into its place, if it has the size and the content that the client announced. The
    /// server answers with [`Reply::Changed`].
    EndFile { key: SyncKey, entry: Entry },
    /// Says that no more of the file with this number comes. It can arrive when the next flush has already
    /// started another file, which then goes on. The server answers with [`Reply::FileGivenUp`].
    GiveUpFile { key: SyncKey, number: u64 },
    /// Writes a part of a file that another connection has started with [`Transfer::Bulk`]. Only a connection that
    /// has not opened the data root can send this. The server answers with [`Reply::Stored`].
    StorePart(FilePart),
}

/// A part of a large file that can come at any time while the file is on its way.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilePart {
    pub key: SyncKey,
    /// The name of the file in its [`Transfer::Bulk`].
    pub name: Id,
    pub offset: u64,
    pub content: Compressed,
}

/// How many syncs a server has open at once for one client. Requests about others wait until one of these has
/// nothing to do, which it does not have while a large file is on its way. A client therefore flushes at most
/// this many at the same time.
pub const MAX_OPEN_SYNCS: usize = 32;

/// How many bytes of requests about one sync can wait for an answer, as [`Request::weight`] counts
/// them. The server ends the connection when a client goes beyond this.
pub const MAX_UNANSWERED: usize = 8 * 1024 * 1024;

/// How many bytes of requests about all syncs together can wait for an answer.
pub const MAX_ALL_UNANSWERED: usize = 64 * 1024 * 1024;

/// How many bytes [`Request::GiveUpFile`] can take up beyond both limits. Only this request makes room when
/// syncs that wait for a place have used up everything else.
const GIVE_UP_ROOM: usize = 1024 * 1024;

impl Request {
    /// Whether a flush sends the request only after the end of a large file, or when it has given the file
    /// up. Another command can ask for a comparison in the middle of a flush.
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
            | Self::StorePart(_)
            | Self::OpenRoot { .. }
            | Self::ListSyncs
            | Self::CreateSync(_)
            | Self::ListPaths { .. }
            | Self::CreateWithCopy { .. }
            | Self::DeleteSync(_) => false,
        }
    }

    /// Returns the sync that the request is about.
    pub fn key(&self) -> Option<&SyncKey> {
        match self {
            Self::OpenRoot { .. } | Self::ListSyncs => None,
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
            | Self::GiveUpFile { key, .. }
            | Self::StorePart(FilePart { key, .. }) => Some(key),
        }
    }

    /// Returns how many bytes of requests about its sync, and about all syncs, can wait for an answer once
    /// this one is sent.
    pub fn limits(&self) -> [usize; 2] {
        let extra = match self {
            Self::GiveUpFile { .. } => GIVE_UP_ROOM,
            _ => 0,
        };
        [MAX_UNANSWERED + extra, MAX_ALL_UNANSWERED + extra]
    }

    /// Returns about how many bytes the request takes up while it waits. Both sides must count the
    /// same, so the size of a type does not matter.
    pub fn weight(&self) -> usize {
        const REQUEST: usize = 1024;
        const CHANGE: usize = 128;
        const CHUNK: usize = 40;
        let content = match self {
            Self::Apply { changes, .. } => {
                let removed = changes.removals.iter().map(Removal::path);
                let sources = changes.puts.iter().filter_map(|put| match &put.source {
                    ContentSource::Copy { from, .. } => Some(from),
                    _ => None,
                });
                let puts = changes.puts.iter().map(|put| &put.path);
                let paths = removed.chain(puts).chain(sources);
                let paths = paths.map(|path| CHANGE + path.as_str().len());
                changes.contents.compressed_length() + paths.sum::<usize>()
            }
            Self::AddToRecipe { chunks, .. } => chunks.len() * CHUNK,
            Self::FileData { content, .. } | Self::StorePart(FilePart { content, .. }) => {
                content.compressed_length()
            }
            _ => 0,
        };
        REQUEST + content
    }
}

/// How the content of a large file gets to the server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Transfer {
    /// The client sends all of it.
    Whole,
    /// The client sends a recipe, and then only the chunks that the file on the server does not have. The
    /// server reserves room for the recipe, and refuses the file when the recipes of all syncs together
    /// would have more than [`MAX_CHUNKS`](super::recipe::MAX_CHUNKS).
    Missing {
        /// The most chunks that the recipe has.
        chunk_count: u32,
    },
    /// As [`Missing`](Self::Missing), but the chunks come over other connections, at any place of the file and in
    /// any order. The client sends the end of the file when the server has stored all of them.
    Bulk {
        chunk_count: u32,
        /// Tells the file from every other one on its way.
        name: Id,
    },
}

/// How the server compares its files with its index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileCheck {
    /// It does not look at the files.
    None,
    /// As [`Changed`](Self::Changed), and it shows modes. The parts of the index then have the executable bit that
    /// a file has where the index itself does not specify one, so they are for people and not for the next change.
    /// Such a comparison can come in the middle of a flush.
    Modes,
    /// It reads the files that something can have changed, as far as their size, modification time
    /// and inode show.
    Changed,
    /// It reads every file, shows modes as with [`Modes`](Self::Modes), and tells the files with another
    /// executable bit apart from those with other content.
    All,
}

/// Identifies a sync. The server never touches the directory of a sync that has the same name and
/// another ID.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SyncKey {
    pub name: SyncName,
    pub id: Id,
}

/// Tells a directory from every other one on the same machine, until that restarts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryId {
    pub device: u64,
    pub inode: u64,
    /// When the directory was created, in seconds since 1970 and nanoseconds, because a new directory can get
    /// the inode of a deleted one. `None` on a file system that does not say.
    pub created_at: Option<(i64, u32)>,
}

/// What a server answers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reply {
    RootOpened,
    /// Another client kept the lock on the data root for too long.
    RootLocked {
        /// The server process that holds the lock, when it is known.
        process_id: Option<u32>,
    },
    /// The syncs in the data root were created by another client.
    RootOfOtherClient,
    /// Someone has deleted or replaced the data root since the client opened it, so the server has
    /// not done what the request asks. It ends the connection after this reply. A new connection
    /// uses the directory that is there now.
    RootReplaced,
    /// The server still works on the request, and has got further since the last such reply. More replies
    /// to the same request follow.
    Working,
    Syncs(Vec<ServerSync>),
    /// Names what a copy lacks.
    SyncCreated(#[serde(deserialize_with = "at_most_max_changes")] Vec<LeftOut>),
    PathsListed,
    CreationRefused(CreationRefusal),
    SyncDeleted {
        /// Whether this request deleted a directory. An earlier one can have done it already.
        had_directory: bool,
    },
    /// The server has not deleted the directory of the sync, because a program of `yonder exec` still runs in
    /// it. The client can repeat the request.
    ProgramRuns,
    /// The directory whose files the server compares with its index, when the check makes it read files. More
    /// replies to the same request follow.
    Compares(DirectoryId),
    /// Paths where the server has something else than its index says, and at least one. More replies to
    /// the same request follow.
    Drifted(Vec<WirePath>),
    /// Paths where only the executable bit of a file is not as the server's index says, and at least one. The
    /// server sends them only for [`FileCheck::All`], and otherwise has them in [`Drifted`](Self::Drifted). More
    /// replies to the same request follow.
    OtherModes(Vec<WirePath>),
    IndexEqual,
    /// Some entries of the server's index, and at least one. More replies to the same request follow.
    IndexPart(Vec<(WirePath, Entry)>),
    IndexEnd,
    /// The server's index of a sync is missing or damaged, although the sync has had one since its
    /// creation. This can also follow an [`IndexPart`](Self::IndexPart).
    IndexLost(Failure),
    /// The chunks of a recipe that the server needs, and at least one. A chunk that the recipe has several
    /// times is there only at its first position. [`Changed`](Self::Changed) follows.
    Missing(ChunkSet),
    /// The server has done what a request to change files asks, except at the paths in `failed`.
    Changed {
        failed: Vec<FailedPath>,
        /// Paths at which something else had changed or deleted what Yonder put there. The request has
        /// replaced it, created it again or deleted it, whatever happened at other paths. The list also
        /// has those of an earlier request that got no such answer.
        overwritten: Vec<WirePath>,
    },
    /// The file is not on its way any more. This leaves the paths for [`Changed`](Self::Changed) to the next
    /// request, because the client does not read this answer.
    FileGivenUp,
    /// The server could not do anything of what the request asks, because its disk is full, for example for the
    /// index. A disk without space for one file gives [`Changed`](Self::Changed). Otherwise this is like
    /// [`Failed`](Self::Failed).
    DiskFull(Failure),
    /// The server could not do what the request asks, for a reason that only a person can use.
    /// It can have done a part of it, and it has given up a file that was on its way.
    Failed(Failure),
    /// Whether the part of a file is at its place. The file can be not on its way any more, or the disk full.
    Stored(bool),
}

/// A sync as the server's record describes it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerSync {
    pub key: SyncKey,
    pub state: RecordState,
}

/// How far the server has come with a sync.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RecordState {
    /// The directory may be missing, or it is empty.
    Creating,
    Created,
    /// Some of the directory's content may be gone.
    Deleting,
}

/// The reason that a server does not create a sync.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CreationRefusal {
    /// There is something with that name in the data root that is not the directory of a sync as far
    /// as the records say.
    DirectoryExists,
    /// Another sync has the name, or the deletion of one was interrupted.
    NameTaken,
}

/// The server's explanation of a failure. A server can choose any text, and the reader can be a program
/// that follows what it reads. Show it through [`quoted`](Self::quoted), next to words of our own.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{}", self.quoted())]
#[serde(from = "String")]
pub struct Failure(pub String);

/// The most characters of an explanation that we show.
const MAX_EXPLANATION_LENGTH: usize = 500;

impl From<String> for Failure {
    /// Keeps only what we show, because a client can have many explanations in memory.
    fn from(mut text: String) -> Self {
        if let Some((end, _)) = text.char_indices().nth(MAX_EXPLANATION_LENGTH) {
            text.truncate(end);
            text.shrink_to_fit();
        }
        Self(text)
    }
}

impl Failure {
    /// Returns the start of the text on one line, without control characters.
    pub fn text(&self) -> String {
        let start: String = self.0.chars().take(MAX_EXPLANATION_LENGTH).collect();
        escape_controls(&start)
    }

    /// Returns the text as something that the server says.
    pub fn quoted(&self) -> String {
        format!("The server says: \"{}\"", self.text().replace('"', "'"))
    }
}
