//! The messages that travel in frames after the hello.
//!
//! Each side chooses the IDs of the requests that it sends. A reply repeats the ID of its request,
//! so several requests can be in progress at once. Replies can arrive in another order than their
//! requests. Only [`Request::CompareIndex`] can have several replies.
//!
//! Raise [`PROTOCOL_VERSION`](super::hello::PROTOCOL_VERSION) with every change here. A side that
//! receives a message that it does not know ends the connection.

use serde::{Deserialize, Serialize};

use crate::{
    sync::{
        id::Id,
        index::{Digest, Entry},
        name::SyncName,
        path::WirePath,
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
    /// interrupted, and changes nothing after one that succeeded.
    ///
    /// The first sync makes the data root belong to the client.
    CreateSync(SyncKey),
    /// Deletes a sync's directory with everything in it, and then its record. It succeeds when there
    /// is no such sync, so repeating the request finishes an attempt that was interrupted.
    DeleteSync(SyncKey),
    /// Asks for the server's index of a sync, unless it is equal to the client's. The server answers
    /// with [`Reply::IndexEqual`], or with a [`Reply::IndexPart`] for each part and then
    /// [`Reply::IndexEnd`].
    CompareIndex {
        key: SyncKey,
        /// The digest of the client's index.
        digest: Digest,
    },
}

/// Identifies a sync. The server never touches the directory of a sync that has the same name and
/// another ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncKey {
    pub name: SyncName,
    pub id: Id,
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
    Syncs(Vec<ServerSync>),
    SyncCreated,
    CreationRefused(CreationRefusal),
    SyncDeleted {
        /// Whether this request deleted a directory. An earlier one can have done it already.
        had_directory: bool,
    },
    IndexEqual,
    /// Some entries of the server's index, and at least one. More replies to the same request follow.
    IndexPart(Vec<(WirePath, Entry)>),
    IndexEnd,
    /// The server's index of a sync is missing or damaged, although the sync has had one since its
    /// creation. This can also follow an [`IndexPart`](Self::IndexPart).
    IndexLost(Failure),
    /// The server could not do what the request asks, for a reason that only a person can use.
    Failed(Failure),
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
    /// Another sync has the name.
    NameTaken,
    /// The deletion of this sync was interrupted.
    BeingDeleted,
}

/// The server's explanation of a failure. Displaying it escapes control characters, because the
/// server chooses the text.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{}", escape_controls(.0))]
pub struct Failure(pub String);
