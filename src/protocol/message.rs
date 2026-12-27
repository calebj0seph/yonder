//! The messages that travel in frames after the hello.
//!
//! Each side chooses the IDs of the requests that it sends. A reply repeats the ID of its request,
//! so several requests can be in progress at once. Replies can arrive in another order than their
//! requests.
//!
//! Raise [`PROTOCOL_VERSION`](super::hello::PROTOCOL_VERSION) with every change here. A side that
//! receives a message that it does not know ends the connection.

use serde::{Deserialize, Serialize};

use crate::transport::escape_controls;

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
    /// for another client's lock before it replies. When it cannot take the lock, it ends the
    /// connection after the reply.
    ///
    /// Every request that uses the data root needs the lock. A client that only checks a server
    /// does not send this request, so it never has to wait for another client.
    OpenRoot,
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
    /// The server could not do what the request asks, for a reason that only a person can use.
    Failed(Failure),
}

/// The server's explanation of a failure. Displaying it escapes control characters, because the
/// server chooses the text.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{}", escape_controls(.0))]
pub struct Failure(pub String);
