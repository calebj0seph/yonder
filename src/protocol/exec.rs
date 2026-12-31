//! Protocol messages exchanged between a client and `yonder exec-helper`.
//!
//! The helper sends its [banner](super::hello) and waits for [`ToHelper::Start`]. After that, both sides can
//! send messages at any time until the helper sends [`FromProgram::Ended`] or either side closes the
//! connection.

use serde::{Deserialize, Serialize};

use super::{
    frame::Frame,
    message::{DirectoryId, Failure, SyncKey},
};
use crate::sync::id::Id;

/// Maximum bytes of stdin, stdout or stderr carried in a single message.
pub const CHUNK_LENGTH: usize = 32 * 1024;

/// Maximum number of [`ToProgram::Input`] messages a client may have in flight ahead of
/// [`FromProgram::InputTaken`] acknowledgements (sent once each chunk is written to the program's stdin
/// pipe). Bounding this window lets the helper keep reading control messages, such as
/// [`ToProgram::Interrupt`], even when the program stops reading stdin.
pub const INPUT_WINDOW: usize = 64;

/// Maximum command size in bytes, including a NUL byte at the end of each argument. Linux limits a single
/// argument or environment variable to 128 KiB, and the helper prepends its directory setup to the command.
/// macOS allows more.
pub const MAX_COMMAND_LENGTH: usize = 127 * 1024;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ToHelper {
    /// First message, sent once to start the program.
    Start(Start),

    ToProgram(ToProgram),

    /// Terminates the program and every other process in its session. The helper closes the connection once
    /// they have exited.
    End,
}

/// Parameters for starting a program in a sync's directory.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Start {
    /// Identity of the directory to which the client flushed the sync.
    pub directory: FlushedDirectory,
    /// Client ID that must own the data root.
    pub client: Id,
    pub sync: SyncKey,
    pub command: ShellCommand,
    /// Whether the client will send standard input. If `false`, the program's stdin is empty.
    pub has_input: bool,
}

/// Command for the user's shell to run, stored as raw bytes because paths and arguments need not be valid
/// Unicode on Linux.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShellCommand {
    Text(Vec<u8>),
    /// Program and arguments passed directly without further shell parsing.
    Words(Vec<Vec<u8>>),
}

/// Uniquely identifies a specific directory across machines. A copy of the directory has a different
/// identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlushedDirectory {
    /// Boot ID from [`ServerDetails::boot_id`](super::hello::ServerDetails::boot_id).
    pub boot_id: String,
    pub id: DirectoryId,
}

/// Messages forwarded from `yonder exec` to the running program.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ToProgram {
    /// Standard input chunk of at most [`CHUNK_LENGTH`] bytes. At most [`INPUT_WINDOW`] messages may be sent
    /// ahead of [`FromProgram::InputTaken`] acknowledgements.
    Input(#[serde(with = "serde_bytes")] Vec<u8>),

    EndInput,

    /// Sends `SIGINT` to the program and every other process in its session.
    Interrupt,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FromHelper {
    /// Final message sent when the helper could not start the program.
    NotStarted(NotStarted),
    FromProgram(FromProgram),
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NotStarted {
    /// The sync directory on disk does not match [`Start::directory`].
    OtherDirectory,
    /// The helper could not use the sync directory.
    Directory(Failure),
    /// The sync directory opened, but the user's login shell could not be started in it.
    Shell(Failure),
}

/// Messages sent from the running program back to `yonder exec`.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FromProgram {
    Started,
    Output(#[serde(with = "serde_bytes")] Vec<u8>),
    Errors(#[serde(with = "serde_bytes")] Vec<u8>),

    /// Sent after one [`ToProgram::Input`] chunk has been written to the program's stdin, freeing a slot in
    /// [`INPUT_WINDOW`].
    InputTaken,

    /// Final message, sent once the program has exited and every process holding its stdout or stderr pipe
    /// open has closed it.
    Ended {
        /// Exit code, or 128 plus the signal number that terminated the program.
        status: u8,
    },
}

/// Wraps a helper message in a [`Frame`] with `request_id` 0, because helper messages are not paired as
/// requests and replies.
pub fn frame<M>(message: M) -> Frame<M> {
    Frame {
        request_id: 0,
        message,
    }
}
