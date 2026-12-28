//! What a client and `yonder exec-helper` say to each other.
//!
//! The helper sends its [banner](super::hello), and waits for [`Start`]. After that, both sides send
//! messages at any time, until the helper sends [`Ended`](FromProgram::Ended) or either side closes the
//! connection.

use serde::{Deserialize, Serialize};

use super::{
    frame::Frame,
    message::{DirectoryId, Failure, SyncKey},
};
use crate::sync::id::Id;

/// The most output or input that one message has, in bytes.
pub const CHUNK_LENGTH: usize = 32 * 1024;

/// The number of [`Input`](ToProgram::Input) messages that a client can send before the program has taken
/// the first. The helper can therefore always read the next message, such as an interrupt, even when the
/// program reads nothing.
pub const INPUT_WINDOW: usize = 64;

/// The most that the program's name and its arguments can take up together, in bytes. A command line
/// through `ssh` has the same limit, because Linux allows one argument of the shell no more.
pub const MAX_ARGUMENTS_LENGTH: usize = 128 * 1024;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ToHelper {
    /// The first message, which comes only once.
    Start(Start),
    ToProgram(ToProgram),
    /// Ends the program and everything else in its session. The connection closes when they are gone.
    End,
}

/// The program that the helper starts in the directory of a sync.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Start {
    /// The directory to which the client has flushed the sync.
    pub directory: FlushedDirectory,
    /// The client to which the data root has to belong.
    pub client: Id,
    pub sync: SyncKey,
    /// The name or path of the program, and its arguments. They are bytes, because they need not be valid
    /// Unicode on Linux.
    pub command: Vec<Vec<u8>>,
    /// Whether the client sends input. The program's input is otherwise empty.
    pub has_input: bool,
}

/// Tells a directory from every other one on any machine. A copy of it is another one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlushedDirectory {
    /// The one of [`ServerDetails`](super::hello::ServerDetails).
    pub boot_id: String,
    pub id: DirectoryId,
}

/// What `yonder exec` sends to the program.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ToProgram {
    /// At most [`CHUNK_LENGTH`] bytes, and at most [`INPUT_WINDOW`] messages that the program has not taken.
    Input(Vec<u8>),
    EndInput,
    /// Sends `SIGINT` to the program and everything else in its session.
    Interrupt,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FromHelper {
    /// The last message, when no program has run.
    NotStarted(NotStarted),
    FromProgram(FromProgram),
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NotStarted {
    /// The directory of the sync is not [`Start::directory`].
    OtherDirectory,
    /// The helper cannot use the directory of the sync.
    Directory(Failure),
    /// The directory is there, but the system does not allow the helper to run the program, usually because its
    /// file is not executable.
    ProgramForbidden(Failure),
    /// The file of the program is there, but not the interpreter that its first line names.
    InterpreterMissing(Failure),
    /// The directory is there, and the program could not be started in it for another reason.
    Program(Failure),
}

/// What `yonder exec` receives from the program.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FromProgram {
    Started,
    Output(Vec<u8>),
    Errors(Vec<u8>),
    /// The program has taken one [`Input`](ToProgram::Input) message, so the client can send another.
    InputTaken,
    /// The last message. The program has ended, and nobody has its output or errors open any more.
    Ended {
        /// The program's exit code, or 128 plus the number of the signal that ended it.
        status: u8,
    },
}

/// Puts a message in a frame. The ID is always zero, because no message answers another one.
pub fn frame<M>(message: M) -> Frame<M> {
    Frame {
        request_id: 0,
        message,
    }
}
