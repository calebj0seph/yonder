//! What `yonder exec` asks of the daemon, and how the two then talk.

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite, ReadHalf, WriteHalf, split};
use tokio_util::codec::{FramedRead, FramedWrite};

use super::Connection;
use crate::{
    config::ServerName,
    error::CliError,
    protocol::{
        exec::{FromProgram, ShellCommand},
        frame::{Frame, FrameCodec},
    },
    sync::name::SyncName,
};

#[derive(Debug, Serialize, Deserialize)]
pub struct ExecRequest {
    pub sync: SyncName,
    pub server: ServerName,
    /// As in [`Start`](crate::protocol::exec::Start), like `has_input`.
    pub command: ShellCommand,
    pub has_input: bool,
}

/// What the daemon sends after an [`ExecRequest`].
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Answer {
    /// Something that the user has to know, although the program can run.
    Warning(CliError),
    /// The daemon now asks the server to start the program. If no other answer comes, the program can have
    /// run.
    Starting,
    FromProgram(FromProgram),
    /// The last message, in place of the program's own.
    Failed(CliError),
}

/// Returns the error for a program whose end nobody has seen. `cause` says why.
pub fn outcome_unknown(cause: &str) -> CliError {
    CliError::new(
        "exec-outcome-unknown",
        1,
        format!("{cause}, so Yonder does not know what became of the program"),
        "The program may have run, as a whole or in part, so look with `ssh` at what it changed \
         before you run it again. `yonder exec` would first undo changes to copied files. If the \
         program still runs, the server ends it."
            .to_owned(),
    )
}

/// A connection that carries messages of type `Theirs` to this side, and `Ours` from it.
pub struct Frames<S, Theirs, Ours> {
    pub incoming: FramedRead<ReadHalf<S>, FrameCodec<Theirs>>,
    pub outgoing: FramedWrite<WriteHalf<S>, FrameCodec<Ours>>,
}

impl<S: AsyncRead + AsyncWrite> Connection<S> {
    /// Turns a connection of lines into one of frames. Both sides do this right after the
    /// [`ExecRequest`], and the command sends nothing more until the program has started, so no frame has
    /// arrived yet.
    pub fn into_frames<Theirs, Ours>(self) -> Frames<S, Theirs, Ours> {
        let (reader, writer) = split(self.0.into_inner());
        Frames {
            incoming: FramedRead::new(reader, FrameCodec::new()),
            outgoing: FramedWrite::new(writer, FrameCodec::new()),
        }
    }
}

/// Returns the next message, or `None` when the other side has gone.
pub async fn next<S: AsyncRead, M>(
    incoming: &mut FramedRead<ReadHalf<S>, FrameCodec<M>>,
) -> Option<M>
where
    M: serde::de::DeserializeOwned,
{
    let frame = incoming.next().await?.ok();
    frame.map(|Frame { message, .. }| message)
}
