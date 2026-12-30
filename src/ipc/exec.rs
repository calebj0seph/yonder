//! Messages exchanged between `yonder exec` and the daemon.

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

    /// Command to run, with the same meaning as in [`Start`](crate::protocol::exec::Start) (as for
    /// `has_input`).
    pub command: ShellCommand,

    pub has_input: bool,
}

/// Messages the daemon sends to `yonder exec` after receiving an [`ExecRequest`].
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Answer {
    /// Non-fatal warning to show the user before the program runs.
    Warning(CliError),

    /// Sent before the daemon asks the server to start the program. If no further message arrives, the
    /// program may have run.
    Starting,

    FromProgram(FromProgram),

    /// Final message, sent instead of [`FromProgram::Ended`].
    Failed(CliError),
}

/// Builds the error reported when the program's outcome is unknown, using `cause` as the reason.
pub fn outcome_unknown(cause: &str) -> CliError {
    CliError::new(
        "exec-outcome-unknown",
        1,
        format!("{cause}, so Yonder cannot tell what happened to the program"),
        "The program may have run in full or in part. Check what it changed over `ssh` before \
         running the command again, because `yonder exec` would first undo changes to copied \
         files. If the program is still running, the server stops it."
            .to_owned(),
    )
}

/// Framed connection carrying incoming `Theirs` messages and outgoing `Ours` messages.
pub struct Frames<S, Theirs, Ours> {
    pub incoming: FramedRead<ReadHalf<S>, FrameCodec<Theirs>>,
    pub outgoing: FramedWrite<WriteHalf<S>, FrameCodec<Ours>>,
}

impl<S: AsyncRead + AsyncWrite> Connection<S> {
    /// Switches a line-based connection to framed messages. Both sides call this immediately after the
    /// [`ExecRequest`], and the command sends nothing else until the program starts, so no frame bytes are
    /// buffered in the line codec yet.
    pub fn into_frames<Theirs, Ours>(self) -> Frames<S, Theirs, Ours> {
        let (reader, writer) = split(self.0.into_inner());
        Frames {
            incoming: FramedRead::new(reader, FrameCodec::new()),
            outgoing: FramedWrite::new(writer, FrameCodec::new()),
        }
    }
}

/// Returns the next incoming message, or `None` when the connection closes or a read fails.
pub async fn next<S: AsyncRead, M>(
    incoming: &mut FramedRead<ReadHalf<S>, FrameCodec<M>>,
) -> Option<M>
where
    M: serde::de::DeserializeOwned,
{
    let frame = incoming.next().await?.ok();
    frame.map(|Frame { message, .. }| message)
}
