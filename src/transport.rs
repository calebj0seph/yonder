//! Connections to a server through the system's `ssh` program.

use std::time::Duration;

use tokio::{process::Child, time::timeout};
use tokio_util::codec::FramedRead;

use crate::protocol::{
    frame::FrameCodec,
    hello::{ClientDetails, HelloError, ServerDetails, greet_server},
};
use error::{ConnectError, Ending, diagnose};
use process::{Pipes, Reader, SshProcess, Writer};
use remote::{DataRoot, SshCommand};

pub mod destination;
pub mod error;
mod output;
pub use output::escape_controls;
pub mod process;
pub mod program;
pub mod remote;

/// The longest that either side waits for the other side's hello. On the client this includes
/// the time that `ssh` takes to log in.
pub const HELLO_TIME_LIMIT: Duration = Duration::from_secs(15);

/// The longest wait for `ssh` to exit after its output ends.
const EXIT_TIME_LIMIT: Duration = Duration::from_secs(2);

/// A connection to a server that has answered the hello. Dropping it ends `ssh`.
pub struct Connection<M> {
    pub software_version: String,
    pub server: ServerDetails,
    pub frames: FramedRead<Reader, FrameCodec<M>>,
    pub writer: Writer,
    _ssh: Child,
}

/// Starts `ssh`, exchanges hellos with the server, and checks that the server uses `root`.
///
/// On Windows a failure that the pipes could have caused leads to one more attempt, over
/// ordinary pipes. Those are about ten times slower for uploads, and every `ssh` can use them.
pub async fn connect<M>(
    ssh: &SshCommand,
    root: &DataRoot,
    details: &ClientDetails,
) -> Result<Connection<M>, ConnectError> {
    let connection = open(ssh, details).await?;
    if root.matches(&connection.server) {
        Ok(connection)
    } else {
        Err(ConnectError::RootMismatch {
            configured: root.clone(),
            actual: connection.server.root,
        })
    }
}

async fn open<M>(ssh: &SshCommand, details: &ClientDetails) -> Result<Connection<M>, ConnectError> {
    #[cfg(windows)]
    match attempt(ssh, Pipes::Overlapped, details).await {
        Err(error) if error.could_be_caused_by_pipes() => {}
        result => return result,
    }
    attempt(ssh, Pipes::Ordinary, details).await
}

async fn attempt<M>(
    ssh: &SshCommand,
    pipes: Pipes,
    details: &ClientDetails,
) -> Result<Connection<M>, ConnectError> {
    let SshProcess {
        mut child,
        stdin: mut writer,
        stdout,
        stderr,
    } = SshProcess::start(ssh, pipes)
        .await
        .map_err(|source| ConnectError::Start {
            program: ssh.program.clone(),
            source,
        })?;

    match timeout(HELLO_TIME_LIMIT, greet_server(stdout, &mut writer, details)).await {
        Ok(Ok(greeting)) => Ok(Connection {
            software_version: greeting.software_version,
            server: greeting.details,
            frames: greeting.frames,
            writer,
            _ssh: child,
        }),
        Ok(Err(error @ HelloError::VersionMismatch { .. })) => {
            Err(ConnectError::VersionMismatch(error))
        }
        Ok(Err(error @ (HelloError::NotHello { .. } | HelloError::Encoding(_)))) => {
            Err(ConnectError::OutputCorrupt(error))
        }
        Ok(Err(HelloError::Refused(refusal))) => Err(ConnectError::Refused(refusal)),
        Ok(Err(HelloError::Closed | HelloError::Io(_))) => {
            let status = timeout(EXIT_TIME_LIMIT, child.wait()).await;
            let exit_code = status.ok().and_then(Result::ok).and_then(|s| s.code());
            Err(diagnose(
                Ending::Closed { exit_code },
                stderr.finish().await,
            ))
        }
        Err(_) => {
            // The output ends only when `ssh` does. Killing fails only if `ssh` has already exited.
            let _ = child.kill().await;
            Err(diagnose(Ending::TimedOut, stderr.finish().await))
        }
    }
}
