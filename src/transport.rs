//! Connections to a server through the system's `ssh` program.

use std::time::Duration;

use tokio::{
    process::Child,
    task::JoinHandle,
    time::{Instant, timeout, timeout_at},
};
use tokio_io_timeout::TimeoutReader;

use crate::protocol::{
    frame::FrameError,
    hello::{ClientDetails, HelloError, ServerDetails, greet_server},
    message::{Reply, Request},
};
use error::{ConnectError, Ending, diagnose};
use link::{ANSWER_QUEUE_LENGTH, LimitedReader, Link, LinkError, link};
use output::OutputReader;
use process::{Pipes, Reader, SshProcess};
use remote::{DataRoot, SshCommand};

pub mod destination;
pub mod error;
pub mod helper;
pub mod link;
mod output;
pub use output::escape_controls;
pub mod process;
pub mod program;
pub mod remote;
pub mod stream;

/// Maximum time either side waits for the peer's hello. On the client this covers both SSH login and the
/// first ping.
pub const CONNECT_TIME_LIMIT: Duration = Duration::from_secs(15);

/// Maximum time to wait for `ssh` to exit after its output ends.
const EXIT_TIME_LIMIT: Duration = Duration::from_secs(2);

/// Live connection to a server that has completed the hello handshake and answered a ping. Dropping it kills
/// `ssh`.
pub struct Connection {
    pub software_version: String,
    pub server: ServerDetails,
    /// Round-trip time of the first ping.
    pub round_trip: Duration,
    pub link: Link<Request, Reply>,
    /// Task handle that finishes when the connection ends and returns why.
    pub ended: JoinHandle<Result<(), LinkError>>,
    /// Underlying `ssh` child process, or `None` in tests that connect both sides in memory.
    pub ssh: Option<Child>,
}

/// Starts `ssh`, exchanges hellos with the server, verifies that the server uses `root`, and waits for a
/// ping reply.
///
/// On Windows, a failure that overlapped pipes could have caused triggers one retry using ordinary pipes,
/// which are about ten times slower for uploads but work with every `ssh` build.
pub async fn connect(
    ssh: &SshCommand,
    root: &DataRoot,
    details: &ClientDetails,
) -> Result<Connection, ConnectError> {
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

async fn open(ssh: &SshCommand, details: &ClientDetails) -> Result<Connection, ConnectError> {
    #[cfg(windows)]
    match attempt(ssh, Pipes::Overlapped, details).await {
        Err(error) if error.could_be_caused_by_pipes() => {}
        result => return result,
    }

    attempt(ssh, Pipes::Ordinary, details).await
}

async fn attempt(
    ssh: &SshCommand,
    pipes: Pipes,
    details: &ClientDetails,
) -> Result<Connection, ConnectError> {
    let SshProcess {
        child,
        stdin: mut writer,
        stdout,
        stderr,
    } = start(ssh, pipes).await?;

    let deadline = Instant::now() + CONNECT_TIME_LIMIT;
    let (greeting, mut child, stderr) = greeted(
        child,
        stderr,
        deadline,
        greet_server(limited(stdout), &mut writer, details),
    )
    .await?;

    let (mut link, carry) = link(greeting.frames, writer, ANSWER_QUEUE_LENGTH);
    let carried = tokio::spawn(carry);

    // The server sends its hello without waiting for ours, so only a ping reply proves our write path works.
    let round_trip = timeout_at(deadline, link.round_trip.wait_for(Option::is_some))
        .await
        .map(|answer| answer.ok().and_then(|round_trip| *round_trip));
    match round_trip {
        Ok(Some(round_trip)) => Ok(Connection {
            software_version: greeting.software_version,
            server: greeting.details,
            round_trip,
            link,
            ended: carried,
            ssh: Some(child),
        }),

        Ok(None) => match carried.await {
            Ok(Err(LinkError::Frame(error @ FrameError::UnknownMessage { .. }))) => {
                Err(ConnectError::UnknownMessage(error))
            }
            _ => Err(diagnose_closed(child, stderr).await),
        },

        Err(_) => {
            let _ = child.kill().await;
            Err(ConnectError::NoReply(stderr.finish().await))
        }
    }
}

async fn start(ssh: &SshCommand, pipes: Pipes) -> Result<SshProcess, ConnectError> {
    let started = SshProcess::start(ssh, pipes).await;
    started.map_err(|source| ConnectError::Start {
        program: ssh.program.clone(),
        source,
    })
}

fn limited(reader: Reader) -> LimitedReader<Reader> {
    Box::pin(TimeoutReader::new(reader))
}

/// Waits for the hello or banner from the remote command started by `ssh`, or diagnoses why none arrived.
async fn greeted<G>(
    mut child: Child,
    stderr: OutputReader,
    deadline: Instant,
    greeting: impl Future<Output = Result<G, HelloError>>,
) -> Result<(G, Child, OutputReader), ConnectError> {
    match timeout_at(deadline, greeting).await {
        Ok(Ok(greeting)) => Ok((greeting, child, stderr)),
        Ok(Err(error @ HelloError::VersionMismatch { .. })) => {
            Err(ConnectError::VersionMismatch(error))
        }
        Ok(Err(error @ HelloError::ControlCharacter)) => Err(ConnectError::UnusablePath(error)),
        Ok(Err(error)) if error.is_from_server() => Err(ConnectError::NoHelper),
        Ok(Err(error @ (HelloError::NotHello { .. } | HelloError::Encoding(_)))) => {
            Err(ConnectError::OutputCorrupt(error))
        }
        Ok(Err(HelloError::Refused(refusal))) => Err(ConnectError::Refused(refusal)),
        Ok(Err(HelloError::Closed | HelloError::Io(_))) => {
            Err(diagnose_closed(child, stderr).await)
        }
        Err(_) => {
            // Stderr only reaches EOF once `ssh` exits. Killing fails only if `ssh` has already exited.
            let _ = child.kill().await;
            Err(diagnose(Ending::TimedOut, stderr.finish().await))
        }
    }
}

/// Diagnoses why the connection closed, waiting briefly for `ssh` to exit so we can inspect its exit code.
async fn diagnose_closed(mut ssh: Child, stderr: OutputReader) -> ConnectError {
    let status = timeout(EXIT_TIME_LIMIT, ssh.wait()).await;
    let exit_code = status.ok().and_then(Result::ok).and_then(|s| s.code());
    diagnose(Ending::Closed { exit_code }, stderr.finish().await)
}
