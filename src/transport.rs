//! Connections to a server through the system's `ssh` program.

use std::time::Duration;

use tokio::{
    process::Child,
    task::JoinHandle,
    time::{Instant, timeout, timeout_at},
};

use crate::{
    protocol::{
        frame::FrameError,
        hello::{ClientDetails, Greeting, HelloError, Role, ServerDetails, greet_server},
        message::{Message, Reply, Request},
    },
    sync::id::Id,
};
use error::{ConnectError, Ending, diagnose};
use link::{ANSWER_QUEUE_LENGTH, Link, LinkError, link_over_stream};
use output::OutputReader;
use process::{Pipes, Reader, SshProcess, Writer};
use remote::{DataRoot, SshCommand};
use stream::Connections;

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
    /// Connections that carry the link, of which this is the first.
    pub connections: Connections,
    /// Task handle that finishes when the connection ends and returns why.
    pub ended: JoinHandle<Result<(), LinkError>>,
    /// Underlying `ssh` child process, or `None` in tests that connect both sides in memory.
    pub ssh: Option<Child>,
}

/// Starts `ssh`, exchanges hellos with the server, verifies that the server uses `root`, and waits for a
/// ping reply.
pub async fn connect(ssh: &SshCommand, root: &DataRoot) -> Result<Connection, ConnectError> {
    let connection = with_fitting_pipes(|pipes| attempt(ssh, pipes)).await?;
    if root.matches(&connection.server) {
        Ok(connection)
    } else {
        Err(ConnectError::RootMismatch {
            configured: root.clone(),
            actual: connection.server.root,
        })
    }
}

/// Runs an attempt to connect. On Windows, a failure that overlapped pipes could have caused triggers one
/// retry using ordinary pipes, which are about ten times slower for uploads but work with every `ssh` build.
async fn with_fitting_pipes<C, F>(attempt: impl Fn(Pipes) -> F) -> Result<C, ConnectError>
where
    F: Future<Output = Result<C, ConnectError>>,
{
    #[cfg(windows)]
    match attempt(Pipes::Overlapped).await {
        Err(error) if error.could_be_caused_by_pipes() => {}
        result => return result,
    }

    attempt(Pipes::Ordinary).await
}

async fn attempt(ssh: &SshCommand, pipes: Pipes) -> Result<Connection, ConnectError> {
    let Login {
        greeting,
        writer,
        mut child,
        stderr,
        deadline,
    } = log_in(ssh, pipes, Role::Primary).await?;

    let (mut link, connections, carry) =
        link_over_stream(greeting.frames, writer, ANSWER_QUEUE_LENGTH);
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
            connections,
            ended: carried,
            ssh: Some(child),
        }),

        Ok(None) => match carried.await {
            Ok(Err(LinkError::Frame(FrameError::UnknownMessage))) => {
                Err(ConnectError::UnknownMessage)
            }
            _ => Err(diagnose_closed(child, stderr).await),
        },

        Err(_) => {
            let _ = child.kill().await;
            Err(ConnectError::NoReply(stderr.finish().await))
        }
    }
}

/// Extra connection to a server, which carries nothing until both sides have added it to the stream of the
/// primary connection. Dropping it kills `ssh`.
pub struct ExtraConnection {
    pub connection: stream::Connection,
    /// Name of the pipes that lead from the server process of the primary connection to this one, or `None`
    /// if the server could not create them.
    pub relay_name: Option<Id>,
    /// Underlying `ssh` child process, or `None` in tests that connect both sides in memory.
    pub ssh: Option<Child>,
}

/// Opens an extra connection to the server.
pub async fn connect_extra(ssh: &SshCommand) -> Result<ExtraConnection, ConnectError> {
    let ssh = ssh.without_sharing();
    with_fitting_pipes(|pipes| attempt_extra(&ssh, pipes)).await
}

async fn attempt_extra(ssh: &SshCommand, pipes: Pipes) -> Result<ExtraConnection, ConnectError> {
    let Login {
        greeting,
        writer,
        child,
        ..
    } = log_in(ssh, pipes, Role::Extra).await?;

    Ok(ExtraConnection {
        connection: stream::Connection::after_hello(greeting.frames, writer),
        relay_name: greeting.details.pipes,
        ssh: Some(child),
    })
}

/// Running `ssh` process whose server has sent its hello.
struct Login {
    greeting: Greeting<ServerDetails, Reader, Message<Reply>>,
    writer: Writer,
    child: Child,
    stderr: OutputReader,
    /// When [`CONNECT_TIME_LIMIT`] is over.
    deadline: Instant,
}

/// Starts `ssh` and exchanges hellos with the server.
async fn log_in(ssh: &SshCommand, pipes: Pipes, role: Role) -> Result<Login, ConnectError> {
    let SshProcess {
        child,
        stdin: mut writer,
        stdout,
        stderr,
    } = start(ssh, pipes).await?;

    let deadline = Instant::now() + CONNECT_TIME_LIMIT;
    let details = ClientDetails { role };
    let greeting = greet_server(stdout, &mut writer, &details);
    let (greeting, child, stderr) = greeted(child, stderr, deadline, greeting).await?;
    Ok(Login {
        greeting,
        writer,
        child,
        stderr,
        deadline,
    })
}

async fn start(ssh: &SshCommand, pipes: Pipes) -> Result<SshProcess, ConnectError> {
    let started = SshProcess::start(ssh, pipes).await;
    started.map_err(|source| ConnectError::Start {
        program: ssh.program.clone(),
        source,
    })
}

/// Waits briefly for `ssh` to finish closing the session, and then kills it. Without the wait, the login can
/// linger on the server for hours, because the reset Windows sends for a killed process can arrive too early
/// to count.
pub async fn end_ssh(ssh: Option<Child>) {
    if let Some(mut ssh) = ssh {
        let _ = timeout(Duration::from_secs(1), ssh.wait()).await;
    }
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
        Ok(Err(HelloError::VersionMismatch { ours, theirs })) => {
            Err(ConnectError::VersionMismatch {
                client: ours,
                server: theirs,
            })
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
