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

/// The longest that either side waits for the other side's hello. On the client this includes the
/// time that `ssh` takes to log in, and the first ping.
pub const CONNECT_TIME_LIMIT: Duration = Duration::from_secs(15);

/// The longest wait for `ssh` to exit after its output ends.
const EXIT_TIME_LIMIT: Duration = Duration::from_secs(2);

/// A connection to a server that has answered the hello and a ping. Dropping it ends `ssh`.
pub struct Connection {
    pub software_version: String,
    pub server: ServerDetails,
    /// The time that the first ping took.
    pub round_trip: Duration,
    pub link: Link<Request, Reply>,
    /// Ends with the connection, and then says why.
    pub ended: JoinHandle<Result<(), LinkError>>,
    /// The process that carries the connection. A test can join both sides without one.
    pub ssh: Option<Child>,
}

/// Starts `ssh`, exchanges hellos with the server, checks that the server uses `root`, and waits
/// for the answer to a ping.
///
/// On Windows a failure that the pipes could have caused leads to one more attempt, over
/// ordinary pipes. Those are about ten times slower for uploads, and every `ssh` can use them.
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
    let greeting = greet_server(limited(stdout), &mut writer, details);
    let (greeting, mut child, stderr) = greeted(child, stderr, deadline, greeting).await?;

    let (mut link, carry) = link(greeting.frames, writer, ANSWER_QUEUE_LENGTH);
    let carried = tokio::spawn(carry);
    // The server's hello does not depend on ours, so only an answer shows that our side of the
    // connection works.
    let answer = timeout_at(deadline, link.round_trip.wait_for(Option::is_some)).await;
    let round_trip = answer.map(|answer| answer.ok().and_then(|round_trip| *round_trip));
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

/// Waits for the greeting of what `ssh` runs on the server, or finds the reason that there is none.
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
            // The output ends only when `ssh` does. Killing fails only if `ssh` has already exited.
            let _ = child.kill().await;
            Err(diagnose(Ending::TimedOut, stderr.finish().await))
        }
    }
}

/// Finds the reason that the connection closed.
async fn diagnose_closed(mut ssh: Child, stderr: OutputReader) -> ConnectError {
    let status = timeout(EXIT_TIME_LIMIT, ssh.wait()).await;
    let exit_code = status.ok().and_then(Result::ok).and_then(|s| s.code());
    diagnose(Ending::Closed { exit_code }, stderr.finish().await)
}
