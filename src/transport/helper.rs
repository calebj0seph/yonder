//! Connections to `yonder exec-helper`, each running one remote program.

use tokio::{process::Child, task::JoinHandle, time::Instant};
use tokio_io_timeout::TimeoutReader;

use super::{
    CONNECT_TIME_LIMIT,
    error::ConnectError,
    greeted,
    link::{Link, LinkError, QUEUE_LENGTH, SILENCE_LIMIT, link},
    process::{Pipes, SshProcess},
    remote::SshCommand,
    start,
};
use crate::protocol::{
    exec::{FromHelper, ToHelper},
    hello::receive_banner,
};

/// Connection to a helper waiting to start a program. Dropping it kills `ssh`, which causes the helper to
/// terminate the program.
///
/// Because SSH login is already complete, anyone holding this connection can start one program on the server
/// as the logged-in user. Until then, the helper has opened nothing on the server.
pub struct HelperConnection {
    pub link: Link<ToHelper, FromHelper>,
    /// Task handle that finishes when the connection ends and returns why.
    pub ended: JoinHandle<Result<(), LinkError>>,
    /// Underlying `ssh` child process, or `None` in tests that connect both sides in memory.
    pub ssh: Option<Child>,
}

/// Starts `ssh` and waits for the helper's banner.
///
/// On Windows, a failure that overlapped pipes could have caused triggers one retry using ordinary pipes, as
/// in [`connect`](super::connect). Unlike [`connect`](super::connect), this does not wait for a ping,
/// because doing so would delay starting the program by a round trip.
pub async fn connect(ssh: &SshCommand) -> Result<HelperConnection, ConnectError> {
    #[cfg(windows)]
    match attempt(ssh, Pipes::Overlapped).await {
        Err(error) if error.could_be_caused_by_pipes() => {}
        result => return result,
    }

    attempt(ssh, Pipes::Ordinary).await
}

async fn attempt(ssh: &SshCommand, pipes: Pipes) -> Result<HelperConnection, ConnectError> {
    let SshProcess {
        child,
        stdin,
        stdout,
        stderr,
    } = start(ssh, pipes).await?;

    let deadline = Instant::now() + CONNECT_TIME_LIMIT;
    let banner = receive_banner(Box::pin(TimeoutReader::new(stdout)));
    let (greeting, ssh, _) = greeted(child, stderr, deadline, banner).await?;

    let (link, carry) = link(greeting.frames, stdin, Some(SILENCE_LIMIT), QUEUE_LENGTH);
    Ok(HelperConnection {
        link,
        ended: tokio::spawn(carry),
        ssh: Some(ssh),
    })
}
