//! Connections to `yonder exec-helper`, each of which runs one program.

use tokio::{process::Child, task::JoinHandle, time::Instant};

use super::{
    CONNECT_TIME_LIMIT,
    error::ConnectError,
    greeted, limited,
    link::{Link, LinkError, QUEUE_LENGTH, link},
    process::{Pipes, SshProcess},
    remote::SshCommand,
    start,
};
use crate::protocol::{
    exec::{FromHelper, ToHelper},
    hello::receive_banner,
};

/// A connection to a helper that waits for a program to start. Dropping it ends `ssh`, and the helper then
/// ends the program.
///
/// The login is over, so whoever has this can start one program on the server, as the user of the login. The
/// helper has opened nothing there before that.
pub struct HelperConnection {
    pub link: Link<ToHelper, FromHelper>,
    /// Ends with the connection, and then says why.
    pub ended: JoinHandle<Result<(), LinkError>>,
    /// The process that carries the connection. A test can join both sides without one.
    pub ssh: Option<Child>,
}

/// Starts `ssh`, and waits for the helper's banner.
///
/// On Windows a failure that the pipes could have caused leads to one more attempt, as in
/// [`connect`](super::connect). This does not wait for a ping, because the program would then start a round
/// trip later.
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
    let banner = receive_banner(limited(stdout));
    let (greeting, ssh, _) = greeted(child, stderr, deadline, banner).await?;
    let (link, carry) = link(greeting.frames, stdin, QUEUE_LENGTH);
    Ok(HelperConnection {
        link,
        ended: tokio::spawn(carry),
        ssh: Some(ssh),
    })
}
