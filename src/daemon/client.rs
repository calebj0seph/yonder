//! How a command finds, starts and stops the daemon.

use std::{io, process::Command, time::Duration};

use tokio::time::{Instant, sleep, timeout, timeout_at};

use serde::de::DeserializeOwned;

use super::{DaemonError, directory::StateDirectory, launch, registry::Registry};
use crate::{
    error::CliError,
    ipc::{
        ClientStream, Connection, Endpoint, Request, Status,
        exec::{Answer, ExecRequest, Frames},
        sync::SyncRequest,
    },
    own_program,
    protocol::exec::ToProgram,
};

#[cfg(test)]
mod tests;

/// Maximum wait for the daemon to start, complete the handshake, report its status or stop.
const TIME_LIMIT: Duration = Duration::from_secs(10);

const RETRY_INTERVAL: Duration = Duration::from_millis(10);

/// Connection to a running daemon of any build. Can only be stopped until checked with
/// [`require_our_build`](Self::require_our_build).
pub struct AnyDaemon {
    connection: Connection<ClientStream>,
    build: String,
}

/// Connection to a running daemon of our own build.
pub struct Daemon(Connection<ClientStream>);

/// Connects to the running daemon, waiting if one is still starting, or returns `None` if none is running.
pub async fn connect(directory: &StateDirectory) -> Result<Option<AnyDaemon>, DaemonError> {
    let deadline = Instant::now() + TIME_LIMIT;
    while directory.has_daemon()? {
        match try_connect(directory, deadline).await {
            Ok(daemon) => return Ok(Some(daemon)),
            Err(error) if Instant::now() >= deadline => return Err(error),
            Err(_) => sleep(RETRY_INTERVAL).await,
        }
    }

    Ok(None)
}

async fn try_connect(
    directory: &StateDirectory,
    deadline: Instant,
) -> Result<AnyDaemon, DaemonError> {
    let path = directory.endpoint();
    let endpoint =
        Endpoint::read(&path).map_err(|source| DaemonError::EndpointFile { path, source })?;

    match timeout_at(deadline, endpoint.connect()).await {
        Ok(Ok((connection, build))) => Ok(AnyDaemon { connection, build }),
        _ => Err(DaemonError::NotAnswering),
    }
}

/// Connects to the daemon, starting one if none is running.
///
/// Several commands can call this concurrently, and one of them starts the daemon while the others wait. If
/// the process that we launched exits with status 0 and no daemon is running, a daemon that was stopping still
/// held the state directory lock, so we launch another.
///
/// The returned boolean is `true` if this call launched the daemon inside a Windows job object, which can
/// terminate the daemon at any time.
pub async fn start(directory: &StateDirectory) -> Result<(AnyDaemon, bool), DaemonError> {
    let deadline = Instant::now() + TIME_LIMIT;
    if let Some(daemon) = connect(directory).await? {
        return Ok((daemon, false));
    }

    // If each command launched a process, a slow one could become the daemon after another command had already
    // stopped the first daemon.
    let lock = timeout_at(deadline, directory.lock_start()).await;
    // While we waited, the command with the lock may have started the daemon, even if our time is over.
    if let Some(daemon) = connect(directory).await? {
        return Ok((daemon, false));
    }
    let _lock = lock.map_err(|_| DaemonError::NotAnswering)??;

    loop {
        let (launcher, is_in_job) = launch::launch(directory.path())
            .await
            .map_err(DaemonError::Start)?;
        let code = wait_for_launcher(launcher, deadline).await;

        // The daemon can answer even if something killed the launcher, or if the system has no exit code for
        // us because our caller ignores `SIGCHLD`.
        if let Some(daemon) = connect(directory).await? {
            return Ok((daemon, is_in_job));
        }

        let code = code?;
        if code != 0 {
            return Err(start_error(directory, code));
        }
        if Instant::now() >= deadline {
            return Err(DaemonError::NotAnswering);
        }
        sleep(RETRY_INTERVAL).await;
    }
}

/// Waits until the process that [`launch::launch`] started has ended, and returns its exit code.
async fn wait_for_launcher(
    mut launcher: launch::Process,
    deadline: Instant,
) -> Result<i32, DaemonError> {
    loop {
        if let Some(code) = launch::exit_code(&mut launcher).map_err(DaemonError::Start)? {
            return Ok(code);
        }
        if Instant::now() >= deadline {
            return Err(DaemonError::NotAnswering);
        }
        sleep(RETRY_INTERVAL).await;
    }
}

/// Returns the error for a daemon that could not start. The daemon has no way to tell us its error, so we look
/// for the one that the user has to act on.
fn start_error(directory: &StateDirectory, code: i32) -> DaemonError {
    let path = directory.registry();
    if let Err(source) = Registry::open(path.clone()) {
        return DaemonError::Registry { path, source };
    }

    let message = format!("the process exited with code {code}");
    DaemonError::Start(io::Error::other(message))
}

/// Starts the daemon as a child process, and waits until a daemon answers or the child process has ended.
/// Returns the exit code with which this process, started by [`launch::launch`], has to end.
///
/// Some programs end a command together with all its descendants. Once this process has ended, the daemon is
/// no descendant of the command any more.
pub async fn run_launcher(directory: &StateDirectory) -> Result<i32, DaemonError> {
    // WMI can take too long to start us, or something can kill the command. Then nobody waits for us or would
    // expect a daemon any more.
    if !directory.is_starting()? {
        return Ok(1);
    }

    let mut daemon = own_program()
        .and_then(|program| Command::new(program).args(["daemon", "run"]).spawn())
        .map_err(DaemonError::Start)?;

    while connect(directory).await?.is_none() {
        if let Some(status) = daemon.try_wait().map_err(DaemonError::Start)? {
            return Ok(status.code().unwrap_or(-1));
        }
        sleep(RETRY_INTERVAL).await;
    }

    Ok(0)
}

/// Stops the daemon, whatever its build, and returns whether one was running.
pub async fn stop(directory: &StateDirectory) -> Result<bool, DaemonError> {
    match connect(directory).await? {
        Some(daemon) => daemon.stop().await.map(|()| true),
        None => Ok(false),
    }
}

impl AnyDaemon {
    pub fn require_our_build(self) -> Result<Daemon, DaemonError> {
        if self.build == crate::BUILD {
            Ok(Daemon(self.connection))
        } else {
            Err(DaemonError::OtherBuild { theirs: self.build })
        }
    }

    /// Stops the daemon and returns once another daemon can start.
    async fn stop(mut self) -> Result<(), DaemonError> {
        let closed = async {
            // The daemon closes this connection only once it has stopped, so either EOF or an error means it
            // has stopped.
            let _ = self.connection.send(&Request::Stop).await;
            let _ = self.connection.receive::<()>().await;
        };
        timeout(TIME_LIMIT, closed)
            .await
            .map_err(|_| DaemonError::NotAnswering)
    }
}

impl Daemon {
    pub async fn status(&mut self) -> Result<Status, DaemonError> {
        let exchange = async {
            self.0.send(&Request::Status).await?;
            self.0.receive().await
        };
        let reply = timeout(TIME_LIMIT, exchange)
            .await
            .map_err(|_| DaemonError::NotAnswering)?;
        reply.ok().flatten().ok_or(DaemonError::Stopped)
    }

    /// Sends an `exec` request and returns the framed connection dedicated to that remote program.
    pub async fn exec(
        mut self,
        request: ExecRequest,
    ) -> Result<Frames<ClientStream, Answer, ToProgram>, DaemonError> {
        self.0
            .send(&Request::Exec(request))
            .await
            .map_err(|_| DaemonError::Stopped)?;
        Ok(self.0.into_frames())
    }

    /// Sends a sync request and returns the daemon's reply. There is no time limit because deleting many
    /// files can take a long time. The wait ends if the daemon stops.
    pub async fn ask<T: DeserializeOwned>(&mut self, request: SyncRequest) -> Result<T, CliError> {
        let reply = async {
            self.0.send(&Request::Sync(request)).await?;
            self.0.receive::<Result<T, CliError>>().await
        };
        match reply.await {
            Ok(Some(result)) => result,
            _ => Err(DaemonError::Stopped.into()),
        }
    }
}
