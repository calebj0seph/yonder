//! How a command finds, starts and stops the daemon.

use std::{io, time::Duration};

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
    let mut launched = None;
    let mut is_in_job = false;

    loop {
        if let Some(daemon) = connect(directory).await? {
            return Ok((daemon, is_in_job));
        }

        if Instant::now() >= deadline {
            return Err(DaemonError::NotAnswering);
        }

        if needs_launch(&mut launched, directory)? {
            let (process, stays_in_job) = launch::launch(directory.path())
                .await
                .map_err(DaemonError::Start)?;
            launched = Some(process);
            is_in_job = stays_in_job;
        }

        sleep(RETRY_INTERVAL).await;
    }
}

/// Returns whether to launch a daemon process, because we have not launched one yet or the last one exited
/// with status 0.
fn needs_launch(
    launched: &mut Option<launch::Process>,
    directory: &StateDirectory,
) -> Result<bool, DaemonError> {
    let Some(process) = launched else {
        return Ok(true);
    };

    match launch::exit_code(process).map_err(DaemonError::Start)? {
        None => Ok(false),
        Some(0) => Ok(true),
        Some(code) => {
            // The daemon has no way to tell us its error, so look for the one that the user has to act on.
            let path = directory.registry();
            if let Err(source) = Registry::open(path.clone()) {
                return Err(DaemonError::Registry { path, source });
            }

            let message = format!("the process exited with code {code}");
            Err(DaemonError::Start(io::Error::other(message)))
        }
    }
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
