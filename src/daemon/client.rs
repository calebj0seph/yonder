//! How a command finds, starts and stops the daemon.

use std::{io, time::Duration};

use tokio::time::{Instant, sleep, timeout, timeout_at};

use serde::de::DeserializeOwned;

use super::{DaemonError, directory::StateDirectory, launch};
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

/// The longest wait for the daemon to start, to greet a command, to report its status or to stop.
const TIME_LIMIT: Duration = Duration::from_secs(10);

const RETRY_INTERVAL: Duration = Duration::from_millis(10);

/// A running daemon of any build, which a command can only stop.
pub struct AnyDaemon {
    connection: Connection<ClientStream>,
    build: String,
}

/// A running daemon of our own build.
pub struct Daemon(Connection<ClientStream>);

/// Connects to the daemon, or returns `None` when none is running. It waits for a daemon that is
/// starting.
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

/// Connects to the daemon, and starts one when none is running.
///
/// Several commands can do this at once. Each starts a process, and the lock lets one of them
/// become the daemon. The others exit with success. When such a process has exited and there is no
/// daemon, the process that held the lock was a daemon that was about to stop, so we start another.
///
/// The second value says whether this started it in a job object of Windows, which can end it at any time.
pub async fn start(directory: &StateDirectory) -> Result<(AnyDaemon, bool), DaemonError> {
    let deadline = Instant::now() + TIME_LIMIT;
    let (mut launched, mut is_in_job) = (None, false);
    loop {
        if let Some(daemon) = connect(directory).await? {
            return Ok((daemon, is_in_job));
        }
        if Instant::now() >= deadline {
            return Err(DaemonError::NotAnswering);
        }
        let needs_process = match &mut launched {
            None => true,
            Some(process) => match launch::exit_code(process).map_err(DaemonError::Start)? {
                None => false,
                Some(0) => true,
                Some(code) => {
                    let message = format!("its process ended with exit code {code}");
                    return Err(DaemonError::Start(io::Error::other(message)));
                }
            },
        };
        if needs_process {
            let process;
            (process, is_in_job) = launch::launch(directory.path()).map_err(DaemonError::Start)?;
            launched = Some(process);
        }
        sleep(RETRY_INTERVAL).await;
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

    /// Stops the daemon, and returns when another one can start.
    async fn stop(mut self) -> Result<(), DaemonError> {
        let closed = async {
            // The daemon has accepted this connection and closes it only when it ends, so an error also means
            // that it has gone.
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
        let reply = async {
            self.0.send(&Request::Status).await?;
            self.0.receive().await
        };
        let reply = timeout(TIME_LIMIT, reply).await;
        let reply = reply.map_err(|_| DaemonError::NotAnswering)?;
        reply.ok().flatten().ok_or(DaemonError::Stopped)
    }

    /// Tells the daemon that this command has the answer to its request.
    pub async fn confirm(&mut self) {
        let confirmed = async {
            self.0.send(&Request::Received).await?;
            self.0.receive::<()>().await
        };
        // Without it, the next flush only repeats what this one says.
        let _ = timeout(TIME_LIMIT, confirmed).await;
    }

    /// Asks for a program to run on a server, and returns the connection that then belongs to it.
    pub async fn exec(
        mut self,
        request: ExecRequest,
    ) -> Result<Frames<ClientStream, Answer, ToProgram>, DaemonError> {
        let sent = self.0.send(&Request::Exec(request)).await;
        sent.map_err(|_| DaemonError::Stopped)?;
        Ok(self.0.into_frames())
    }

    /// Returns the answer to a request about syncs. The wait has no time limit, because deleting many
    /// files can take long. It ends when the daemon does.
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
