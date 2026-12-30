//! The client daemon, which is one background process for each user.

use std::{
    fs, io,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use tokio::{select, sync::mpsc};
use tracing::{info, warn};

use crate::{
    config::{self, ConfigError},
    ipc::{self, Connection, Endpoint, Listener, Request, ServerStream, Status},
};
use directory::StateDirectory;
use registry::Registry;
use syncs::Syncs;

mod bulk;
mod client;
pub use client::{AnyDaemon, Daemon, connect, start, stop};
pub mod directory;
mod exec;
#[cfg(test)]
mod fake;
mod launch;
pub mod local;
mod log;
mod primary;
pub(crate) mod registry;
mod servers;
pub use servers::LOGIN_REFUSED;
mod syncs;
#[cfg(test)]
mod tests;
mod watcher;

/// The reason that a command could not use the daemon, or that the daemon could not run.
#[derive(Debug, thiserror::Error)]
pub enum DaemonError {
    #[error("could not find your home directory: {0}")]
    NoHomeDirectory(#[from] etcetera::HomeDirError),
    #[error("could not use the state directory `{}`: {source}", .path.display())]
    StateDirectory { path: PathBuf, source: io::Error },
    #[error("a daemon is running, but its address in `{}` is unreadable: {source}", .path.display())]
    EndpointFile { path: PathBuf, source: io::Error },
    #[error("the daemon did not answer in time")]
    NotAnswering,
    #[error(
        "the daemon is from another build of `yonder`. It is {theirs}, and this command is {}",
        crate::BUILD
    )]
    OtherBuild { theirs: String },
    #[error("could not start the daemon: {0}")]
    Start(#[source] io::Error),
    #[error("the daemon stopped before it answered")]
    Stopped,
    #[error("could not read the list of syncs in `{}`: {source}", .path.display())]
    Registry { path: PathBuf, source: io::Error },
    #[error(transparent)]
    Config(#[from] ConfigError),
}

/// How [`run`] ended.
pub enum Ending {
    AlreadyRunning,
    Stopped,
}

/// Runs the daemon in this process until a command stops it.
pub async fn run(directory: &StateDirectory) -> Result<Ending, DaemonError> {
    // The operating system releases the lock when a daemon crashes.
    let Some(lock) = directory.lock().await? else {
        return Ok(Ending::AlreadyRunning);
    };
    // The address in the file of a daemon that crashed can now belong to another program.
    let _ = fs::remove_file(directory.endpoint());
    #[cfg(windows)]
    directory
        .restrict()
        .map_err(|source| directory.error(source))?;
    log::start(directory).map_err(|source| directory.error(source))?;
    let path = directory.registry();
    let registry = Registry::open(path.clone())
        .map_err(|source| DaemonError::Registry { path, source })
        .inspect_err(|error| tracing::error!("{error}"))?;
    let syncs = Arc::new(Syncs::new(
        registry,
        config::default_path()?,
        directory.caches(),
        servers::dial_with_ssh(),
        servers::dial_helper_with_ssh(),
        watcher::watch_with_notify(),
        syncs::watch::CHECK_INTERVAL,
    ));

    let endpoint = Endpoint::new(directory.path()).map_err(DaemonError::Start)?;
    let mut listener = endpoint.listen().map_err(DaemonError::Start)?;
    endpoint
        .write(&directory.endpoint())
        .map_err(|source| directory.error(source))?;
    info!("started {} as process {}", crate::BUILD, std::process::id());

    // This can take a while, and the first command must not wait for it.
    let watching = Arc::clone(&syncs);
    tokio::spawn(async move { watching.watch_all().await });
    let stopping = serve(&mut listener, endpoint, Arc::clone(&syncs)).await;
    if let Err(error) = syncs.store_deletions().await {
        warn!(
            "could not store which directories were deleted: {}",
            error.message
        );
    }
    // A file that stays behind only costs the next command an attempt to connect.
    let _ = fs::remove_file(directory.endpoint());
    info!("stopped");
    // The end of the connections tells the commands that the lock is free. On Windows, it ends with the listener.
    drop(lock);
    drop((stopping, listener));
    Ok(Ending::Stopped)
}

/// The connections of the commands that wait for the end of the daemon.
type Stopping = (
    Connection<ServerStream>,
    mpsc::UnboundedReceiver<Connection<ServerStream>>,
);

/// Answers commands until one asks the daemon to stop. The caller keeps the returned connections open until
/// another daemon can start.
///
/// The caller keeps the listener until the daemon ends, because another program could otherwise take the
/// address while the daemon still answers.
async fn serve(listener: &mut Listener, endpoint: Endpoint, syncs: Arc<Syncs>) -> Stopping {
    let endpoint = Arc::new(endpoint);
    let started = Instant::now();
    let (stop, mut stopped) = mpsc::unbounded_channel();
    loop {
        select! {
            connection = ipc::accept(listener) => match connection {
                Ok(connection) => {
                    let (endpoint, stop) = (Arc::clone(&endpoint), stop.clone());
                    let syncs = Arc::clone(&syncs);
                    tokio::spawn(async move {
                        if let Err(error) = answer(connection, &endpoint, started, &syncs, stop).await {
                            warn!("lost the connection to a command: {error}");
                        }
                    });
                }
                Err(error) => {
                    warn!("could not accept a command: {error}");
                    // Accepting keeps failing while the process has too many open files.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
            Some(connection) = stopped.recv() => return (connection, stopped),
        }
    }
}

async fn answer(
    mut connection: Connection<ServerStream>,
    endpoint: &Endpoint,
    started: Instant,
    syncs: &Arc<Syncs>,
    stop: mpsc::UnboundedSender<Connection<ServerStream>>,
) -> io::Result<()> {
    endpoint.greet(&mut connection).await?;
    let mut flushed = None;
    while let Some(request) = connection.receive().await? {
        match request {
            Request::Status => {
                let status = Status {
                    process_id: std::process::id(),
                    uptime_seconds: started.elapsed().as_secs(),
                };
                connection.send(&status).await?;
            }
            Request::Sync(request) if request.ends_with_command() => {
                let answer = tokio::select! {
                    answer = syncs.answer(request) => answer,
                    // The command sends nothing before the answer, so it has gone.
                    _ = connection.receive::<Request>() => break,
                };
                flushed = answer.flushed;
                connection.send_line(answer.text).await?;
            }
            // Nothing cancels this when the command goes away, so a sync is never left half created
            // or half deleted because of that.
            Request::Sync(request) => {
                let answer = syncs.answer(request).await;
                connection.send_line(answer.text).await?;
            }
            Request::Exec(request) => {
                exec::run(request, connection.into_frames(), syncs).await;
                break;
            }
            Request::Received => {
                if let Some(flushed) = flushed.take() {
                    syncs.confirm(&flushed).await;
                }
                connection.send(&()).await?;
            }
            Request::Stop => {
                // Sending fails only when the daemon has ended already.
                let _ = stop.send(connection);
                break;
            }
        }
    }
    Ok(())
}
