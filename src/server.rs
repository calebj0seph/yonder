//! The server's end of a connection, which `yonder serve` runs.

use std::path::Path;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio_io_timeout::TimeoutReader;

use crate::{
    protocol::{
        frame::Frame,
        hello::{HelloError, Refusal, ServerDetails, greet_client, refuse_client},
        message::{Failure, Reply, Request},
    },
    transport::{
        CONNECT_TIME_LIMIT,
        link::{Link, LinkError, link},
    },
};
#[cfg(has_server)]
use crate::{sandbox, transport::remote::DataRoot};
use lock::{LockError, RootLock};

mod lock;
#[cfg(has_server)]
mod root;
#[cfg(test)]
mod tests;

/// The reason that `yonder serve` stopped before the client closed the connection.
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error(transparent)]
    Hello(#[from] HelloError),
    #[error("the client sent no hello within {} seconds", CONNECT_TIME_LIMIT.as_secs())]
    NoHello,
    #[error(transparent)]
    Link(#[from] LinkError),
    #[error(transparent)]
    Lock(#[from] LockError),
}

/// Prepares the data root, and confines the process to it unless `is_sandboxed` is false.
///
/// Call it before the process reads anything from the client or starts a thread.
#[cfg(has_server)]
pub fn prepare(root: &DataRoot, is_sandboxed: bool) -> Result<ServerDetails, Refusal> {
    let native_home = etcetera::home_dir().ok();
    let home = native_home
        .as_deref()
        .and_then(Path::to_str)
        .map(str::to_owned);
    let path = root.expand(home.as_deref()).ok_or_else(|| {
        let reason = "the user has no home directory, or its path is not valid Unicode";
        Refusal::RootUnusable(reason.to_owned())
    })?;
    let handle = root::prepare(Path::new(&path), native_home.as_deref())
        .map_err(|error| Refusal::RootUnusable(error.to_string()))?;
    if is_sandboxed {
        sandbox::confine(&handle)
            .map_err(|error| Refusal::SandboxUnavailable(error.to_string()))?;
    }
    Ok(ServerDetails {
        root: path,
        home,
        is_sandboxed,
    })
}

/// Serves a client until it closes the connection or falls silent.
///
/// A client can stay for ever without asking for anything while it answers pings, as one does that
/// waits for files to change. A limit would not stop a client from holding processes, because its
/// login can always open another connection.
///
/// After a refusal it reads nothing from the client, because the process may have no sandbox.
pub async fn serve<R, W>(
    reader: R,
    mut writer: W,
    prepared: Result<ServerDetails, Refusal>,
) -> Result<(), ServeError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let details = match prepared {
        Ok(details) => details,
        Err(refusal) => {
            refuse_client(&mut writer, &refusal).await?;
            return Err(refusal.into());
        }
    };
    let greeting = tokio::time::timeout(
        CONNECT_TIME_LIMIT,
        greet_client(Box::pin(TimeoutReader::new(reader)), &mut writer, &details),
    )
    .await
    .map_err(|_| ServeError::NoHello)??;
    let (link, carry) = link(greeting.frames, writer);
    tokio::pin!(carry);
    let answered = tokio::select! {
        // Nobody waits for the replies of a client that has gone.
        ended = &mut carry => return Ok(ended?),
        answered = answer(link, Path::new(&details.root)) => answered,
    };
    // Sends the replies that are still in the queue.
    carry.await?;
    answered
}

/// Answers a client's requests one at a time, and holds the lock on `root` once the client has asked
/// for it.
async fn answer(mut link: Link<Reply, Request>, root: &Path) -> Result<(), ServeError> {
    let mut lock = None;
    while let Some(Frame {
        request_id,
        message,
    }) = link.incoming.recv().await
    {
        let reply = |message| {
            link.outgoing.send(Frame {
                request_id,
                message,
            })
        };
        // Sending fails only when the connection has ended, which `serve` notices.
        match message {
            Request::OpenRoot => {
                if lock.is_none() {
                    match RootLock::take(root).await {
                        Ok(taken) => lock = Some(taken),
                        Err(error) => {
                            let message = match error {
                                LockError::Held { process_id } => Reply::RootLocked { process_id },
                                LockError::Io { .. } => Reply::Failed(Failure(error.to_string())),
                            };
                            let _ = reply(message).await;
                            return Err(error.into());
                        }
                    }
                }
                let _ = reply(Reply::RootOpened).await;
            }
        }
    }
    Ok(())
}
