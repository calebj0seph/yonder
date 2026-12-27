//! The server's end of a connection, which `yonder serve` runs.

use std::{io, path::Path, sync::Arc};

use tokio::{
    io::{AsyncRead, AsyncWrite},
    task::{JoinSet, spawn_blocking},
};
use tokio_io_timeout::TimeoutReader;

use crate::{
    protocol::{
        frame::Frame,
        hello::{HelloError, Refusal, ServerDetails, greet_client, refuse_client},
        message::{Failure, Reply, Request, SyncKey},
    },
    sync::{id::Id, index::Digest},
    transport::{
        CONNECT_TIME_LIMIT,
        link::{Link, LinkError, link},
    },
};
#[cfg(has_server)]
use crate::{sandbox, transport::remote::DataRoot};
use index::IndexError;
use lock::{LockError, RootLock};
use records::Records;

pub(crate) mod index;
mod lock;
mod records;
#[cfg(has_server)]
mod root;
#[cfg(test)]
mod tests;
mod tree;

/// The number of requests that are in progress at once.
const MAX_RUNNING: usize = 16;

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
    #[error("the data root belongs to another client")]
    OtherClient,
    #[error("the data root was deleted or replaced")]
    RootReplaced,
    #[error("could not use `.yonder` in the data root: {0}")]
    Records(#[from] io::Error),
}

/// A data root that a client has opened. The lock is released when the last request has finished,
/// even if the connection has ended before that.
struct OpenRoot {
    records: Records,
    client: Id,
    _lock: RootLock,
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

/// Answers a client's requests, several at once, because one that deletes many files takes long.
///
/// The client does not send a request about a sync while another one about it is in progress.
async fn answer(mut link: Link<Reply, Request>, root: &Path) -> Result<(), ServeError> {
    let mut opened = None;
    let mut running = JoinSet::new();
    loop {
        let frame = tokio::select! {
            frame = link.incoming.recv(), if running.len() < MAX_RUNNING => frame,
            Some(finished) = running.join_next() => {
                finished.expect("a request does not panic");
                continue;
            }
        };
        let Some(Frame {
            request_id,
            message,
        }) = frame
        else {
            return Ok(());
        };
        let outgoing = link.outgoing.clone();
        // Sending fails only when the connection has ended, which `serve` notices.
        let reply = async move |message| {
            let _ = outgoing
                .send(Frame {
                    request_id,
                    message,
                })
                .await;
        };
        match (message, &opened) {
            (Request::OpenRoot { client }, None) => match open_root(root, client).await {
                Ok(root) => {
                    opened = Some(Arc::new(root));
                    reply(Reply::RootOpened).await;
                }
                Err(error) => {
                    reply(match error {
                        ServeError::Lock(LockError::Held { process_id }) => {
                            Reply::RootLocked { process_id }
                        }
                        ServeError::OtherClient => Reply::RootOfOtherClient,
                        _ => Reply::Failed(Failure(error.to_string())),
                    })
                    .await;
                    return Err(error);
                }
            },
            (request, Some(root)) => {
                let current = Arc::clone(root);
                let is_in_place = spawn_blocking(move || current.records.is_in_place()).await;
                if !is_in_place.expect("the check does not panic") {
                    reply(Reply::RootReplaced).await;
                    return Err(ServeError::RootReplaced);
                }
                let root = Arc::clone(root);
                let outgoing = link.outgoing.clone();
                // Waits for a client that reads slowly, so that only a few parts are in memory.
                let send = move |message| {
                    let frame = Frame {
                        request_id,
                        message,
                    };
                    outgoing.blocking_send(frame).is_ok()
                };
                running.spawn(async move {
                    let answered = spawn_blocking(move || root.answer(&request, &send)).await;
                    reply(answered.expect("a request does not panic")).await;
                });
            }
            (_, None) => {
                let message = "the client has not opened the data root";
                reply(Reply::Failed(Failure(message.to_owned()))).await;
            }
        }
    }
}

async fn open_root(root: &Path, client: Id) -> Result<OpenRoot, ServeError> {
    let lock = RootLock::take(root).await?;
    let records = Records::open(root)?;
    if records.client()?.is_some_and(|owner| owner != client) {
        return Err(ServeError::OtherClient);
    }
    Ok(OpenRoot {
        records,
        client,
        _lock: lock,
    })
}

impl OpenRoot {
    /// Returns the last reply to a request. Earlier ones go through `send`, which returns false when
    /// the client has gone.
    fn answer(&self, request: &Request, send: &dyn Fn(Reply) -> bool) -> Reply {
        let failed = |action: String, error: io::Error| {
            Reply::Failed(Failure(format!("could not {action}: {error}")))
        };
        match request {
            Request::OpenRoot { .. } => Reply::RootOpened,
            Request::ListSyncs => match self.records.list() {
                Ok(syncs) => Reply::Syncs(syncs),
                Err(error) => failed("list the syncs".to_owned(), error),
            },
            Request::CreateSync(key) => match self.records.create(&self.client, key) {
                Ok(Ok(())) => Reply::SyncCreated,
                Ok(Err(refusal)) => Reply::CreationRefused(refusal),
                Err(error) => failed(format!("create `{}`", key.name), error),
            },
            Request::DeleteSync(key) => match self.records.delete(key) {
                Ok(had_directory) => Reply::SyncDeleted { had_directory },
                Err(error) => failed(format!("delete `{}`", key.name), error),
            },
            Request::CompareIndex { key, digest } => match self.compare(key, digest, send) {
                Ok(reply) => reply,
                Err(IndexError::Lost(reason)) => Reply::IndexLost(Failure(reason)),
                Err(IndexError::Io(error)) => {
                    failed(format!("compare the files of `{}`", key.name), error)
                }
            },
        }
    }

    /// Sends every part of an index that differs from the client's, and returns the last reply.
    fn compare(
        &self,
        key: &SyncKey,
        digest: &Digest,
        send: &dyn Fn(Reply) -> bool,
    ) -> Result<Reply, IndexError> {
        let index = self.records.index(key)?;
        if index.digest()? == *digest {
            return Ok(Reply::IndexEqual);
        }
        index.send_parts(|part| send(Reply::IndexPart(part)))?;
        Ok(Reply::IndexEnd)
    }
}
