//! The server's end of a connection, which `yonder serve` runs.

use std::{io, path::Path, sync::Arc};

use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::Semaphore,
    task::{JoinSet, spawn_blocking},
};
use tokio_io_timeout::TimeoutReader;

use crate::{
    protocol::{
        frame::Frame,
        hello::{HelloError, Refusal, ServerDetails, greet_client, refuse_client},
        message::{Failure, Reply, Request},
        recipe::MAX_CHUNKS,
    },
    sync::id::Id,
    transport::{
        CONNECT_TIME_LIMIT,
        link::{Link, LinkError, link},
    },
};
#[cfg(has_server)]
use crate::{sandbox, transport::remote::DataRoot};
use lock::{LockError, RootLock};
use records::Records;
use system::is_disk_full;
use worker::Workers;

mod apply;
mod assembly;
mod check;
mod directory;
pub(crate) mod index;
mod lock;
mod open_sync;
mod records;
#[cfg(has_server)]
mod root;
pub(crate) mod staging;
mod system;
#[cfg(test)]
mod tests;
mod tree;
mod worker;

/// The number of requests about no particular sync that are in progress at once.
const MAX_RUNNING: usize = 16;

/// The number of syncs that can have requests in progress at once. It limits the memory that a client
/// can fill when it does not take its replies.
const MAX_WORKERS: usize = 1000;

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
    #[error("the client sent too much without waiting for an answer")]
    TooMuchUnanswered,
    #[error("could not use `.yonder` in the data root: {0}")]
    Records(#[from] io::Error),
}

/// A data root that a client has opened. The lock is released when the last request has finished,
/// even if the connection has ended before that.
struct OpenRoot {
    records: Records,
    client: Id,
    /// The room for the chunks of the recipes of all syncs, which take up memory.
    recipe_room: Arc<Semaphore>,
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

/// Answers a client's requests. Those about different syncs run at the same time, because one can take
/// long.
async fn answer(mut link: Link<Reply, Request>, root: &Path) -> Result<(), ServeError> {
    let mut opened: Option<(Arc<OpenRoot>, Workers)> = None;
    let mut running = JoinSet::new();
    loop {
        let worker_count = opened.as_ref().map_or(0, |(_, workers)| workers.count());
        let can_start = running.len() < MAX_RUNNING && worker_count < MAX_WORKERS;
        let ended = async { opened.as_mut()?.1.ended().await };
        let frame = tokio::select! {
            frame = link.incoming.recv(), if can_start => frame,
            Some(finished) = running.join_next() => {
                finished.expect("a request does not panic")?;
                continue;
            }
            Some(ended) = ended => {
                ended?;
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
        match (message, &mut opened) {
            (Request::OpenRoot { client }, None) => match open_root(root, client).await {
                Ok(root) => {
                    let root = Arc::new(root);
                    let workers = Workers::new(Arc::clone(&root), link.outgoing.clone());
                    opened = Some((root, workers));
                    reply(Reply::RootOpened).await;
                }
                Err(error) => {
                    reply(match &error {
                        ServeError::Lock(LockError::Held { process_id }) => Reply::RootLocked {
                            process_id: *process_id,
                        },
                        ServeError::OtherClient => Reply::RootOfOtherClient,
                        ServeError::Lock(LockError::Io { source, .. })
                        | ServeError::Records(source)
                            if is_disk_full(source) =>
                        {
                            Reply::DiskFull(Failure(error.to_string()))
                        }
                        _ => Reply::Failed(Failure(error.to_string())),
                    })
                    .await;
                    return Err(error);
                }
            },
            (request, Some((root, workers))) => match request.key() {
                Some(key) => {
                    let name = key.name.clone();
                    let request = Frame {
                        request_id,
                        message: request,
                    };
                    if let Err(error) = workers.send(&name, request) {
                        reply(Reply::Failed(Failure(error.to_string()))).await;
                        return Err(error);
                    }
                }
                None => {
                    let root = Arc::clone(root);
                    running.spawn(async move {
                        let answered = spawn_blocking(move || root.answer(&request)).await;
                        let answer = answered.expect("a request does not panic");
                        let is_replaced = answer == Reply::RootReplaced;
                        reply(answer).await;
                        if is_replaced {
                            return Err(ServeError::RootReplaced);
                        }
                        Ok(())
                    });
                }
            },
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
    // Large files take a while, during which the client must still get its pings.
    let emptied = spawn_blocking(move || records.empty_staging().map(|()| records)).await;
    let records = emptied.expect("deleting files does not panic")?;
    Ok(OpenRoot {
        records,
        client,
        recipe_room: Arc::new(Semaphore::new(MAX_CHUNKS)),
        _lock: lock,
    })
}

impl OpenRoot {
    /// Answers a request that is about no particular sync.
    fn answer(&self, request: &Request) -> Reply {
        if !self.records.is_in_place() {
            return Reply::RootReplaced;
        }
        match request {
            Request::ListSyncs => match self.records.list() {
                Ok(syncs) => Reply::Syncs(syncs),
                Err(error) => Reply::Failed(Failure(format!("could not list the syncs: {error}"))),
            },
            // The client has done this already.
            _ => Reply::RootOpened,
        }
    }
}
