//! The server's end of a connection, which `yonder serve` runs.

#[cfg(has_server)]
use std::fs::File;
use std::{convert::Infallible, io, path::Path, sync::Arc, time::Duration};

#[cfg(has_server)]
use cap_std::fs::Dir;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{Semaphore, mpsc},
    task::{JoinSet, spawn_blocking},
    time::timeout,
};
use tokio_io_timeout::TimeoutReader;

#[cfg(has_server)]
use crate::{
    protocol::{exec::FlushedDirectory, message::SyncKey},
    sandbox,
    transport::remote::DataRoot,
};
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
        link::{Link, LinkError, QUEUE_LENGTH, SILENCE_LIMIT, link},
    },
};
use lock::{LOCK_TIME_LIMIT, LockError, RootLock};
#[cfg(has_server)]
pub use program_lock::ProgramLock;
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
mod program_lock;
mod records;
#[cfg(has_server)]
mod root;
pub(crate) mod staging;
mod system;
#[cfg(test)]
pub(crate) mod tests;
mod tree;
mod untracked;
mod worker;

/// The number of requests about no particular sync that are in progress at once.
const MAX_RUNNING: usize = 16;

/// The number of syncs that can have requests in progress at once. It limits the memory that a client
/// can fill when it does not take its replies.
const MAX_WORKERS: usize = 1000;

/// The longest that the server works on after its end has begun. Putting the files of one message into place takes
/// a fraction of a second. Reading and staging can take longer, and can stop anywhere.
const END_TIME_LIMIT: Duration = Duration::from_secs(3);

// The next connection waits for the lock while this server notices that its client has gone, and then ends.
const _: () =
    assert!(SILENCE_LIMIT.as_secs() + END_TIME_LIMIT.as_secs() < LOCK_TIME_LIMIT.as_secs());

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
    #[error("a signal has ended Yonder on the server")]
    Signal,
    #[error("could not wait for signals: {0}")]
    Signals(#[source] io::Error),
}

/// Whoever has one of these still works in the data root.
type Working = mpsc::Sender<Infallible>;

/// A data root that a client has opened. The lock is released when the last request has finished,
/// even if the connection has ended before that.
struct OpenRoot {
    records: Records,
    client: Id,
    /// The room for the chunks of the recipes of all syncs, which take up memory.
    recipe_room: Arc<Semaphore>,
    _lock: RootLock,
    /// It comes last, because Rust drops the fields in this order.
    _working: Working,
}

/// Prepares the data root, and confines the process to it unless `is_sandboxed` is false.
///
/// Call it before the process reads anything from the client or starts a thread.
#[cfg(has_server)]
pub fn prepare(root: &DataRoot, is_sandboxed: bool) -> Result<ServerDetails, Refusal> {
    let (details, handle) = prepare_root(root)?;
    if is_sandboxed {
        sandbox::confine(&handle)
            .map_err(|error| Refusal::SandboxUnavailable(error.to_string()))?;
    }
    Ok(ServerDetails {
        is_sandboxed,
        ..details
    })
}

#[cfg(has_server)]
fn prepare_root(root: &DataRoot) -> Result<(ServerDetails, File), Refusal> {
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
    // Every request that changes files needs this, so nobody should add such a server.
    system::mount_id(&handle, "").map_err(|error| without_mount_id(&path, error))?;
    let details = ServerDetails {
        root: path,
        home,
        is_sandboxed: false,
        // The sandbox hides it, so nobody can read it later.
        boot_id: system::boot_id(),
    };
    Ok((details, handle))
}

/// Tells a kernel that does not know the ID of a mount from one that could not say it now.
#[cfg(has_server)]
fn without_mount_id(root: &str, source: io::Error) -> Refusal {
    // An error of the system itself has a number, and some of those have this kind too.
    if source.kind() == io::ErrorKind::Unsupported && source.raw_os_error().is_none() {
        return Refusal::KernelTooOld(source.to_string());
    }
    let path = root.into();
    Refusal::RootUnusable(root::RootError::Io { path, source }.to_string())
}

/// The directory of a sync in which a program can run.
#[cfg(has_server)]
pub struct ProgramDirectory {
    pub directory: Dir,
    /// Keeps the server from deleting the directory.
    pub lock: ProgramLock,
}

/// Opens the directory of a client's sync, or returns `None` if that is another one than the client has flushed.
/// `yonder exec-helper` uses this while another process serves the client.
#[cfg(has_server)]
pub fn open_for_program(
    root: &DataRoot,
    flushed: &FlushedDirectory,
    client: &Id,
    key: &SyncKey,
) -> io::Result<Option<ProgramDirectory>> {
    let (details, _) = prepare_root(root).map_err(io::Error::other)?;
    let boot_id = details.boot_id.ok_or_else(|| {
        io::Error::other(format!(
            "Yonder cannot tell this machine from another one, because it cannot read `{}`",
            system::BOOT_ID
        ))
    })?;
    // Another machine may not have the sync at all.
    if boot_id != flushed.boot_id {
        return Ok(None);
    }
    let root = Path::new(&details.root);
    let (sync, lock) = Records::open(root)?.open_for_program(client, key)?;
    if system::directory_id(&sync.directory)? != flushed.id {
        return Ok(None);
    }
    Ok(Some(ProgramDirectory {
        directory: sync.directory,
        lock,
    }))
}

/// Shares the lock that another process got from [`open_for_program`].
#[cfg(has_server)]
pub fn share_program_lock(root: &DataRoot, id: &Id) -> io::Result<ProgramLock> {
    let (details, _) = prepare_root(root).map_err(io::Error::other)?;
    Records::open(Path::new(&details.root))?.share_program_lock(id)
}

/// Serves a client until it closes the connection or falls silent.
///
/// A client can stay for ever without asking for anything while it answers pings, as one does that
/// waits for files to change. A limit would not stop a client from holding processes, because its
/// login can always open another connection.
///
/// `stop` completes when the server has to end before that, and says why.
///
/// In either case, each sync first finishes the request that it is working on, for at most [`END_TIME_LIMIT`].
/// The process has to end soon after this returns.
pub async fn serve<R, W>(
    reader: R,
    writer: W,
    prepared: Result<ServerDetails, Refusal>,
    stop: impl Future<Output = ServeError>,
) -> Result<(), ServeError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let (working, mut finished) = mpsc::channel(1);
    let served = tokio::select! {
        served = serve_client(reader, writer, prepared, working) => served,
        error = stop => Err(error),
    };
    // Nothing starts any more, because that future is gone. A request that has started runs on its own thread, and
    // an open index closes on another. The index names new files before they are in place, so ending now would
    // leave names without files.
    let _ = timeout(END_TIME_LIMIT, finished.recv()).await;
    served
}

/// Completes when a signal asks this process to end.
#[cfg(has_server)]
pub async fn signalled() -> ServeError {
    use tokio::signal::unix::{SignalKind, signal};

    let wait = async {
        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut hangup = signal(SignalKind::hangup())?;
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
            _ = hangup.recv() => {}
        }
        Ok(())
    };
    match wait.await {
        Ok(()) => ServeError::Signal,
        Err(error) => ServeError::Signals(error),
    }
}

/// After a refusal it reads nothing from the client, because the process may have no sandbox.
async fn serve_client<R, W>(
    reader: R,
    mut writer: W,
    prepared: Result<ServerDetails, Refusal>,
    working: Working,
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
    let (link, carry) = link(greeting.frames, writer, QUEUE_LENGTH);
    tokio::pin!(carry);
    let answered = tokio::select! {
        // Nobody waits for the replies of a client that has gone.
        ended = &mut carry => return Ok(ended?),
        answered = answer(link, Path::new(&details.root), &working) => answered,
    };
    // Sends the replies that are still in the queue.
    carry.await?;
    answered
}

/// Answers a client's requests. Those about different syncs run at the same time, because one can take
/// long.
async fn answer(
    mut link: Link<Reply, Request>,
    root: &Path,
    working: &Working,
) -> Result<(), ServeError> {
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
            (Request::OpenRoot { client }, None) => match open_root(root, client, working).await {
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
            (Request::StorePart(part), None) => {
                let root = root.to_owned();
                running.spawn(async move {
                    let stored = spawn_blocking(move || staging::store(&root, &part)).await;
                    let stored = stored.expect("storing a part does not panic");
                    reply(Reply::Stored(stored.is_ok())).await;
                    Ok(())
                });
            }
            (_, None) => {
                let message = "the client has not opened the data root";
                reply(Reply::Failed(Failure(message.to_owned()))).await;
            }
        }
    }
}

async fn open_root(root: &Path, client: Id, working: &Working) -> Result<OpenRoot, ServeError> {
    let lock = RootLock::take(root).await?;
    let (root, working) = (root.to_owned(), working.clone());
    // The disk can take a while, during which the client must still get its pings. The task keeps the lock when the
    // connection ends meanwhile, or it could delete files of the next one.
    let opened = spawn_blocking(move || {
        let opened = OpenRoot {
            records: Records::open(&root)?,
            client,
            recipe_room: Arc::new(Semaphore::new(MAX_CHUNKS)),
            _lock: lock,
            _working: working,
        };
        let owner = opened.records.client()?;
        if owner.is_some_and(|owner| owner != opened.client) {
            return Err(ServeError::OtherClient);
        }
        opened.records.empty_all_staging()?;
        Ok(opened)
    });
    opened.await.expect("opening the data root does not panic")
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
            // The client has done the first already, and the others are about a sync.
            Request::OpenRoot { .. }
            | Request::CreateSync(_)
            | Request::ListPaths { .. }
            | Request::CreateWithCopy { .. }
            | Request::DeleteSync(_)
            | Request::CompareIndex { .. }
            | Request::Apply { .. }
            | Request::StartFile { .. }
            | Request::AddToRecipe { .. }
            | Request::FileData { .. }
            | Request::EndFile { .. }
            | Request::GiveUpFile { .. }
            | Request::StorePart(_) => Reply::RootOpened,
        }
    }
}
