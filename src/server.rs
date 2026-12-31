//! Server side of a connection, run by `yonder serve`.

#[cfg(has_server)]
use std::fs::File;
use std::{convert::Infallible, io, path::Path, sync::Arc, time::Duration};

use cap_std::fs::Dir;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::{JoinSet, spawn_blocking},
    time::timeout,
};

#[cfg(has_server)]
use crate::{
    protocol::{exec::FlushedDirectory, hello::Role, message::SyncKey},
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
        link::{Link, LinkError, QUEUE_LENGTH, SILENCE_LIMIT, link_over_stream},
        process::{Reader, Writer},
        stream::{self, Connections, MAX_CONNECTIONS},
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
mod relay;
#[cfg(has_server)]
mod root;
pub(crate) mod staging;
mod system;
#[cfg(test)]
pub(crate) mod tests;
mod tree;
mod untracked;
mod worker;

/// Maximum number of requests for no particular sync that can run concurrently.
const MAX_RUNNING: usize = 16;

/// Maximum number of active sync workers. Limits the memory a client can fill when it does not read
/// replies.
const MAX_WORKERS: usize = 1000;

/// Maximum time the server waits for in-flight work to finish during shutdown. Putting the files of one
/// message into place takes a fraction of a second, while reading and staging can take longer and can
/// stop at any point.
const END_TIME_LIMIT: Duration = Duration::from_secs(3);

// The lock wait must exceed the time this server takes to notice a lost client and shut down.
const _: () =
    assert!(SILENCE_LIMIT.as_secs() + END_TIME_LIMIT.as_secs() < LOCK_TIME_LIMIT.as_secs());

/// Reason `yonder serve` stopped before the client closed the connection.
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
    #[error("the client sent too much data without waiting for a reply")]
    TooMuchUnanswered,
    #[error("could not use `.yonder` in the data root: {0}")]
    Records(#[from] io::Error),
    #[error("could not relay the connection to the server process of this client: {0}")]
    Relay(#[source] io::Error),
    #[error("Yonder on the server was stopped by a signal")]
    Signal,
    #[error("could not set up signal handling: {0}")]
    Signals(#[source] io::Error),
}

/// Token held by tasks still working in the data root. Shutdown waits up to [`END_TIME_LIMIT`] for
/// all clones to be dropped.
type Working = mpsc::Sender<Infallible>;

/// A data root that a client has opened. The lock is released when the last request has finished,
/// even if the connection has ended before that.
struct OpenRoot {
    records: Records,
    client: Id,
    /// Shared permit budget for recipe chunks across all syncs, limiting the memory they use.
    recipe_room: Arc<Semaphore>,
    relays: Arc<Relays>,
    _lock: RootLock,
    /// Must stay last so Rust drops `_lock` and the other fields before `_working` signals completion.
    _working: Working,
}

/// Opens the connection that a relay carries, by the name of its pipes in the `.yonder` directory. Tests wire
/// this to connections in memory.
///
/// The permit is the relay's place among the connections of the client. It comes back with the connection,
/// and whatever still waits for the relay after a failure keeps it.
pub type OpenRelay = Arc<
    dyn Fn(
            &Dir,
            &Id,
            OwnedSemaphorePermit,
        ) -> io::Result<(stream::Connection, OwnedSemaphorePermit)>
        + Send
        + Sync,
>;

/// Returns the function that opens the pipes to a relay.
#[cfg(has_server)]
pub fn open_relay_pipes() -> OpenRelay {
    Arc::new(|private, name, place| {
        let (ends, place) = relay::open_first_ends(private, name, place, relay::OPEN_TIME_LIMIT)?;
        Ok((ends.into_connection(), place))
    })
}

/// Adds the relays of the client's extra connections to its stream.
struct Relays {
    connections: Connections,
    places: Arc<Semaphore>,
    open: OpenRelay,
}

impl Relays {
    fn new(connections: Connections, open: OpenRelay) -> Self {
        Self {
            connections,
            // The connection that serves the client counts too.
            places: Arc::new(Semaphore::new(MAX_CONNECTIONS - 1)),
            open,
        }
    }

    fn add(&self, private: &Dir, name: &Id) -> io::Result<()> {
        let place = Arc::clone(&self.places).try_acquire_owned();
        let place = place.map_err(|_| io::Error::other("the client has too many connections"))?;
        let (connection, place) = (self.open)(private, name, place)?;

        let id = self.connections.add(connection);
        let closed = self.connections.closed(id);
        tokio::spawn(async move {
            closed.await;
            drop(place);
        });
        Ok(())
    }
}

/// Prepares the data root and confines the process to it unless `is_sandboxed` is false.
///
/// Call this before the process reads anything from the client or starts any thread.
#[cfg(has_server)]
pub fn prepare(root: &DataRoot, is_sandboxed: bool) -> Result<ServerDetails, Refusal> {
    let (details, handle) = prepare_root(root)?;
    let pipes = relay::create_pipes(&details.root).ok();
    if is_sandboxed {
        sandbox::confine(&handle)
            .map_err(|error| Refusal::SandboxUnavailable(error.to_string()))?;
    }

    Ok(ServerDetails {
        is_sandboxed,
        pipes,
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
        let reason = "the server user has no home directory, or its path is not valid Unicode";
        Refusal::RootUnusable(reason.to_owned())
    })?;

    let handle = root::prepare(Path::new(&path), native_home.as_deref())
        .map_err(|error| Refusal::RootUnusable(error.to_string()))?;

    // Every request that changes files needs mount IDs, so refuse a server that cannot report them.
    system::mount_id(&handle, "").map_err(|error| without_mount_id(&path, error))?;

    records::check_format(Path::new(&path))?;

    let ignores_case = system::detect_ignored_case(Path::new(&path)).map_err(|source| {
        let path = path.clone().into();
        Refusal::RootUnusable(root::RootError::Io { path, source }.to_string())
    })?;

    let details = ServerDetails {
        root: path,
        home,
        is_sandboxed: false,
        // Read the boot ID before sandboxing, because the sandbox hides it.
        boot_id: system::boot_id(),
        ignores_case,
        pipes: None,
    };

    Ok((details, handle))
}

/// Distinguishes a kernel that does not support mount IDs from an error querying the mount ID.
#[cfg(has_server)]
fn without_mount_id(root: &str, source: io::Error) -> Refusal {
    // Real OS errors carry a raw error code, and some of them also map to `ErrorKind::Unsupported`.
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

/// Opens a client's sync directory, or returns `None` if it is not the same directory as `flushed`.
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
            "cannot identify this server because `{}` could not be read",
            system::BOOT_ID
        ))
    })?;

    // Check the boot ID before opening the sync, because another machine may not have the sync at all.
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

/// Serves a client until the client closes the connection or falls silent.
///
/// A client can stay connected indefinitely without sending requests as long as it answers pings, as
/// a client waiting for file changes does. An idle limit would not stop a client from holding server
/// processes, because its login can always open another connection.
///
/// If `stop` completes first, the server stops with the error `stop` returns.
///
/// In either case, each sync first finishes the request it is working on, for at most
/// [`END_TIME_LIMIT`]. The process must exit soon after this returns.
pub async fn serve<R, W>(
    reader: R,
    writer: W,
    prepared: Result<ServerDetails, Refusal>,
    open_relay: OpenRelay,
    stop: impl Future<Output = ServeError>,
) -> Result<(), ServeError>
where
    R: AsyncRead + Send + Unpin + 'static,
    W: AsyncWrite + Send + Unpin + 'static,
{
    let (working, mut finished) = mpsc::channel(1);
    let serving = serve_client(
        Box::new(reader),
        Box::new(writer),
        prepared,
        open_relay,
        working,
    );
    let served = tokio::select! {
        served = serving => served,
        error = stop => Err(error),
    };

    // `serve_client` has been dropped, so no new work can start. Any in-flight request runs on its own
    // thread and open indexes close on background threads. Wait for them because an index records new files
    // before they are moved into place, so exiting immediately could leave records without their files.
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

/// Greets and serves one client connection. After a refusal, reads nothing from the client because the
/// process may not be sandboxed.
async fn serve_client(
    reader: Reader,
    mut writer: Writer,
    prepared: Result<ServerDetails, Refusal>,
    open_relay: OpenRelay,
    working: Working,
) -> Result<(), ServeError> {
    let details = match prepared {
        Ok(details) => details,
        Err(refusal) => {
            refuse_client(&mut writer, &refusal).await?;
            return Err(refusal.into());
        }
    };

    let greeting = tokio::time::timeout(
        CONNECT_TIME_LIMIT,
        greet_client(reader, &mut writer, &details),
    )
    .await
    .map_err(|_| ServeError::NoHello)??;

    #[cfg(has_server)]
    if greeting.details.role == Role::Extra {
        let Some(name) = details.pipes else {
            return Err(ServeError::Relay(io::ErrorKind::NotFound.into()));
        };
        let read_ahead = greeting.frames.read_buffer().to_vec();
        let connection = greeting.frames.into_inner();
        return relay::relay(connection, writer, &read_ahead, details.root, name)
            .await
            .map_err(ServeError::Relay);
    }

    let (link, connections, carry) = link_over_stream(greeting.frames, writer, QUEUE_LENGTH);
    let relays = Arc::new(Relays::new(connections, open_relay));
    tokio::pin!(carry);

    let answered = tokio::select! {
        // Once the connection closes, stop answering because no client is left to read the replies.
        ended = &mut carry => return Ok(ended?),
        answered = answer(link, &relays, Path::new(&details.root), &working) => answered,
    };

    // Flush any replies still queued for the client.
    carry.await?;
    answered
}

/// Answers a client's requests. Requests for different syncs run concurrently because one sync can take
/// a long time.
async fn answer(
    mut link: Link<Reply, Request>,
    relays: &Arc<Relays>,
    root: &Path,
    working: &Working,
) -> Result<(), ServeError> {
    let mut opened: Option<(Arc<OpenRoot>, Workers)> = None;
    let mut running = JoinSet::new();
    loop {
        let worker_count = opened.as_ref().map_or(0, |(_, workers)| workers.count());
        let can_start = running.len() < MAX_RUNNING && worker_count < MAX_WORKERS;

        let worker_ended = async { opened.as_mut()?.1.ended().await };
        let frame = tokio::select! {
            frame = link.incoming.recv(), if can_start => frame,
            Some(finished) = running.join_next() => {
                finished.expect("a request does not panic")?;
                continue;
            }
            Some(ended) = worker_ended => {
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
        // Sending fails only after the connection closes, which `serve_client` handles.
        let reply = async move |message| {
            let _ = outgoing
                .send(Frame {
                    request_id,
                    message,
                })
                .await;
        };

        match (message, &mut opened) {
            (Request::OpenRoot { client }, None) => {
                match open_root(root, client, relays, working).await {
                    Ok(root) => {
                        let root = Arc::new(root);
                        let workers = Workers::new(Arc::clone(&root), link.outgoing.clone());
                        opened = Some((root, workers));
                        reply(Reply::RootOpened).await;
                    }
                    Err(error) => {
                        reply(root_not_opened(&error)).await;
                        return Err(error);
                    }
                }
            }

            (Request::CheckOwner { client }, _) => {
                reply(match check_access_now(root, &client).await {
                    Ok(()) => Reply::RootAvailable,
                    Err(error) => root_not_opened(&error),
                })
                .await;
            }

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
                        let answer = spawn_blocking(move || root.answer(&request))
                            .await
                            .expect("a request does not panic");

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

/// Returns the reply that tells the client why the data root could not be opened.
fn root_not_opened(error: &ServeError) -> Reply {
    match error {
        ServeError::Lock(LockError::Held { process_id }) => Reply::RootLocked {
            process_id: *process_id,
        },
        ServeError::OtherClient => Reply::RootOfOtherClient,
        ServeError::Refused(Refusal::RootTooNew(reason)) => {
            Reply::RootTooNew(Failure(reason.clone()))
        }
        ServeError::Lock(LockError::Io { source, .. }) | ServeError::Records(source)
            if is_disk_full(source) =>
        {
            Reply::DiskFull(Failure(error.to_string()))
        }
        _ => Reply::Failed(Failure(error.to_string())),
    }
}

/// Refuses a data root that a newer version of Yonder or another client has used. Needs no lock.
fn check_access(root: &Path, client: &Id) -> Result<(), ServeError> {
    records::check_format(root)?;
    if records::belongs_to_other(root, client)? {
        return Err(ServeError::OtherClient);
    }
    Ok(())
}

/// Runs [`check_access`] off the async runtime, so that a slow disk does not block pings.
async fn check_access_now(root: &Path, client: &Id) -> Result<(), ServeError> {
    let (root, client) = (root.to_owned(), client.clone());
    spawn_blocking(move || check_access(&root, &client))
        .await
        .expect("reading two files does not panic")
}

async fn open_root(
    root: &Path,
    client: Id,
    relays: &Arc<Relays>,
    working: &Working,
) -> Result<OpenRoot, ServeError> {
    // Another client can hold the lock for as long as it is connected, so check before waiting.
    check_access_now(root, &client).await?;
    let lock = RootLock::take(root).await;
    let (root, relays, working) = (root.to_owned(), Arc::clone(relays), working.clone());

    // Disk work here can be slow, so run it off the async runtime to keep answering pings. The task holds
    // `_lock` until it finishes so that if the connection ends in the meantime, clearing staging cannot
    // delete files from the next connection.
    let opening = spawn_blocking(move || {
        // A newer version or another client can have used the data root during the wait. Then we must not write
        // anything, and without the lock, that is the reason to report.
        check_access(&root, &client)?;
        let mut lock = lock?;
        lock.record_process();

        let opened = OpenRoot {
            records: Records::open(&root)?,
            client,
            recipe_room: Arc::new(Semaphore::new(MAX_CHUNKS)),
            relays,
            _lock: lock,
            _working: working,
        };

        opened.records.empty_all_staging()?;
        Ok(opened)
    });

    opening.await.expect("opening the data root does not panic")
}

impl OpenRoot {
    /// Answers a request that does not target a particular sync.
    fn answer(&self, request: &Request) -> Reply {
        if !self.records.is_in_place() {
            return Reply::RootReplaced;
        }

        match request {
            Request::ListSyncs => match self.records.list() {
                Ok(syncs) => Reply::Syncs(syncs),
                Err(error) => Reply::Failed(Failure(format!("could not list the syncs: {error}"))),
            },

            Request::AddRelay { name } => match self.relays.add(&self.records.private, name) {
                Ok(()) => Reply::RelayAdded,
                Err(error) => Reply::Failed(Failure(format!("could not add a relay: {error}"))),
            },

            // A repeated `OpenRoot` changes nothing. The others never get here, because the function `answer`
            // handles `CheckOwner` itself and passes requests about a sync to workers.
            Request::OpenRoot { .. }
            | Request::CheckOwner { .. }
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
            | Request::GiveUpFile { .. } => Reply::RootOpened,
        }
    }
}
