//! The primary connection to a server, which many commands share.

use std::{
    collections::BTreeSet,
    sync::{Arc, atomic::AtomicU64},
};

use tokio::sync::{Semaphore, SemaphorePermit, mpsc};
use tracing::info;

use crate::{
    error::{CliError, DISK_FULL_HINT, UNAVAILABLE},
    protocol::{
        frame::Frame,
        message::{
            CreationRefusal, DirectoryId, Failure, FileCheck, MAX_OPEN_SYNCS, Reply, Request,
            ServerSync, SyncKey,
        },
    },
    sync::{
        id::Id,
        index::{Digest, Index},
        name::SyncName,
        path::WirePath,
        scan::LeftOut,
    },
    transport::{Connection, end_ssh, error::NEWER_VERSION_HINT, escape_controls},
};
pub use requests::{
    ANSWER_TOO_LARGE, Answer, CONNECTION_LOST, Pending, RESPONSE_LIMIT, ROOT_REPLACED,
    not_responding,
};
use requests::{
    Requests,
    memory::{Budget, Counted},
};

pub mod requests;
#[cfg(test)]
mod tests;

/// Maximum number of automatic flushes sharing one connection concurrently. The remaining slots of
/// [`MAX_OPEN_SYNCS`] stay reserved for explicit commands, because initial flushes of many syncs can take a
/// long time.
pub const MAX_AUTOMATIC_FLUSHES: usize = MAX_OPEN_SYNCS / 2;

/// How to choose another data root for a server that is already configured.
pub const ANOTHER_ROOT: &str = "Set a different `root` for this server in the configuration file \
                                (`yonder server --help` shows where that file is).";

/// Permit allowing one flush to run over a [`Primary`] connection.
pub struct FlushPlace<'a> {
    _place: SemaphorePermit<'a>,
    _automatic: Option<SemaphorePermit<'a>>,
}

/// Multiplexed server connection supporting many concurrent requests. Dropping it closes the connection.
pub struct Primary {
    /// The absolute path of the data root on the server.
    pub root: String,
    pub boot_id: Option<String>,
    /// See [`ServerDetails::ignores_case`](crate::protocol::hello::ServerDetails::ignores_case).
    pub ignores_case: bool,
    /// Sequence number of the most recently started large file transfer.
    pub last_file: Arc<AtomicU64>,
    /// One permit for each open sync slot the server allows.
    flush_places: Semaphore,
    /// Sub-limit restricting how many of `flush_places` automatic flushes can hold concurrently.
    automatic_places: Semaphore,
    outgoing: mpsc::Sender<Frame<Request>>,
    requests: Arc<Requests>,
}

/// A server's index for a sync. Counts towards the server's memory budget unless shared from the client's
/// own index.
pub type ServerIndex = Counted<Arc<Index>>;

/// Result of comparing the server's index for a sync against the client's digest.
pub struct Compared {
    /// Identifier of the server directory whose files were checked, or `None` if files on disk were not
    /// checked.
    pub directory: Option<DirectoryId>,

    /// Paths where the entries on disk differ from the server's index.
    pub drifted: Counted<BTreeSet<WirePath>>,

    /// Paths where only a file's executable bit differs from the server's index, populated only for
    /// [`FileCheck::All`].
    pub other_modes: Counted<BTreeSet<WirePath>>,

    /// The server's index, or `None` if its digest matched the client's.
    pub index: Option<ServerIndex>,
}

impl Primary {
    pub fn new(name: String, connection: Connection, budget: Budget) -> Self {
        let Connection {
            server,
            link,
            ended,
            ssh,
            ..
        } = connection;
        let requests = Arc::new(Requests::new(name.clone(), server.root.clone(), budget));

        let mut incoming = link.incoming;
        tokio::spawn({
            let requests = Arc::clone(&requests);
            async move {
                while let Some(frame) = incoming.recv().await {
                    if let Err(error) = requests.receive(frame) {
                        info!("closed the connection to {name}: {}", error.message);
                        // Abort the link task so the server cannot keep sending frames.
                        ended.abort();
                        return;
                    }
                }

                let reason = match ended.await {
                    Ok(Err(error)) => error.to_string(),
                    _ => "connection closed".to_owned(),
                };
                info!("the connection to {name} ended: {reason}");
                requests.end(&reason);

                end_ssh(ssh).await;
            }
        });

        Self {
            root: server.root,
            boot_id: server.boot_id,
            ignores_case: server.ignores_case,
            last_file: Arc::default(),
            flush_places: Semaphore::new(MAX_OPEN_SYNCS),
            automatic_places: Semaphore::new(MAX_AUTOMATIC_FLUSHES),
            outgoing: link.outgoing,
            requests,
        }
    }

    #[cfg(test)]
    pub fn budget(&self) -> &Budget {
        &self.requests.budget
    }

    pub fn is_open(&self) -> bool {
        self.requests.is_open()
    }

    /// Returns the syncs for which the server can still change files.
    pub fn unfinished_changes(&self) -> BTreeSet<SyncKey> {
        self.requests.unfinished_changes()
    }

    /// Waits until the server has replied to every in-flight change for `sync`. Returns `false` if the
    /// connection ends first.
    pub async fn finish_changes(&self, sync: &SyncKey) -> bool {
        self.requests.finish_changes(sync).await
    }

    /// Returns a future that resolves with the closing error once the connection ends, without keeping the
    /// connection open.
    pub fn ended(&self) -> impl Future<Output = CliError> + use<> {
        let requests = Arc::clone(&self.requests);
        async move { requests.ended().await }
    }

    /// Acquires a flush slot within [`MAX_OPEN_SYNCS`] (and within [`MAX_AUTOMATIC_FLUSHES`] when
    /// `is_automatic` is `true`). Without this limit, extra flushes would queue requests on the server and
    /// exhaust the shared unanswered-request budget.
    pub async fn place_for_flush(&self, is_automatic: bool) -> Result<FlushPlace<'_>, CliError> {
        const ENDLESS: &str = "nothing closes the semaphore";

        let place = async {
            let automatic = if is_automatic {
                Some(self.automatic_places.acquire().await.expect(ENDLESS))
            } else {
                None
            };

            FlushPlace {
                _place: self.flush_places.acquire().await.expect(ENDLESS),
                _automatic: automatic,
            }
        };

        tokio::select! {
            biased;
            error = self.ended() => Err(error),
            place = place => Ok(place),
        }
    }

    /// Acquires the lock on the data root, which every other request requires. Repeating this call
    /// changes nothing and only checks that the server still responds.
    pub async fn open_root(&self, client: Id) -> Result<(), CliError> {
        match self.request(Request::OpenRoot { client }).await? {
            Reply::RootOpened => Ok(()),

            Reply::RootLocked { process_id } => {
                let process = process_id.map(|id| format!(" (process {id} on the server)"));
                Err(CliError::new(
                    "server-root-locked",
                    UNAVAILABLE,
                    format!(
                        "the data root is locked by another connection{}",
                        process.unwrap_or_default()
                    ),
                    "Wait a minute and run the same command again, because an earlier connection \
                     may not have ended yet. If two configured servers point to the \
                     same data root, use only one of them. If another client is using it, set a \
                     different `root` for this server in the configuration file (`yonder server \
                     --help` shows where that file is)."
                        .to_owned(),
                ))
            }

            reply => Err(self.refused(&reply, ANOTHER_ROOT)),
        }
    }

    /// Fails if the data root belongs to another client. Unlike [`open_root`](Self::open_root), this doesn't
    /// wait for a client that is connected. `solution` tells the user how to choose another data root.
    pub async fn check_owner(&self, client: Id, solution: &str) -> Result<(), CliError> {
        match self.request(Request::CheckOwner { client }).await? {
            Reply::RootAvailable => Ok(()),
            reply => Err(self.refused(&reply, solution)),
        }
    }

    /// Returns the error for a reply that refuses the data root.
    fn refused(&self, reply: &Reply, solution: &str) -> CliError {
        match reply {
            Reply::RootOfOtherClient => self.of_other_client(solution),
            Reply::RootTooNew(reason) => CliError::new(
                "server-root-unusable",
                UNAVAILABLE,
                format!("the server refused the data root. {}", reason.quoted()),
                NEWER_VERSION_HINT.to_owned(),
            ),
            reply => unexpected(reply),
        }
    }

    fn of_other_client(&self, solution: &str) -> CliError {
        CliError::new(
            "server-root-of-other-client",
            UNAVAILABLE,
            format!(
                "the data root `{}` belongs to another client (another computer or user that runs Yonder)",
                escape_controls(&self.root)
            ),
            format!(
                "{solution} If the data root belonged to this client, and the client has lost its \
                 list of syncs, for example because you reinstalled the system, delete \
                 `.yonder/client.json` in the data root instead, and run the same command again. \
                 `yonder sync list` then shows the remote copies as orphans, which you can delete. \
                 Do not do this while another client still needs that data root."
            ),
        )
    }

    pub async fn list_syncs(&self) -> Result<Vec<ServerSync>, CliError> {
        match self.request(Request::ListSyncs).await? {
            Reply::Syncs(syncs) => Ok(syncs),
            reply => Err(unexpected(&reply)),
        }
    }

    /// Creates a sync on the server. When `copy` supplies a base sync and paths to skip and the sync does not
    /// exist yet, the server first copies entries from the base that Yonder did not put there (excluding
    /// skipped paths) and returns any entries that could not be copied.
    pub async fn create_sync(
        &self,
        key: SyncKey,
        copy: Option<(SyncKey, Vec<WirePath>)>,
    ) -> Result<Result<Vec<LeftOut>, CreationRefusal>, CliError> {
        let reply = match copy {
            None => self.request(Request::CreateSync(key)).await?,
            Some((base, skipped)) => {
                let list = Request::ListPaths {
                    key: base.clone(),
                    new: key.id.clone(),
                };
                match self.request(list).await? {
                    Reply::PathsListed => {}
                    Reply::IndexLost(reason) => return Err(index_lost(&base.name, &reason)),
                    reply => return Err(unexpected(&reply)),
                }

                // Copying many files can take an unbounded amount of time, so do not apply a response
                // timeout.
                let create = Request::CreateWithCopy { key, base, skipped };
                self.send(create).await?.answer_without_limit().await?.0
            }
        };

        match reply {
            Reply::SyncCreated(left_out) => Ok(Ok(left_out)),
            Reply::CreationRefused(refusal) => Ok(Err(refusal)),
            reply => Err(unexpected(&reply)),
        }
    }

    /// Deletes a sync on the server and returns whether a directory was removed. Waits without a timeout
    /// because deleting many files can take an unbounded amount of time.
    pub async fn delete_sync(&self, key: SyncKey) -> Result<bool, CliError> {
        let pending = self.send(Request::DeleteSync(key)).await?;
        match pending.answer_without_limit().await?.0 {
            Reply::SyncDeleted { had_directory } => Ok(had_directory),
            Reply::ProgramRuns => Err(CliError::new(
                "program-running",
                6,
                "a program started by `yonder exec` is still running in the sync's directory. \
                 Nothing in the directory has been deleted"
                    .to_owned(),
                "The server is already stopping the program, so run the same command again in a \
                 few seconds. If this error persists, stop the program on the server yourself."
                    .to_owned(),
            )),
            reply => Err(unexpected(&reply)),
        }
    }

    /// Compares the server's index for a sync against the client's `digest`.
    pub async fn compare_index(
        &self,
        key: SyncKey,
        digest: Digest,
        check: FileCheck,
    ) -> Result<Compared, CliError> {
        self.start_comparison(key, digest, check)
            .await?
            .finish()
            .await
    }

    /// Sends a [`Request::CompareIndex`] ordered after all earlier requests for the same sync.
    pub async fn start_comparison(
        &self,
        key: SyncKey,
        digest: Digest,
        check: FileCheck,
    ) -> Result<Comparison, CliError> {
        let name = key.name.clone();
        let request = Request::CompareIndex { key, digest, check };
        let pending = self.send(request).await?;
        Ok(Comparison {
            name,
            pending,
            requests: Arc::clone(&self.requests),
        })
    }

    /// Sends a request over the connection. Requests for the same sync reach the server in call order as long
    /// as each call starts after the previous one returns.
    pub async fn send(&self, message: Request) -> Result<Pending, CliError> {
        self.requests.send(&self.outgoing, message).await
    }

    /// Cancels an in-flight large file transfer in the background without waiting, so a cancelled flush can
    /// call it.
    pub fn give_up_file(&self, key: SyncKey, number: u64) {
        let (requests, outgoing) = (Arc::clone(&self.requests), self.outgoing.clone());
        tokio::spawn(async move {
            // Ignore errors because sending only fails once the connection has ended, which already drops the
            // transfer.
            let _ = requests
                .send(&outgoing, Request::GiveUpFile { key, number })
                .await;
        });
    }

    /// Sends a request that has one reply, and waits for it.
    async fn request(&self, message: Request) -> Result<Reply, CliError> {
        Ok(self.send(message).await?.answer().await?.0)
    }
}

/// In-flight index comparison awaiting the server's reply.
pub struct Comparison {
    name: SyncName,
    pending: Pending,
    requests: Arc<Requests>,
}

impl Comparison {
    pub async fn finish(mut self) -> Result<Compared, CliError> {
        let (reply, answer) = self.pending.answer().await?;
        let index = match reply {
            Reply::IndexEqual => None,
            Reply::IndexEnd => Some(answer.index),
            Reply::IndexLost(reason) => return Err(index_lost(&self.name, &reason)),
            reply => return Err(unexpected(&reply)),
        };

        let budget = self.requests.budget.clone();
        // Building sorted collections from a large index can take a long time and must not stall the async
        // runtime's pings.
        let sorting = tokio::task::spawn_blocking(move || {
            let index = match index {
                Some(parts) => Some(budget.sort::<_, Index>(parts)?.map(Arc::new)),
                None => None,
            };

            let drifted = budget.sort(answer.drifted)?;
            let other_modes = budget.sort(answer.other_modes)?;

            Some(Compared {
                directory: answer.directory,
                drifted,
                other_modes,
                index,
            })
        });

        let compared = sorting.await.expect("sorting does not panic");
        compared.ok_or_else(|| self.requests.no_room())
    }
}

pub const INDEX_LOST: &str = "index-lost";

pub const SERVER_FAILED: &str = "server-failed";

pub fn index_lost(name: &SyncName, reason: &Failure) -> CliError {
    CliError::new(
        INDEX_LOST,
        6,
        format!(
            "the server has lost its list of copied files for `{name}`, so Yonder cannot tell \
             which files on the server are its own. {}",
            reason.quoted()
        ),
        format!(
            "If someone moved `.yonder/indexes` in the data root on the server, move it back. \
             Otherwise copy any files you need off every server, delete the sync with `yonder \
             sync delete {name}` (which also deletes its remote copies), and create the sync \
             again, with `--no-watch` if it had that option."
        ),
    )
}

/// Converts an error or unexpected [`Reply`] into a [`CliError`].
pub fn unexpected(reply: &Reply) -> CliError {
    match reply {
        Reply::DiskFull(failure) => CliError::new(
            "server-disk-full",
            6,
            format!("the server's disk is full. {}", failure.quoted()),
            DISK_FULL_HINT.to_owned(),
        ),
        Reply::Failed(failure) => CliError::new(
            SERVER_FAILED,
            1,
            format!(
                "the server could not complete the request. {}",
                failure.quoted()
            ),
            "Fix the problem on the server and try again.".to_owned(),
        ),
        _ => {
            let message = "the server sent an unexpected reply to the request";
            CliError::unexpected(SERVER_FAILED, message.to_owned())
        }
    }
}
