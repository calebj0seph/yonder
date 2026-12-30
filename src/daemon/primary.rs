//! The primary connection to a server, which many commands share.

use std::{
    collections::BTreeSet,
    sync::{Arc, atomic::AtomicU64},
    time::Duration,
};

use tokio::{
    sync::{Semaphore, SemaphorePermit, mpsc},
    time::timeout,
};
use tracing::info;

use super::bulk::Bulk;
use crate::{
    error::{CliError, DISK_FULL_HINT},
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
    transport::Connection,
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

/// The most automatic flushes that use a connection at once. The first flushes of many syncs can take long,
/// and the rest of [`MAX_OPEN_SYNCS`] is always there for commands.
pub const MAX_AUTOMATIC_FLUSHES: usize = MAX_OPEN_SYNCS / 2;

/// The right to flush over a connection.
pub struct FlushPlace<'a> {
    _place: SemaphorePermit<'a>,
    _automatic: Option<SemaphorePermit<'a>>,
}

/// A connection that can have many requests in progress. Dropping it closes the connection.
pub struct Primary {
    /// The absolute path of the data root on the server.
    pub root: String,
    pub boot_id: Option<String>,
    /// The number of the last large file that was started.
    pub last_file: Arc<AtomicU64>,
    /// One for each sync that the server can have open.
    flush_places: Semaphore,
    /// One for each automatic flush among these.
    automatic_places: Semaphore,
    outgoing: mpsc::Sender<Frame<Request>>,
    requests: Arc<Requests>,
    /// The connections for large files. One of those has none itself.
    pub bulk: Option<Arc<Bulk>>,
}

/// What a server has. It counts for the server's budget, unless the client has the same index anyway.
pub type ServerIndex = Counted<Arc<Index>>;

/// What a server says when it compares its index of a sync with the client's.
pub struct Compared {
    /// The directory whose files the server has compared, or `None` when it has not looked at them.
    pub directory: Option<DirectoryId>,
    /// The paths where the server has something else than its index says.
    pub drifted: Counted<BTreeSet<WirePath>>,
    /// The paths where only the executable bit is not as the server's index says, after a [`FileCheck::All`].
    pub other_modes: Counted<BTreeSet<WirePath>>,
    /// The server's index, or `None` when it is equal.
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
                        // The server could otherwise go on to send.
                        ended.abort();
                        return;
                    }
                }
                let reason = match ended.await {
                    Ok(Err(error)) => error.to_string(),
                    _ => "it was closed".to_owned(),
                };
                info!("the connection to {name} ended: {reason}");
                requests.end(&reason);
                if let Some(mut ssh) = ssh {
                    // Without its goodbye, the login can stay on the server for hours, because the reset that Windows
                    // sends for a killed program can arrive too early to count.
                    let _ = timeout(Duration::from_secs(1), ssh.wait()).await;
                }
            }
        });
        Self {
            root: server.root,
            boot_id: server.boot_id,
            last_file: Arc::default(),
            flush_places: Semaphore::new(MAX_OPEN_SYNCS),
            automatic_places: Semaphore::new(MAX_AUTOMATIC_FLUSHES),
            outgoing: link.outgoing,
            requests,
            bulk: None,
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

    /// Waits until the server has answered to every change of a sync. Returns `false` when the connection
    /// ended before that.
    pub async fn finish_changes(&self, sync: &SyncKey) -> bool {
        self.requests.finish_changes(sync).await
    }

    /// Waits until the connection has ended, and returns the error for that. The result does not keep the
    /// connection open.
    pub fn ended(&self) -> impl Future<Output = CliError> + use<> {
        let requests = Arc::clone(&self.requests);
        async move { requests.ended().await }
    }

    /// Waits until fewer flushes use the connection than the server can have syncs open. Without this, the
    /// requests of the others would wait there and use up what can be unanswered.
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

    /// Takes the lock on the data root, which every other request needs. Later calls only show that the
    /// server still answers.
    pub async fn open_root(&self, client: Id) -> Result<(), CliError> {
        match self.request(Request::OpenRoot { client }).await? {
            Reply::RootOpened => Ok(()),
            Reply::RootLocked { process_id } => {
                let process = process_id.map(|id| format!(", process {id} on the server"));
                Err(CliError::new(
                    "server-root-locked",
                    4,
                    format!(
                        "another connection keeps the data root locked{}",
                        process.unwrap_or_default()
                    ),
                    "Stop the other Yonder, or give this machine another data root, with `root` in \
                     the configuration file, which `yonder server --help` names. If two servers in \
                     that file lead to the same data root, use only one of them."
                        .to_owned(),
                ))
            }
            Reply::RootOfOtherClient => Err(CliError::new(
                "server-root-of-other-client",
                4,
                format!("the data root `{}` belongs to Yonder on another machine, or of another user", self.root),
                "Give this machine another data root, with `root` in the configuration file, which \
                 `yonder server --help` names. Delete `.yonder/client` in the data root only if that \
                 Yonder is gone for good, or was on this machine before it lost its list of syncs."
                    .to_owned(),
            )),
            reply => Err(unexpected(&reply)),
        }
    }

    pub async fn list_syncs(&self) -> Result<Vec<ServerSync>, CliError> {
        match self.request(Request::ListSyncs).await? {
            Reply::Syncs(syncs) => Ok(syncs),
            reply => Err(unexpected(&reply)),
        }
    }

    /// Creates a sync. With a base, the server first copies what Yonder did not put there, apart from the paths to
    /// skip, and this returns what stays behind.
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
                // Copying many files can take any time.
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

    /// Returns whether this deleted a directory. Deleting many files can take any time, so the wait has
    /// no limit.
    pub async fn delete_sync(&self, key: SyncKey) -> Result<bool, CliError> {
        let pending = self.send(Request::DeleteSync(key)).await?;
        match pending.answer_without_limit().await?.0 {
            Reply::SyncDeleted { had_directory } => Ok(had_directory),
            Reply::ProgramRuns => Err(CliError::new(
                "program-running",
                6,
                "a program that `yonder exec` started still runs in the sync's directory. Nothing in the \
                 directory has been deleted"
                    .to_owned(),
                "The server is already ending the program, so run the same command again in a \
                 few seconds. If this error stays, end the program on the server."
                    .to_owned(),
            )),
            reply => Err(unexpected(&reply)),
        }
    }

    /// Compares the server's index of a sync with the digest of the client's.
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

    /// Asks for a comparison that comes after everything that was sent before.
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

    /// Sends a request that changes files. The requests about one sync arrive in the order of the calls,
    /// if each call starts after the one before has returned.
    pub async fn send(&self, message: Request) -> Result<Pending, CliError> {
        self.requests.send(&self.outgoing, message).await
    }

    /// Tells the server that no more of a large file comes. This does not wait, so a flush that is cancelled
    /// can call it too.
    pub fn give_up_file(&self, key: SyncKey, number: u64) {
        let (requests, outgoing) = (Arc::clone(&self.requests), self.outgoing.clone());
        tokio::spawn(async move {
            // This fails only when the connection has ended, and the file with it.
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

/// A comparison that the server has not finished.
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
        // A large index takes long to sort, which must not stop the pings.
        let compared = tokio::task::spawn_blocking(move || {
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
        let compared = compared.await.expect("sorting does not panic");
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
            "the server has lost its list of the files of `{name}` that Yonder copied, so Yonder cannot \
             tell which files there are its own. {}",
            reason.quoted()
        ),
        format!(
            "If someone moved `.yonder/indexes` in the data root on the server, put it \
             back. Otherwise save the files that you need from every server, and then run \
             `yonder sync delete {name}`, which deletes them there, and create the sync \
             again."
        ),
    )
}

/// Returns the error for a reply that is not what the request asks for.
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
                "the server could not do what this command needs. {}",
                failure.quoted()
            ),
            "Correct the cause on the server, and try again.".to_owned(),
        ),
        _ => {
            let message = "the server sent a reply that does not fit the request";
            CliError::unexpected(SERVER_FAILED, message.to_owned())
        }
    }
}
