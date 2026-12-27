//! The primary connection to a server, which many commands share.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use tokio::sync::mpsc;
use tracing::info;

use crate::{
    error::CliError,
    protocol::{
        frame::Frame,
        message::{CreationRefusal, Failure, FileCheck, Reply, Request, ServerSync, SyncKey},
    },
    sync::{
        id::Id,
        index::{Digest, Entry, Index},
        path::WirePath,
    },
    transport::Connection,
};

#[cfg(test)]
mod tests;

/// The code of the error after which a request is safe to repeat over a new connection, because the
/// server has not done anything.
pub const ROOT_REPLACED: &str = "server-root-replaced";

/// The largest index that we accept from a server, in bytes. It has room for more than a million files,
/// and keeps a server from filling the memory of this machine.
const MAX_INDEX_SIZE: usize = 128 * 1024 * 1024;

/// A connection that can have many requests in progress. Dropping it closes the connection.
pub struct Primary {
    /// The absolute path of the data root on the server.
    pub root: String,
    outgoing: mpsc::Sender<Frame<Request>>,
    requests: Arc<Mutex<Requests>>,
}

enum Requests {
    Open {
        last_id: u64,
        waiting: HashMap<u64, mpsc::UnboundedSender<Reply>>,
    },
    /// The connection has ended, for this reason.
    Ended(String),
}

/// What a server says when it compares its index of a sync with the client's.
pub enum Comparison {
    Equal,
    /// The server's index, which differs.
    Different(Index),
    Lost(Failure),
}

impl Primary {
    pub fn new(name: String, connection: Connection) -> Self {
        let Connection {
            server,
            link,
            ended,
            ssh,
            ..
        } = connection;
        let requests = Arc::new(Mutex::new(Requests::Open {
            last_id: 0,
            waiting: HashMap::new(),
        }));
        let mut incoming = link.incoming;
        tokio::spawn({
            let requests = Arc::clone(&requests);
            async move {
                while let Some(frame) = incoming.recv().await {
                    let Requests::Open { waiting, .. } = &mut *requests.lock().unwrap() else {
                        continue;
                    };
                    let Some(request) = waiting.get(&frame.request_id) else {
                        continue;
                    };
                    let is_last = !matches!(frame.message, Reply::IndexPart(_));
                    // The command that asked can have gone.
                    if request.send(frame.message).is_err() || is_last {
                        waiting.remove(&frame.request_id);
                    }
                }
                let reason = match ended.await {
                    Ok(Err(error)) => error.to_string(),
                    _ => "it was closed".to_owned(),
                };
                info!("the connection to {name} ended: {reason}");
                // This drops the requests that still wait, which tells them.
                *requests.lock().unwrap() = Requests::Ended(reason);
                drop(ssh);
            }
        });
        Self {
            root: server.root,
            outgoing: link.outgoing,
            requests,
        }
    }

    pub fn is_open(&self) -> bool {
        matches!(*self.requests.lock().unwrap(), Requests::Open { .. })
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
                    "One client at a time can use a data root. Stop the other one, or give this \
                     client a data root of its own. If two servers in your configuration file lead \
                     to the same data root, use only one of them."
                        .to_owned(),
                ))
            }
            Reply::RootOfOtherClient => Err(CliError::new(
                "server-root-of-other-client",
                4,
                format!("the data root `{}` belongs to another client", self.root),
                "This machine counts as another client if it lost its list of syncs, for example \
                 when it was set up again. In that case, or if the other client is gone for good, \
                 delete `.yonder/client` in the data root. The syncs there then appear as orphans. \
                 Otherwise give this client a data root of its own, with `root` in the \
                 configuration file."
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

    pub async fn create_sync(&self, key: SyncKey) -> Result<Result<(), CreationRefusal>, CliError> {
        match self.request(Request::CreateSync(key)).await? {
            Reply::SyncCreated => Ok(Ok(())),
            Reply::CreationRefused(refusal) => Ok(Err(refusal)),
            reply => Err(unexpected(&reply)),
        }
    }

    /// Returns whether this deleted a directory.
    pub async fn delete_sync(&self, key: SyncKey) -> Result<bool, CliError> {
        match self.request(Request::DeleteSync(key)).await? {
            Reply::SyncDeleted { had_directory } => Ok(had_directory),
            reply => Err(unexpected(&reply)),
        }
    }

    /// Asks for the server's index of a sync, unless the client's has the same digest.
    pub async fn compare_index(
        &self,
        key: SyncKey,
        digest: Digest,
    ) -> Result<Comparison, CliError> {
        let request = Request::CompareIndex {
            key,
            digest,
            check: FileCheck::None,
        };
        let mut replies = self.send(request).await?;
        let mut index = ReceivedIndex::default();
        loop {
            match self.receive(&mut replies).await? {
                Reply::IndexEqual => return Ok(Comparison::Equal),
                Reply::IndexPart(part) => index.add(part, MAX_INDEX_SIZE)?,
                Reply::IndexEnd => return Ok(Comparison::Different(index.files)),
                Reply::IndexLost(reason) => return Ok(Comparison::Lost(reason)),
                reply => return Err(unexpected(&reply)),
            }
        }
    }

    /// Sends a request that has one reply, and waits for it.
    async fn request(&self, message: Request) -> Result<Reply, CliError> {
        let mut replies = self.send(message).await?;
        self.receive(&mut replies).await
    }

    async fn send(&self, message: Request) -> Result<mpsc::UnboundedReceiver<Reply>, CliError> {
        // The other end takes each reply at once, so the queue stays short.
        let (reply, replies) = mpsc::unbounded_channel();
        let request_id = match &mut *self.requests.lock().unwrap() {
            Requests::Open { last_id, waiting } => {
                *last_id += 1;
                waiting.insert(*last_id, reply);
                *last_id
            }
            Requests::Ended(reason) => return Err(lost(reason)),
        };
        let frame = Frame {
            request_id,
            message,
        };
        // When sending fails, the connection has ended, which also ends the wait.
        let _ = self.outgoing.send(frame).await;
        Ok(replies)
    }

    /// Waits for the next reply to a request as long as the connection lives.
    async fn receive(
        &self,
        replies: &mut mpsc::UnboundedReceiver<Reply>,
    ) -> Result<Reply, CliError> {
        match (replies.recv().await, &mut *self.requests.lock().unwrap()) {
            (Some(Reply::RootReplaced), requests) => {
                // The next command must not wait for the server to close the connection.
                *requests = Requests::Ended("the data root was replaced".to_owned());
                Err(CliError::new(
                    ROOT_REPLACED,
                    4,
                    format!("the data root `{}` was deleted or replaced", self.root),
                    "Run the command again. It uses the data root that is there now, or creates it."
                        .to_owned(),
                ))
            }
            (Some(reply), _) => Ok(reply),
            (None, Requests::Ended(reason)) => Err(lost(reason)),
            (None, Requests::Open { .. }) => {
                unreachable!("only the end drops a request before its last reply")
            }
        }
    }
}

/// An index that arrives in parts.
#[derive(Default)]
struct ReceivedIndex {
    files: Index,
    size: usize,
}

impl ReceivedIndex {
    fn add(&mut self, part: Vec<(WirePath, Entry)>, max_size: usize) -> Result<(), CliError> {
        // Without this, a server could send parts for ever without reaching the limit.
        if part.is_empty() {
            let message = "the server sent an empty part of its list of files".to_owned();
            return Err(CliError::unexpected("server-failed", message));
        }
        let sizes = part.iter().map(|(path, _)| path.as_str().len());
        self.size += sizes.sum::<usize>() + size_of_val(&*part);
        if self.size > max_size {
            let message = format!(
                "the server's list of the files that Yonder copied takes more than the {} MiB that \
                 this version accepts",
                max_size / (1024 * 1024)
            );
            return Err(CliError::unexpected("server-index-too-large", message));
        }
        self.files.extend(part);
        Ok(())
    }
}

fn lost(reason: &str) -> CliError {
    CliError::new(
        "server-connection-lost",
        4,
        format!("the connection ended before the server answered: {reason}"),
        "Run the command again, which connects again. A command that was interrupted continues \
         where it stopped."
            .to_owned(),
    )
}

fn unexpected(reply: &Reply) -> CliError {
    let message = match reply {
        Reply::Failed(failure) => format!("the server failed: {failure}"),
        _ => "the server sent a reply that does not fit the request".to_owned(),
    };
    CliError::unexpected("server-failed", message)
}
