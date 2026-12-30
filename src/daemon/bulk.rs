//! Extra connections that carry parts of large files alongside a server's primary connection.
//!
//! A single SSH connection sends about 2 MiB per round trip regardless of link speed, so several connections
//! together fill links where one is not enough.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::{
    select,
    sync::{Semaphore, mpsc},
    task::JoinSet,
    time::sleep,
};
use tracing::warn;

use super::{
    primary::{Primary, requests::memory::Budget},
    servers::Dial,
};
use crate::{
    config::Server,
    error::CliError,
    protocol::{
        hello::Role,
        message::{Reply, Request},
    },
    sync::id::Id,
    transport::remote::SshCommand,
};

/// Minimum file size (inclusive) at which a file uses bulk connections.
pub const MIN_SIZE: u64 = if cfg!(test) {
    96 * 1024
} else {
    32 * 1024 * 1024
};

/// Maximum number of concurrent bulk SSH logins. By default, an SSH server starts refusing some logins at
/// ten concurrent attempts.
const LOGINS_AT_ONCE: usize = 4;

/// How long an idle bulk connection stays open without a part to send.
const IDLE_LIMIT: Duration = Duration::from_secs(5 * 60);

/// A file part request and the channel that reports whether the server stored it.
type Part = (Request, mpsc::UnboundedSender<bool>);

/// Queue of file parts shared across all uploads. Closes when no bulk connection remains to drain it.
pub type Parts = mpsc::Sender<Part>;

/// Error from a failed bulk login. No further bulk logins are started until the user checks the server.
pub type LoginFailure = Arc<Mutex<Option<CliError>>>;

/// Pool of bulk connections paired with a server's primary connection.
pub struct Bulk {
    dial: Dial,
    ssh: SshCommand,
    server: Server,
    failure: LoginFailure,
    logins: Semaphore,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    parts: Option<Parts>,
    /// One task per bulk connection, running from login until the connection closes.
    tasks: JoinSet<()>,
}

impl Bulk {
    pub fn new(dial: &Dial, ssh: &SshCommand, server: &Server, failure: LoginFailure) -> Arc<Self> {
        let mut ssh = ssh.clone();
        // Multiplexed SSH sessions share one underlying connection and therefore its throughput.
        let options = ["-o", "ControlPath=none"].map(str::to_owned);
        ssh.arguments.splice(0..0, options);
        Arc::new(Self {
            dial: Arc::clone(dial),
            ssh,
            server: server.clone(),
            failure,
            logins: Semaphore::new(LOGINS_AT_ONCE),
            state: Mutex::default(),
        })
    }

    /// Returns the bulk login error if the server is configured for more than one connection.
    pub fn failure(&self) -> Option<CliError> {
        let failure = self.failure.lock().unwrap().clone();
        failure.filter(|_| self.server.connections > 1)
    }

    /// Returns the part queue, or `None` when only the primary connection can carry files. Spawns the bulk
    /// connections if none are running and no login has failed.
    pub fn parts(self: &Arc<Self>) -> Option<Parts> {
        if self.server.connections == 1 {
            return None;
        }
        let mut state = self.state.lock().unwrap();
        let is_closed = state.parts.as_ref().is_none_or(Parts::is_closed);
        if is_closed && self.failure.lock().unwrap().is_none() {
            let (sender, parts) = mpsc::channel(1);
            // Every task from the previous queue has already ended, which is what closed it.
            *state = State {
                parts: Some(sender),
                tasks: JoinSet::new(),
            };
            let parts = Arc::new(tokio::sync::Mutex::new(parts));
            for _ in 0..self.server.connections {
                state.tasks.spawn(Arc::clone(self).run(Arc::clone(&parts)));
            }
        }
        state.parts.clone().filter(|parts| !parts.is_closed())
    }

    /// Opens one bulk connection, unless another bulk login has already failed, and forwards parts over it.
    async fn run(self: Arc<Self>, parts: Arc<tokio::sync::Mutex<mpsc::Receiver<Part>>>) {
        let login = self.logins.acquire().await;
        if self.failure.lock().unwrap().is_some() {
            return;
        }
        let (ssh, root) = (self.ssh.clone(), self.server.root.clone());
        let connected = (self.dial)(ssh, root, Role::Bulk).await;
        let destination = &self.server.destination;
        let connection = match connected {
            Ok(connection) => connection,
            Err(error) => {
                let error = CliError::connect(&error, destination);
                warn!(
                    "could not open extra connection to {destination} for large files: {}",
                    error.message
                );
                *self.failure.lock().unwrap() = Some(error);
                return;
            }
        };
        drop(login);
        let name = format!("{destination} for large files");
        carry(Primary::new(name, connection, Budget::default()), &parts).await;
    }

    /// Closes all bulk connections once the primary connection ends.
    pub fn close_after(self: &Arc<Self>, end: impl Future<Output = CliError> + Send + 'static) {
        let bulk = Arc::clone(self);
        tokio::spawn(async move {
            end.await;
            bulk.state.lock().unwrap().tasks.abort_all();
        });
    }
}

/// Sends queued parts over `connection` until the connection ends, goes idle for [`IDLE_LIMIT`], or the
/// queue closes.
async fn carry(connection: Primary, parts: &tokio::sync::Mutex<mpsc::Receiver<Part>>) {
    loop {
        let part = select! {
            biased;
            _ = connection.ended() => return,
            () = sleep(IDLE_LIMIT) => return,
            part = async { parts.lock().await.recv().await } => part,
        };
        let Some((request, answers)) = part else {
            return;
        };
        let sent = connection.send(request).await;
        tokio::spawn(async move {
            let is_stored = match sent {
                Ok(mut pending) => matches!(pending.answer().await, Ok((Reply::Stored(true), _))),
                Err(_) => false,
            };
            let _ = answers.send(is_stored);
        });
    }
}

/// Tracks one file upload over bulk connections. Uses blocking channel operations, so call it only outside
/// the async runtime.
pub struct Upload {
    /// Name of the file in its sync's staging directory.
    pub name: Id,
    parts: Parts,
    /// Number of parts not yet confirmed as stored, including any part we failed to queue.
    unanswered: usize,
    sender: mpsc::UnboundedSender<bool>,
    answers: mpsc::UnboundedReceiver<bool>,
}

impl Upload {
    pub fn new(parts: Parts) -> Self {
        let (sender, answers) = mpsc::unbounded_channel();
        Self {
            name: Id::random(),
            parts,
            unanswered: 0,
            sender,
            answers,
        }
    }

    /// Queues a file part. Returns `false` if this part could not be queued or an earlier part's storage
    /// could not be confirmed.
    pub fn send(&mut self, request: Request) -> bool {
        self.unanswered += 1;
        while let Ok(is_stored) = self.answers.try_recv() {
            if !is_stored {
                return false;
            }
            self.unanswered -= 1;
        }
        self.parts
            .blocking_send((request, self.sender.clone()))
            .is_ok()
    }

    /// Waits until every part is confirmed as stored or one fails, returning whether every part was stored.
    pub fn finish(mut self) -> bool {
        drop(self.sender);
        while let Some(true) = self.answers.blocking_recv() {
            self.unanswered -= 1;
        }
        self.unanswered == 0
    }
}
