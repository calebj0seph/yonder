//! The connections that carry only parts of large files, beside the primary one of a server.
//!
//! One SSH connection sends about 2 MiB for each round trip, however fast the line is. Several of them together
//! fill a line on which that is little.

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

/// The size from which a file is worth more connections.
pub const MIN_SIZE: u64 = if cfg!(test) {
    96 * 1024
} else {
    32 * 1024 * 1024
};

/// How many logins run at once. An SSH server refuses some of them from ten on, by default.
const LOGINS_AT_ONCE: usize = 4;

/// How long a connection stays open without a part to carry.
const IDLE_LIMIT: Duration = Duration::from_secs(5 * 60);

/// A part of a file, and who hears whether the server has stored it.
type Part = (Request, mpsc::UnboundedSender<bool>);

/// The queue for the parts of all files. It is closed when no connection will take one any more.
pub type Parts = mpsc::Sender<Part>;

/// The login that failed. There is no other one before the user checks the server.
pub type LoginFailure = Arc<Mutex<Option<CliError>>>;

/// The bulk connections of a primary one.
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
    /// One for each connection, from its login to its end.
    tasks: JoinSet<()>,
}

impl Bulk {
    pub fn new(dial: &Dial, ssh: &SshCommand, server: &Server, failure: LoginFailure) -> Arc<Self> {
        let mut ssh = ssh.clone();
        // Sessions that share a connection also share what it can carry.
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

    /// Returns why not every connection is open, if the user wants more than one.
    pub fn failure(&self) -> Option<CliError> {
        let failure = self.failure.lock().unwrap().clone();
        failure.filter(|_| self.server.connections > 1)
    }

    /// Returns the queue, or `None` when only the primary connection can carry a file. This opens the connections if
    /// there are none.
    pub fn parts(self: &Arc<Self>) -> Option<Parts> {
        if self.server.connections == 1 {
            return None;
        }
        let mut state = self.state.lock().unwrap();
        let is_closed = state.parts.as_ref().is_none_or(Parts::is_closed);
        if is_closed && self.failure.lock().unwrap().is_none() {
            let (sender, parts) = mpsc::channel(1);
            // The tasks of the queue before have ended with it.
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

    /// Opens a connection, unless a login has failed, and sends parts over it.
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
                warn!("no more connections for large files: {}", error.message);
                *self.failure.lock().unwrap() = Some(error);
                return;
            }
        };
        drop(login);
        let name = format!("{destination} for large files");
        carry(Primary::new(name, connection, Budget::default()), &parts).await;
    }

    /// Closes all connections with the primary one.
    pub fn close_after(self: &Arc<Self>, end: impl Future<Output = CliError> + Send + 'static) {
        let bulk = Arc::clone(self);
        tokio::spawn(async move {
            end.await;
            bulk.state.lock().unwrap().tasks.abort_all();
        });
    }
}

/// Sends parts over a connection until it ends or has nothing to do.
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

/// A file whose parts go over bulk connections. It blocks, so only a thread of its own may use it.
pub struct Upload {
    /// The name of the file in the staging directory of its sync.
    pub name: Id,
    parts: Parts,
    /// The number of parts that the server has not stored yet.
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

    /// Sends a part. Returns `false` when it or an earlier one is lost.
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

    /// Waits for all answers, and returns whether the server has stored every part.
    pub fn finish(mut self) -> bool {
        drop(self.sender);
        while let Some(true) = self.answers.blocking_recv() {
            self.unanswered -= 1;
        }
        self.unanswered == 0
    }
}
