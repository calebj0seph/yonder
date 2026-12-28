//! The servers, with one primary connection to each.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::{
    sync::watch,
    time::{Instant, sleep_until, timeout_at},
};
use tracing::{info, warn};

use super::primary::Primary;
use crate::{
    config::{self, Config, ServerName},
    error::CliError,
    protocol::hello::{ClientDetails, Role, SessionId},
    sync::{id::Id, name::SyncName},
    transport::{
        self, Connection,
        error::ConnectError,
        remote::{DataRoot, SshCommand},
    },
};

#[cfg(test)]
mod tests;

/// The shortest time between a failed attempt to connect and the next one. An SSH server can block
/// an address from which failures come quickly.
const RETRY_DELAY: Duration = Duration::from_secs(15);

type Connecting = Pin<Box<dyn Future<Output = Result<Connection, ConnectError>> + Send>>;

/// Opens a connection. Tests join it to a server in the same process.
pub type Dial = Box<dyn Fn(SshCommand, DataRoot) -> Connecting + Send + Sync>;

/// Returns the function that connects with the system's `ssh`.
pub fn dial_with_ssh() -> Dial {
    Box::new(|ssh, root| {
        Box::pin(async move {
            let details = ClientDetails {
                role: Role::Primary,
                session: SessionId::random(),
            };
            transport::connect(&ssh, &root, &details).await
        })
    })
}

pub struct Servers {
    client: Id,
    /// The configuration file. We read it for each use, so an edit applies to the next one, and no command
    /// goes back to what the file said before.
    config: PathBuf,
    dial: Dial,
    servers: Mutex<BTreeMap<ServerName, Arc<Server>>>,
}

/// What we know of one server.
#[derive(Default)]
struct Server {
    /// Held during a login, so that commands that need the same server share it.
    login: tokio::sync::Mutex<()>,
    state: Mutex<State>,
    /// Wakes the automatic flushes that wait for the server, when a command has reached or tried it.
    reached: watch::Sender<()>,
}

/// The state is complete between any two steps of a login, because whoever waits for one can go away.
#[derive(Default)]
struct State {
    /// How to reach the server. A change in the configuration file changes this command, which makes the
    /// rest obsolete.
    ssh: Option<SshCommand>,
    /// Whether a command that may copy files has tried to reach the server. A login can ask for a touch of
    /// a key, so no automatic flush may start the first one.
    is_used: bool,
    outcome: Outcome,
    /// The syncs for which an earlier connection ended before the server answered to every change. The
    /// server can still make these changes until another connection opens the data root.
    unfinished: BTreeSet<SyncName>,
    /// Whether the daemon has had the data root open. Before that, changes from an earlier daemon can still
    /// be on their way.
    has_connected: bool,
}

/// Who needs a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Caller {
    Command,
    /// A command that promises to change no file, so nothing is copied because of it.
    Viewer,
    /// An automatic flush after a change.
    Watcher,
    /// The regular check, which never logs in.
    Checker,
}

impl Caller {
    /// Whether nobody asked for the work, so that it gives way to commands.
    pub fn is_automatic(self) -> bool {
        match self {
            Self::Command | Self::Viewer => false,
            Self::Watcher | Self::Checker => true,
        }
    }
}

#[derive(Default)]
enum Outcome {
    /// There is no result, for example because nobody waited for the last attempt.
    #[default]
    NotTried,
    Connected(Arc<Primary>),
    /// Only a command from the user allows another login, because an SSH server can block an
    /// address after a few that it refused.
    LoginRefused(CliError),
    Failed {
        error: CliError,
        at: Instant,
        caller: Caller,
    },
}

impl Servers {
    pub fn new(client: Id, config: PathBuf, dial: Dial) -> Self {
        Self {
            client,
            config,
            dial,
            servers: Mutex::default(),
        }
    }

    /// Returns a receiver that wakes when a command has reached a server, or was the first to try.
    pub fn subscribe(&self, name: &ServerName) -> watch::Receiver<()> {
        self.server(name).reached.subscribe()
    }

    /// Returns the open connection to a server, or connects. Soon after a failure it returns the
    /// same error without another attempt.
    pub async fn primary(
        &self,
        name: &ServerName,
        caller: Caller,
    ) -> Result<Arc<Primary>, CliError> {
        let server = self.server(name);
        let _login = server.login.lock().await;
        let config = self.config()?;
        let configured = config.server(name)?;
        let ssh = config.serve_command(configured);
        let is_first = {
            let mut state = server.state.lock().unwrap();
            if state.ssh.as_ref() != Some(&ssh) {
                if caller.is_automatic() {
                    return Err(not_used(name));
                }
                state.reset(Some(ssh.clone()));
            }
            if caller.is_automatic() && !state.is_used {
                return Err(not_used(name));
            }
            let is_first = caller == Caller::Command && !state.is_used;
            state.is_used |= caller == Caller::Command;
            match &state.outcome {
                Outcome::Connected(primary) if primary.is_open() => {
                    let primary = Arc::clone(primary);
                    drop(state);
                    if caller == Caller::Command {
                        server.reached.send_replace(());
                    }
                    return Ok(primary);
                }
                _ if caller == Caller::Checker => return Err(not_used(name)),
                Outcome::LoginRefused(error) => return Err(error.clone()),
                Outcome::Failed { error, at, .. } if at.elapsed() < RETRY_DELAY => {
                    return Err(error.clone());
                }
                Outcome::NotTried | Outcome::Connected(_) | Outcome::Failed { .. } => {}
            }
            state.disconnect();
            is_first
        };

        let outcome = self.log_in(configured, ssh.clone(), name, caller).await;
        let result = match &outcome {
            Outcome::NotTried => unreachable!("this has just tried"),
            Outcome::Connected(primary) => {
                info!("connected to {name}");
                Ok(Arc::clone(primary))
            }
            Outcome::LoginRefused(error) | Outcome::Failed { error, .. } => {
                warn!("could not connect to {name}: {}", error.message);
                Err(error.clone())
            }
        };
        {
            let mut state = server.state.lock().unwrap();
            // The user can have removed the server meanwhile.
            if state.ssh.as_ref() == Some(&ssh) {
                if result.is_ok() {
                    // The lock on the data root shows that the server has ended the earlier connection.
                    state.unfinished.clear();
                    state.has_connected = true;
                }
                state.outcome = outcome;
            }
        }
        if caller == Caller::Command && (is_first || result.is_ok()) {
            server.reached.send_replace(());
        }
        result
    }

    async fn log_in(
        &self,
        server: &config::Server,
        ssh: SshCommand,
        name: &ServerName,
        caller: Caller,
    ) -> Outcome {
        let failed = |mut error: CliError| {
            error.hint = Some(format!(
                "{} After a failure, Yonder tries again only after {} seconds, or after `yonder \
                 server check {name}` succeeds.",
                error.hint.unwrap_or_default(),
                RETRY_DELAY.as_secs(),
            ));
            let at = Instant::now();
            Outcome::Failed { error, at, caller }
        };
        match (self.dial)(ssh, server.root.clone()).await {
            Ok(connection) => {
                let primary = Primary::new(name.to_string(), connection);
                match primary.open_root(self.client.clone()).await {
                    Ok(()) => Outcome::Connected(Arc::new(primary)),
                    Err(error) => failed(error),
                }
            }
            Err(error) => {
                let mut reported = CliError::connect(&error, &server.destination);
                if matches!(error, ConnectError::LoginFailed(_)) {
                    let hint = reported.hint.unwrap_or_default();
                    reported.hint = Some(format!(
                        "{hint} Then run `yonder server check {name}`. Until that succeeds, Yonder \
                         does not try to log in by itself."
                    ));
                    Outcome::LoginRefused(reported)
                } else {
                    failed(reported)
                }
            }
        }
    }

    /// Returns the last connection to a server, which can have ended, unless there has been a reason for
    /// another one since.
    pub fn current(&self, name: &ServerName) -> Option<Arc<Primary>> {
        match &self.server(name).state.lock().unwrap().outcome {
            Outcome::Connected(primary) => Some(Arc::clone(primary)),
            Outcome::NotTried | Outcome::LoginRefused(_) | Outcome::Failed { .. } => None,
        }
    }

    /// Waits until a command can connect, if an automatic flush has just failed to do so. The user did not
    /// see that attempt, so its error would be a surprise.
    pub async fn wait_after_watcher(&self, name: &ServerName) {
        let server = self.server(name);
        let login = server.login.lock().await;
        let failed_at = match &server.state.lock().unwrap().outcome {
            Outcome::Failed {
                at,
                caller: Caller::Watcher,
                ..
            } => *at,
            _ => return,
        };
        drop(login);
        sleep_until(failed_at + RETRY_DELAY).await;
    }

    /// Waits until the server has answered to every change of a sync that it got, at most until `deadline`.
    /// This connects if only that can show it. Returns whether nothing changes there any more.
    pub async fn finish_changes(
        &self,
        name: &ServerName,
        sync: &SyncName,
        deadline: Instant,
    ) -> bool {
        let open = {
            let server = self.server(name);
            let state = server.state.lock().unwrap();
            match &state.outcome {
                Outcome::Connected(primary) if primary.is_open() => Some(Arc::clone(primary)),
                Outcome::Connected(primary) if primary.unfinished_changes().contains(sync) => None,
                _ if state.has_connected && !state.unfinished.contains(sync) => return true,
                _ => None,
            }
        };
        let finished = async {
            let primary = match open {
                Some(primary) => primary,
                // Only one connection at a time has the data root open, so this one shows that an earlier
                // one has ended.
                None => match self.primary(name, Caller::Viewer).await {
                    Ok(primary) => primary,
                    Err(_) => return false,
                },
            };
            primary.finish_changes(sync).await
        };
        timeout_at(deadline, finished).await.unwrap_or(false)
    }

    /// Waits for a new reply from a server. An open connection does not show that the server is still
    /// there, because it takes 15 seconds to notice a silent one.
    pub async fn check(&self, primary: &Primary) -> Result<(), CliError> {
        primary.open_root(self.client.clone()).await
    }

    /// Lets the next command and the next automatic flush connect at once, because the user has just
    /// reached the server.
    pub async fn forget_failure(&self, name: &ServerName) -> Result<(), CliError> {
        let server = self.server(name);
        let _login = server.login.lock().await;
        let config = self.config()?;
        // The user can have removed the server.
        let Ok(configured) = config.server(name) else {
            return Ok(());
        };
        let ssh = config.serve_command(configured);
        {
            let mut state = server.state.lock().unwrap();
            if state.ssh.as_ref() != Some(&ssh) {
                state.reset(Some(ssh));
            } else if !matches!(state.outcome, Outcome::Connected(_)) {
                state.outcome = Outcome::NotTried;
            }
            state.is_used = true;
        }
        server.reached.send_replace(());
        Ok(())
    }

    /// Reads the configuration. This closes the connections to servers that the user has removed from it,
    /// because each one keeps a data root locked.
    pub fn config(&self) -> Result<Config, CliError> {
        let config = Config::load(&self.config)?;
        for (name, server) in &*self.servers.lock().unwrap() {
            if !config.servers.contains_key(name) {
                server.state.lock().unwrap().reset(None);
            }
        }
        Ok(config)
    }

    fn server(&self, name: &ServerName) -> Arc<Server> {
        let mut servers = self.servers.lock().unwrap();
        Arc::clone(servers.entry(name.clone()).or_default())
    }
}

impl State {
    /// Forgets everything that belongs to another way to reach the server.
    fn reset(&mut self, ssh: Option<SshCommand>) {
        self.disconnect();
        self.ssh = ssh;
        self.is_used = false;
    }

    /// Closes the connection, which would keep the data root locked.
    fn disconnect(&mut self) {
        if let Outcome::Connected(primary) = std::mem::take(&mut self.outcome) {
            self.unfinished.extend(primary.unfinished_changes());
        }
    }
}

/// The code of the error for an automatic flush to a server that no command has tried, or for a check
/// without a connection. Nobody has to do anything about it.
pub const NOT_USED: &str = "server-not-used";

/// The code of the error for a refused login, which only a command from the user can repeat.
pub const LOGIN_REFUSED: &str = "server-auth-failed";

fn not_used(name: &ServerName) -> CliError {
    let message = format!("no command has tried to reach {name} since the daemon started");
    CliError {
        exit_code: 4,
        ..CliError::unexpected(NOT_USED, message)
    }
}
