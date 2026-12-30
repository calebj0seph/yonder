//! The servers, with one primary connection to each.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use tokio::{
    sync::{Notify, Semaphore, watch},
    time::{Instant, sleep_until, timeout_at},
};
use tracing::{info, warn};

use super::{
    bulk::{Bulk, LoginFailure},
    primary::{Primary, requests::memory::Budget},
    registry::{OwedDeletion, Registry},
    syncs::{blocking, registry_unavailable},
};
use crate::{
    config::{self, Config, ConfigError, ServerName},
    error::CliError,
    protocol::{
        hello::{ClientDetails, Role, SessionId},
        message::SyncKey,
    },
    sync::id::Id,
    transport::{
        self, Connection,
        error::ConnectError,
        helper::{self, HelperConnection},
        remote::{DataRoot, SshCommand},
    },
};

mod ready;
#[cfg(test)]
mod tests;

use ready::Ready;

/// The shortest time between a failed attempt to connect and the next one. An SSH server can block
/// an address from which failures come quickly.
const RETRY_DELAY: Duration = Duration::from_secs(15);

/// The number of logins to one server that can be in progress for commands that run a program. With the one for
/// the syncs and the one for a [ready connection](ready), they stay below the number at which an SSH server
/// starts to refuse some, which is 10 by default.
pub const MAX_HELPER_LOGINS: usize = 4;

type Connecting = Pin<Box<dyn Future<Output = Result<Connection, ConnectError>> + Send>>;

/// Opens a connection. Tests join it to a server in the same process.
pub type Dial = Arc<dyn Fn(SshCommand, DataRoot, Role) -> Connecting + Send + Sync>;

type ConnectingToHelper =
    Pin<Box<dyn Future<Output = Result<HelperConnection, ConnectError>> + Send>>;

/// Opens a connection to the helper of `yonder exec`. Tests take the helper's side themselves.
pub type DialHelper = Box<dyn Fn(SshCommand) -> ConnectingToHelper + Send + Sync>;

/// Returns the function that connects to a helper with the system's `ssh`.
pub fn dial_helper_with_ssh() -> DialHelper {
    Box::new(|ssh| Box::pin(async move { helper::connect(&ssh).await }))
}

/// Returns the function that connects with the system's `ssh`.
pub fn dial_with_ssh() -> Dial {
    Arc::new(|ssh, root, role| {
        Box::pin(async move {
            let details = ClientDetails {
                role,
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
    registry: Arc<tokio::sync::Mutex<Registry>>,
    dial: Dial,
    dial_helper: DialHelper,
    servers: Mutex<BTreeMap<ServerName, Arc<Server>>>,
}

/// What we know of one server.
struct Server {
    /// Held during a login, so that commands that need the same server share it.
    login: tokio::sync::Mutex<()>,
    /// One for each login to the helper that can be in progress for a command.
    helper_logins: Semaphore,
    /// Wakes a command that waits for a place, when a connection to the helper is ready.
    became_ready: Notify,
    state: Mutex<State>,
    /// The memory of its answers, over all connections, because an index can outlast its connection.
    budget: Budget,
    /// Wakes the automatic flushes that wait for the server, when a command has reached or tried it.
    reached: watch::Sender<()>,
}

impl Default for Server {
    fn default() -> Self {
        Self {
            login: Default::default(),
            helper_logins: Semaphore::new(MAX_HELPER_LOGINS),
            became_ready: Notify::new(),
            state: Default::default(),
            budget: Budget::default(),
            reached: Default::default(),
        }
    }
}

/// The state is complete between any two steps of a login, because whoever waits for one can go away.
#[derive(Default)]
struct State {
    /// How to reach the server. A change in the configuration file changes this command, which makes the
    /// rest obsolete. The command for the helper differs only in a fixed part.
    ssh: Option<SshCommand>,
    /// Whether a command that may copy files has tried to reach the server. A login can ask for a touch of
    /// a key, so no automatic flush may start the first one.
    is_used: bool,
    outcome: Outcome,
    ready: Ready,
    /// The last login to the helper that failed. The connection in `outcome` can stay open meanwhile.
    helper_failure: Option<Failure>,
    bulk_failure: LoginFailure,
    /// The syncs for which an earlier connection ended before the server answered to every change. The
    /// server can still make these changes until another connection opens the data root.
    unfinished: BTreeSet<SyncKey>,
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
    /// An automatic flush, or a login for a later command.
    Watcher,
}

impl Caller {
    /// Whether nobody asked for the work, so that it gives way to commands.
    pub fn is_automatic(self) -> bool {
        match self {
            Self::Command | Self::Viewer => false,
            Self::Watcher => true,
        }
    }
}

#[derive(Default)]
enum Outcome {
    /// There is no result, for example because nobody waited for the last attempt.
    #[default]
    NotTried,
    Connected(Arc<Primary>),
    Failed(Failure),
}

/// Why there is no connection for the syncs, or none to the helper.
#[derive(Clone)]
enum Failure {
    /// Only a command from the user allows another login, because an SSH server can block an
    /// address after a few that it refused.
    LoginRefused(CliError),
    Other {
        error: CliError,
        at: Instant,
        caller: Caller,
    },
}

impl Failure {
    /// Describes a connection that could not be opened.
    fn new(
        name: &ServerName,
        server: &config::Server,
        error: &ConnectError,
        caller: Caller,
    ) -> Self {
        let mut reported = CliError::connect(error, &server.destination);
        if !matches!(error, ConnectError::LoginFailed(_)) {
            return Self::other(name, reported, caller);
        }
        let hint = reported.hint.unwrap_or_default();
        reported.hint = Some(format!(
            "{hint} Then run `yonder server check {name}`, which lets Yonder log in again."
        ));
        Self::LoginRefused(reported)
    }

    fn other(name: &ServerName, mut error: CliError, caller: Caller) -> Self {
        error.hint = Some(format!(
            "{} Then run `yonder server check {name}`, after which Yonder tries again at once.",
            error.hint.unwrap_or_default(),
        ));
        let at = Instant::now();
        Self::Other { error, at, caller }
    }

    /// Returns the error while it still forbids another attempt.
    fn forbids_retry(&self) -> Option<&CliError> {
        match self {
            Self::LoginRefused(error) => Some(error),
            Self::Other { error, at, .. } => (at.elapsed() < RETRY_DELAY).then_some(error),
        }
    }

    fn error(&self) -> &CliError {
        match self {
            Self::LoginRefused(error) | Self::Other { error, .. } => error,
        }
    }
}

impl Servers {
    pub fn new(registry: Registry, config: PathBuf, dial: Dial, dial_helper: DialHelper) -> Self {
        Self {
            client: registry.client().clone(),
            config,
            registry: Arc::new(tokio::sync::Mutex::new(registry)),
            dial,
            dial_helper,
            servers: Mutex::default(),
        }
    }

    pub fn registry(&self) -> &Arc<tokio::sync::Mutex<Registry>> {
        &self.registry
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
        let config = self.existing_config().await?;
        let configured = config.server(name)?;
        let ssh = config.serve_command(configured);
        let (is_first, bulk_failure) = {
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
                Outcome::Failed(failure) if let Some(error) = failure.forbids_retry() => {
                    return Err(error.clone());
                }
                Outcome::NotTried | Outcome::Connected(_) | Outcome::Failed(_) => {}
            }
            // A login that the server refused to the helper would fail here as well.
            if let Some(Failure::LoginRefused(error)) = &state.helper_failure {
                return Err(error.clone());
            }
            state.disconnect();
            (is_first, Arc::clone(&state.bulk_failure))
        };

        let budget = server.budget.clone();
        let bulk = Bulk::new(&self.dial, &ssh, configured, bulk_failure);
        let connected = self
            .log_in(configured, ssh.clone(), name, caller, budget, bulk)
            .await;
        let (outcome, result) = match connected {
            Ok(primary) => {
                info!("connected to {name}");
                (Outcome::Connected(Arc::clone(&primary)), Ok(primary))
            }
            Err(failure) => {
                let error = failure.error().clone();
                warn!("could not connect to {name}: {}", error.message);
                (Outcome::Failed(failure), Err(error))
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
        budget: Budget,
        bulk: Arc<Bulk>,
    ) -> Result<Arc<Primary>, Failure> {
        match (self.dial)(ssh, server.root.clone(), Role::Primary).await {
            Ok(connection) => {
                let mut primary = Primary::new(name.to_string(), connection, budget);
                bulk.close_after(primary.ended());
                primary.bulk = Some(bulk);
                match primary.open_root(self.client.clone()).await {
                    Ok(()) => Ok(Arc::new(primary)),
                    Err(error) => Err(Failure::other(name, error, caller)),
                }
            }
            Err(error) => Err(Failure::new(name, server, &error, caller)),
        }
    }

    /// Opens a connection to the helper on a server, and returns it with the `ssh` of [`State`]. The rules after
    /// a failure are those of [`primary`](Self::primary), whose own connection can stay open all the time.
    async fn log_in_to_helper(
        &self,
        name: &ServerName,
        caller: Caller,
    ) -> Result<(SshCommand, HelperConnection), CliError> {
        let server = self.server(name);
        let config = self.existing_config().await?;
        let configured = config.server(name)?;
        let ssh = config.serve_command(configured);
        {
            let mut state = server.state.lock().unwrap();
            if state.ssh.as_ref() != Some(&ssh) {
                if caller.is_automatic() {
                    return Err(not_used(name));
                }
                state.reset(Some(ssh.clone()));
                state.is_used = true;
            }
            let failure = state.helper_failure.as_ref();
            if let Some(error) = failure.and_then(Failure::forbids_retry) {
                return Err(error.clone());
            }
            // The server can have refused another login while this one waited for its place.
            if let Outcome::Failed(Failure::LoginRefused(error)) = &state.outcome {
                return Err(error.clone());
            }
        }
        let connected = (self.dial_helper)(config.helper_command(configured)).await;
        let failed = |error| {
            let failure = Failure::new(name, configured, &error, caller);
            let error = failure.error().clone();
            warn!(
                "could not connect to the helper on {name}: {}",
                error.message
            );
            let mut state = server.state.lock().unwrap();
            if state.ssh.as_ref() != Some(&ssh) {
                return error;
            }
            // Nobody saw this attempt, so its error would be a surprise for a command.
            if caller.is_automatic() && !matches!(failure, Failure::LoginRefused(_)) {
                return error;
            }
            // Another login at the same time can have been refused, which counts for longer.
            if let Some(Failure::LoginRefused(refused)) = &state.helper_failure {
                return refused.clone();
            }
            state.helper_failure = Some(failure);
            error
        };
        match connected {
            Ok(helper) => Ok((ssh, helper)),
            Err(error) => Err(failed(error)),
        }
    }

    /// Makes the next command open a new connection if this is still the current one, because the server's name
    /// can lead to another machine now. Flushes that run keep the old one until they end. The ready connections
    /// can lead to the other machine too.
    pub fn disconnect(&self, name: &ServerName, old: &Weak<Primary>) {
        let server = self.server(name);
        let mut state = server.state.lock().unwrap();
        state.ready = Ready::default();
        if let Outcome::Connected(primary) = &state.outcome
            && std::ptr::eq(old.as_ptr(), Arc::as_ptr(primary))
        {
            state.disconnect();
        }
    }

    /// Returns the last connection to a server, which can have ended, unless there has been a reason for
    /// another one since.
    pub fn current(&self, name: &ServerName) -> Option<Arc<Primary>> {
        match &self.server(name).state.lock().unwrap().outcome {
            Outcome::Connected(primary) => Some(Arc::clone(primary)),
            Outcome::NotTried | Outcome::Failed(_) => None,
        }
    }

    /// Returns why a server does not have all connections for large files that the user allows.
    pub fn bulk_failure(&self, name: &ServerName) -> Option<CliError> {
        self.current(name)?.bulk.as_ref()?.failure()
    }

    /// Waits until a command can connect, if an automatic flush has just failed to do so. The user did not
    /// see that attempt, so its error would be a surprise.
    pub async fn wait_after_watcher(&self, name: &ServerName) {
        let server = self.server(name);
        let login = server.login.lock().await;
        let failed_at = match &server.state.lock().unwrap().outcome {
            Outcome::Failed(Failure::Other {
                at,
                caller: Caller::Watcher,
                ..
            }) => *at,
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
        sync: &SyncKey,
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

    /// Whether a command has tried to reach a server, without which the daemon does not log in by itself.
    pub fn is_used(&self, name: &ServerName) -> bool {
        self.server(name).state.lock().unwrap().is_used
    }

    /// Lets the next command and the next automatic flush connect at once, because the user has just
    /// reached the server. The ready connections close, so that later programs get what the login gives now.
    pub async fn forget_failure(&self, name: &ServerName) -> Result<(), CliError> {
        let server = self.server(name);
        let _login = server.login.lock().await;
        let config = self.config().await?;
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
            state.helper_failure = None;
            *state.bulk_failure.lock().unwrap() = None;
            state.ready = Ready::default();
            state.is_used = true;
        }
        server.reached.send_replace(());
        Ok(())
    }

    /// Reads the configuration. This closes the connections to servers that the user has removed from it,
    /// because each one keeps a data root locked. A server also owes no deletion any more when its name does
    /// not lead to it now, even if the name leads there again later. A change that is undone before the next
    /// call has no effect. This also closes the ready connections that the file does not ask for any more.
    pub async fn config(&self) -> Result<Config, CliError> {
        // A program that saves the file can leave a moment without it, so this says nothing about the servers.
        Ok(self.find_config().await?.unwrap_or_default())
    }

    /// As [`config`](Self::config), but fails without a configuration file, because nobody knows then how to
    /// reach a server or which ones have to delete a sync.
    pub async fn existing_config(&self) -> Result<Config, CliError> {
        let config = self.find_config().await?;
        config.ok_or_else(|| ConfigError::Missing(self.config.clone()).into())
    }

    async fn find_config(&self) -> Result<Option<Config>, CliError> {
        let Some(config) = Config::find(&self.config)? else {
            return Ok(None);
        };
        for (name, server) in &*self.servers.lock().unwrap() {
            let mut state = server.state.lock().unwrap();
            match config.servers.get(name) {
                None => state.reset(None),
                Some(configured) => state.ready.keep_at_most(configured.exec_ready),
            }
        }
        self.end_deletions(&config).await?;
        Ok(Some(config))
    }

    /// Strikes the owed deletions on servers to which the configuration does not lead.
    async fn end_deletions(&self, config: &Config) -> Result<(), CliError> {
        let mut registry = Arc::clone(&self.registry).lock_owned().await;
        let mut kept = registry.owed_deletions().to_vec();
        kept.retain(|OwedDeletion { key, server, route, .. }| {
            let is_kept = config.route(server).as_ref() == Some(route);
            if !is_kept {
                let name = &key.name;
                info!("{name} stays on {server}, which has left the configuration or changed there");
            }
            is_kept
        });
        if kept == registry.owed_deletions() {
            return Ok(());
        }
        let ended =
            blocking(move || registry.change(|content| content.owed_deletions = kept)).await;
        ended.map_err(|error| registry_unavailable(&error))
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
        self.ready = Ready::default();
        self.helper_failure = None;
        self.bulk_failure = Default::default();
    }

    /// Closes the connection, which would keep the data root locked.
    fn disconnect(&mut self) {
        if let Outcome::Connected(primary) = std::mem::take(&mut self.outcome) {
            self.unfinished.extend(primary.unfinished_changes());
        }
    }
}

/// The code of the error for an automatic flush to a server that no command has tried. Nobody has to do
/// anything about it.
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
