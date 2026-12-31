//! The servers, with one primary connection to each.

use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use futures_util::future::BoxFuture;
use tokio::{
    sync::{Notify, Semaphore, watch},
    time::{Instant, sleep_until, timeout_at},
};
use tracing::{info, warn};

use super::{
    primary::{
        CONNECTION_LOST, Primary,
        requests::{Requests, memory::Budget},
    },
    registry::{OwedDeletion, Registry},
    syncs::{blocking, registry_unavailable},
};
use crate::{
    config::{self, Config, ConfigError, MaxConnections, ServerName},
    error::{CliError, UNAVAILABLE},
    protocol::message::SyncKey,
    sync::id::Id,
    transport::{
        self, Connection, ExtraConnection,
        error::ConnectError,
        helper::{self, HelperConnection},
        remote::{DataRoot, SshCommand},
    },
};

pub mod extra;
mod ready;
#[cfg(test)]
mod tests;

use extra::{ExtraConnections, rule::Logins};
use ready::Ready;

/// Minimum wait between a failed connection attempt and the next retry, because an SSH server can block an
/// address that fails repeatedly in quick succession.
const RETRY_DELAY: Duration = Duration::from_secs(15);

/// Maximum concurrent helper logins to one server for `yonder exec` commands. Together with one login for
/// syncs, one for a [ready connection](ready) and [`MAX_EXTRA_LOGINS`](extra::rule::MAX_EXTRA_LOGINS), this
/// stays below the default threshold of 10 at which an SSH server starts refusing some logins.
pub const MAX_HELPER_LOGINS: usize = 4;

type Connecting<C> = BoxFuture<'static, Result<C, ConnectError>>;

/// Factory for server connections. Tests wire this to an in-process fake server.
pub type Dial = Box<dyn Fn(SshCommand, DataRoot) -> Connecting<Connection> + Send + Sync>;

/// Factory for extra connections.
pub type DialExtra = Arc<dyn Fn(SshCommand) -> Connecting<ExtraConnection> + Send + Sync>;

/// Factory for `yonder exec` helper connections. Tests implement the helper end directly.
pub type DialHelper = Box<dyn Fn(SshCommand) -> Connecting<HelperConnection> + Send + Sync>;

/// The functions that open each kind of connection.
pub struct Dials {
    pub primary: Dial,
    pub extra: DialExtra,
    pub helper: DialHelper,
}

impl Dials {
    /// Connects with the system's `ssh`.
    pub fn with_ssh() -> Self {
        Self {
            primary: Box::new(|ssh, root| {
                Box::pin(async move { transport::connect(&ssh, &root).await })
            }),
            extra: Arc::new(|ssh| Box::pin(async move { transport::connect_extra(&ssh).await })),
            helper: Box::new(|ssh| Box::pin(async move { helper::connect(&ssh).await })),
        }
    }
}

pub struct Servers {
    client: Id,

    /// Path to the configuration file. Re-read on each operation so edits take effect immediately and no
    /// command falls back to an older version.
    config: PathBuf,

    registry: Arc<tokio::sync::Mutex<Registry>>,
    dials: Dials,
    servers: Mutex<BTreeMap<ServerName, Arc<Server>>>,

    /// `max_connections` when the configuration was last read.
    max_connections: watch::Sender<MaxConnections>,
}

/// Per-server connection state and coordination.
struct Server {
    /// Serialises primary logins so concurrent commands needing the same server share one login attempt.
    login: tokio::sync::Mutex<()>,

    /// Permits capping concurrent helper logins for `yonder exec` commands.
    helper_logins: Semaphore,

    /// Wakes a command waiting for a helper login slot once a ready connection becomes available.
    became_ready: Notify,

    state: Mutex<State>,

    /// Shared memory budget for replies from this server across connections, because retained indexes can
    /// outlast their connection.
    budget: Budget,

    /// Signals waiting automatic flushes once a command has reached or tried this server.
    reached: watch::Sender<()>,

    extra_logins: Mutex<Logins>,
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
            extra_logins: Default::default(),
        }
    }
}

/// Mutable state for one server. Must stay consistent across `.await` points during login because a waiting
/// caller can be cancelled at any time.
#[derive(Default)]
struct State {
    /// Configured `ssh` command for the server. A configuration change that alters this command invalidates
    /// the rest of the state. The helper command differs only in a fixed part.
    ssh: Option<SshCommand>,

    /// Whether a command has allowed automatic flushes to log in to this server. Automatic flushes must not
    /// start the first login, because logging in can require touching a security key.
    is_used: bool,

    outcome: Outcome,
    ready: Ready,

    /// Most recent failed helper login. The primary connection in `outcome` can remain open meanwhile.
    helper_failure: Option<Failure>,

    /// The requests of the connections over which the server can still change files, empty until the first
    /// connection. A running flush can keep using a connection that is no longer in `outcome`, and the server
    /// can keep applying the changes of an ended one until a new connection locks the data root.
    connections: Vec<Arc<Requests>>,
}

/// Kind of caller requesting a server connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Caller {
    Command,

    /// Read-only command that does not mark the server as used, so automatic flushes do not start because of
    /// it.
    Viewer,

    /// Background work: an automatic flush or a refill login for a ready helper connection.
    Watcher,
}

impl Caller {
    /// Returns whether this caller is background work that should yield to explicit commands.
    pub fn is_automatic(self) -> bool {
        match self {
            Self::Command | Self::Viewer => false,
            Self::Watcher => true,
        }
    }
}

#[derive(Default)]
enum Outcome {
    /// No connection result is cached (for example because the previous attempt was cancelled).
    #[default]
    NotTried,
    Connected(Arc<Primary>),
    Failed(Failure),
}

/// Recorded failure for a primary or helper connection attempt.
#[derive(Clone)]
enum Failure {
    /// Authentication failed. No further login is attempted until the user clears it with a command, because
    /// an SSH server can block an address after repeated authentication failures.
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

        // `ConnectError` advises to run the command again, but the daemon does not log in again until this
        // check succeeds.
        reported.hint = Some(format!(
            "Make `ssh {}` log in without a prompt, for example by loading the key into an SSH \
             agent, then run `yonder server check {name}`. More failed logins can get your address \
             blocked.",
            server.destination
        ));
        Self::LoginRefused(reported)
    }

    fn other(name: &ServerName, mut error: CliError, caller: Caller) -> Self {
        error.hint = Some(format!(
            "{} Then run `yonder server check {name}`.",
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
    pub fn new(registry: Registry, config: PathBuf, dials: Dials) -> Self {
        Self {
            client: registry.client().clone(),
            config,
            registry: Arc::new(tokio::sync::Mutex::new(registry)),
            dials,
            servers: Mutex::default(),
            max_connections: Default::default(),
        }
    }

    pub fn registry(&self) -> &Arc<tokio::sync::Mutex<Registry>> {
        &self.registry
    }

    /// Returns a receiver that wakes when a command has reached a server, or was the first to try.
    pub fn subscribe(&self, name: &ServerName) -> watch::Receiver<()> {
        self.server(name).reached.subscribe()
    }

    /// Returns the open primary connection to `name`, connecting if needed. While a recent failure or refused
    /// login blocks retries, returns that error without attempting another connection.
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

        let is_first_command = {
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

            let is_first_command = caller == Caller::Command && !state.is_used;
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

            // If the server refused authentication to the helper, a primary login would be refused too.
            if let Some(error) = state.refused_login() {
                return Err(error.clone());
            }

            state.outcome = Outcome::NotTried;
            is_first_command
        };

        let connected = self
            .log_in(&server, configured, ssh.clone(), name, caller)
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
            if let Ok(primary) = &result {
                // Acquiring the data root lock proves the server has finished handling any earlier connection
                // to that data root. A connection that is still open leads to a different data root.
                state.connections.retain(|requests| requests.is_open());
                state.connections.push(Arc::clone(&primary.requests));
            }

            // The user can have removed the server meanwhile. The caller still uses the connection then.
            if state.ssh.as_ref() == Some(&ssh) {
                state.outcome = outcome;
            }
        }

        if caller == Caller::Command && (is_first_command || result.is_ok()) {
            server.reached.send_replace(());
        }

        result
    }

    async fn log_in(
        &self,
        server: &Arc<Server>,
        configured: &config::Server,
        ssh: SshCommand,
        name: &ServerName,
        caller: Caller,
    ) -> Result<Arc<Primary>, Failure> {
        let connection = (self.dials.primary)(ssh.clone(), configured.root.clone())
            .await
            .map_err(|error| Failure::new(name, configured, &error, caller))?;

        let connections = connection.connections.clone();
        let primary = Primary::new(name.to_string(), connection, server.budget.clone());

        primary
            .open_root(self.client.clone())
            .await
            .map_err(|mut error| {
                // The daemon repeats this failure for `RETRY_DELAY`, so running the command again at once would
                // not help.
                if error.code == CONNECTION_LOST {
                    let destination = &configured.destination;
                    error.hint = Some(format!("Check that `ssh {destination}` connects."));
                }
                Failure::other(name, error, caller)
            })?;

        let primary = Arc::new(primary);
        let extra = ExtraConnections {
            name: name.clone(),
            primary: Arc::downgrade(&primary),
            connections,
            ssh,
            dial: Arc::clone(&self.dials.extra),
            maximum: self.max_connections.subscribe(),
            server: Arc::downgrade(server),
        };
        tokio::spawn(extra.manage_until(primary.ended()));
        Ok(primary)
    }

    /// Opens a helper connection to `name` and returns it alongside the server's configured [`SshCommand`].
    /// Applies the same retry-backoff rules as [`primary`](Self::primary). The primary connection can stay
    /// open.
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
            if let Some(error) = state.refused_login() {
                return Err(error.clone());
            }
        }

        let connect_error = match (self.dials.helper)(config.helper_command(configured)).await {
            Ok(helper) => return Ok((ssh, helper)),
            Err(error) => error,
        };

        let failure = Failure::new(name, configured, &connect_error, caller);
        let error = failure.error().clone();
        warn!(
            "could not connect to the helper on {name}: {}",
            error.message
        );

        let mut state = server.state.lock().unwrap();
        if state.ssh.as_ref() != Some(&ssh) {
            return Err(error);
        }

        // Do not cache background failures other than refused logins, because a command that did not see
        // this attempt would receive a surprise error.
        if caller.is_automatic() && !matches!(failure, Failure::LoginRefused(_)) {
            return Err(error);
        }

        // Keep a concurrent `LoginRefused` error, because it blocks retries until the user clears it.
        if let Some(Failure::LoginRefused(refused)) = &state.helper_failure {
            return Err(refused.clone());
        }

        state.helper_failure = Some(failure);
        Err(error)
    }

    /// Closes all ready helper connections and drops the cached primary connection if it is still `old`,
    /// because `name` may now resolve to a different machine. Running flushes keep using `old` until they
    /// finish.
    pub fn disconnect(&self, name: &ServerName, old: &Weak<Primary>) {
        let server = self.server(name);
        let mut state = server.state.lock().unwrap();
        state.ready = Ready::default();

        if let Outcome::Connected(primary) = &state.outcome
            && std::ptr::eq(old.as_ptr(), Arc::as_ptr(primary))
        {
            state.outcome = Outcome::NotTried;
        }
    }

    /// Returns the cached primary connection for `name` (even if closed), or `None` if no connection is
    /// currently cached.
    pub fn current(&self, name: &ServerName) -> Option<Arc<Primary>> {
        match &self.server(name).state.lock().unwrap().outcome {
            Outcome::Connected(primary) => Some(Arc::clone(primary)),
            Outcome::NotTried | Outcome::Failed(_) => None,
        }
    }

    /// Waits out the retry delay if an automatic flush recently failed to connect for a reason other than a
    /// refused login, so the command retries cleanly instead of surfacing an error from a background attempt
    /// the user did not see.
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

    /// Waits until `deadline` for `name` to acknowledge every in-flight change for `sync`, connecting if
    /// needed to acquire the data root lock and prove earlier changes finished. Returns `true` once no
    /// server-side changes remain in flight.
    pub async fn finish_changes(
        &self,
        name: &ServerName,
        sync: &SyncKey,
        deadline: Instant,
    ) -> bool {
        let connections = self.server(name).state.lock().unwrap().connections.clone();
        let (open, ended): (Vec<_>, Vec<_>) =
            connections.iter().partition(|requests| requests.is_open());
        // Until the first connection, changes from an earlier daemon can still be running on the server.
        let must_connect = connections.is_empty()
            || ended
                .iter()
                .any(|requests| requests.unfinished_changes().contains(sync));

        let finished = async {
            for requests in open {
                if !requests.finish_changes(sync).await {
                    // A new connection can lead to another machine, so it would prove nothing.
                    return false;
                }
            }

            if !must_connect {
                return true;
            }

            // Only one connection can hold the lock of a data root, so connecting proves that earlier
            // connections to the same data root have ended.
            match self.primary(name, Caller::Viewer).await {
                Ok(primary) => primary.requests.finish_changes(sync).await,
                Err(_) => false,
            }
        };

        timeout_at(deadline, finished).await.unwrap_or(false)
    }

    /// Checks that the server still responds by sending a fresh `OpenRoot` request. An open connection alone
    /// does not prove the server is still reachable, because detecting a silent link takes 15 seconds.
    pub async fn check(&self, primary: &Primary) -> Result<(), CliError> {
        primary.open_root(self.client.clone()).await
    }

    /// Returns whether a command has tried to reach `name`. Until then, the daemon does not log in
    /// automatically.
    pub fn is_used(&self, name: &ServerName) -> bool {
        self.server(name).state.lock().unwrap().is_used
    }

    /// If `name` is still configured, clears cached connection failures and marks it as used so the next
    /// command or automatic flush can connect immediately. Closes ready helper connections so later programs
    /// pick up the current login environment.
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
            state.ready = Ready::default();
            state.is_used = true;
        }

        server.reached.send_replace(());
        Ok(())
    }

    /// Reads the configuration file, returning an empty config if the file is missing. Closes connections to
    /// removed servers (because each open connection keeps a data root locked), trims excess ready helper
    /// connections, and cancels owed deletions whose server route changed (even if restored later). An edit
    /// reverted before the next call has no effect.
    pub async fn config(&self) -> Result<Config, CliError> {
        // Saving a file can briefly leave it missing, so treat absence as an empty read without closing
        // servers.
        Ok(self.find_config().await?.unwrap_or_default())
    }

    /// Like [`config`](Self::config), but returns an error if the configuration file is missing, because
    /// Yonder cannot tell how to reach a server or which servers still owe deletions without it.
    pub async fn existing_config(&self) -> Result<Config, CliError> {
        self.find_config()
            .await?
            .ok_or_else(|| ConfigError::Missing(self.config.clone()).into())
    }

    async fn find_config(&self) -> Result<Option<Config>, CliError> {
        let Some(config) = Config::find(&self.config)? else {
            return Ok(None);
        };

        self.max_connections.send_replace(config.max_connections);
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

    /// Removes owed deletions whose configured server route no longer matches `config`.
    async fn end_deletions(&self, config: &Config) -> Result<(), CliError> {
        let mut registry = Arc::clone(&self.registry).lock_owned().await;
        let mut kept = registry.owed_deletions().to_vec();
        kept.retain(|OwedDeletion { key, server, route, .. }| {
            let is_kept = config.route(server).as_ref() == Some(route);
            if !is_kept {
                let name = &key.name;
                info!(
                    "cancelling the pending deletion of {name} on {server}, because {server} was \
                     removed from the configuration or changed"
                );
            }
            is_kept
        });

        if kept == registry.owed_deletions() {
            return Ok(());
        }

        blocking(move || registry.change(|content| content.owed_deletions = kept))
            .await
            .map_err(|error| registry_unavailable(&error))
    }

    fn server(&self, name: &ServerName) -> Arc<Server> {
        let mut servers = self.servers.lock().unwrap();
        Arc::clone(servers.entry(name.clone()).or_default())
    }
}

impl State {
    /// Returns the error of a primary or helper login that the server refused, which forbids all further
    /// logins until the user clears it.
    ///
    /// A refused extra login doesn't count, because it always opens a TCP connection of its own. The others
    /// can still work over one that the user's SSH configuration shares.
    fn refused_login(&self) -> Option<&CliError> {
        match (&self.outcome, &self.helper_failure) {
            (Outcome::Failed(Failure::LoginRefused(error)), _)
            | (_, Some(Failure::LoginRefused(error))) => Some(error),
            _ => None,
        }
    }

    /// Resets all state tied to the previous `ssh` command, disconnecting any open primary connection.
    fn reset(&mut self, ssh: Option<SshCommand>) {
        self.outcome = Outcome::NotTried;
        self.ssh = ssh;
        self.is_used = false;
        self.ready = Ready::default();
        self.helper_failure = None;
    }
}

/// Error code when an automatic flush skips a server that no command has tried yet. Expected and requires no
/// action.
pub const NOT_USED: &str = "server-not-used";

fn not_used(name: &ServerName) -> CliError {
    let message = format!("no command has tried to reach {name} since the daemon started");
    CliError {
        exit_code: UNAVAILABLE,
        ..CliError::unexpected(NOT_USED, message)
    }
}
