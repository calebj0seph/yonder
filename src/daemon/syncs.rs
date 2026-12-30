//! What the daemon does for the `yonder sync` commands, and for the syncs that it watches.

use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::future::join_all;
use serde_json::json;
use tokio::{
    sync::Semaphore,
    task::{JoinSet, spawn_blocking},
    time::{Instant, timeout},
};

use super::{
    exec::Commands,
    local::LocalDirectory,
    primary::{Primary, RESPONSE_LIMIT, ROOT_REPLACED, not_responding},
    registry::{self, LocalKey, Registry, Sync, SyncState},
    servers::{Caller, Dial, DialHelper, Servers},
    watcher::StartWatcher,
};
use crate::{
    config::{Config, ConfigError, ServerName},
    error::{CliError, MISSING_SERVER_ADVICE, SERVER_NOT_FOUND},
    ipc::{
        flush::FlushReport,
        sync::{Started, Stopped, SyncRequest, UnavailableServer},
    },
    protocol::message::{RecordState, ServerSync},
    sync::{id::Id, name::SyncName},
};
use flush::INTERRUPTION_LIMIT;
use owed::Attempts;
use turns::{LoneTurn, Turns};

mod claims;
mod create;
mod delete;
pub mod exec;
mod flush;
mod owed;
mod report;
mod scan;
mod status;
#[cfg(test)]
mod tests;
mod turns;
mod verify;
pub mod watch;

/// The syncs of this client and the servers that have them.
pub struct Syncs {
    /// The directories with files of Yonder itself, which no sync may have.
    own_directories: Vec<PathBuf>,
    /// The directory with a [cache](crate::sync::scan) for each sync.
    caches: PathBuf,
    registry: Arc<tokio::sync::Mutex<Registry>>,
    pub(super) servers: Arc<Servers>,
    turns: Turns,
    start_watcher: Arc<StartWatcher>,
    watches: Mutex<BTreeMap<Id, watch::Tasks>>,
    /// The deletions that no command waits for.
    deletions: Mutex<JoinSet<()>>,
    attempts: Attempts,
    /// The directory of the last sync with each name, if that was deleted with it.
    deleted_directories: Mutex<BTreeMap<SyncName, LocalDirectory>>,
    /// How long a watched sync goes without a comparison. See [`watch::CHECK_INTERVAL`].
    check_interval: Duration,
    /// Lets one automatic flush at a time scan a directory.
    automatic_scans: Semaphore,
    /// The programs that run on servers in the directories of the syncs.
    commands: Commands,
}

/// What the daemon sends to a command.
pub struct Response {
    /// A `Result` as JSON.
    pub text: String,
    /// What the command has to receive before [`Syncs::confirm`].
    pub flushed: Option<FlushReport>,
}

impl From<String> for Response {
    fn from(text: String) -> Self {
        Self {
            text,
            flushed: None,
        }
    }
}

/// The result of asking one server.
type Answer<T> = (ServerName, Result<T, CliError>);

impl Syncs {
    pub fn new(
        registry: Registry,
        config: PathBuf,
        caches: PathBuf,
        dial: Dial,
        dial_helper: DialHelper,
        start_watcher: StartWatcher,
        check_interval: Duration,
    ) -> Self {
        let servers = Servers::new(registry, config.clone(), dial, dial_helper);
        Self {
            // Both files have a directory of their own.
            own_directories: [&config, &caches]
                .into_iter()
                .filter_map(|path| path.parent().map(PathBuf::from))
                .collect(),
            caches,
            registry: Arc::clone(servers.registry()),
            servers: Arc::new(servers),
            check_interval,
            turns: Turns::default(),
            start_watcher: Arc::new(start_watcher),
            watches: Mutex::default(),
            deletions: Mutex::default(),
            attempts: Attempts::default(),
            deleted_directories: Mutex::default(),
            automatic_scans: Semaphore::new(1),
            commands: Commands::default(),
        }
    }

    pub async fn answer(self: &Arc<Self>, request: SyncRequest) -> Response {
        let answer = match request {
            SyncRequest::Create {
                name,
                directory,
                servers,
                is_watched,
                base,
                skipped,
            } => json!(
                self.create(name, directory, servers, is_watched, base, skipped)
                    .await
            ),
            SyncRequest::List => json!(self.list().await),
            SyncRequest::Status { name } => {
                // The answer can name every file, so writing it would stop the pings.
                let status = self.status(name).await;
                return blocking(move || json!(status).to_string().into()).await;
            }
            SyncRequest::Flush {
                syncs,
                servers,
                time_limit,
            } => {
                let report = self.flush(syncs, servers, time_limit).await;
                return blocking(move || Response {
                    text: json!(report).to_string(),
                    flushed: report.ok(),
                })
                .await;
            }
            SyncRequest::Verify { name, servers } => {
                let verification = self.verify(&name, servers).await;
                return blocking(move || json!(verification).to_string().into()).await;
            }
            SyncRequest::Stop { name } => json!(self.stop(&name).await),
            SyncRequest::Start { name, is_watched } => json!(self.start(&name, is_watched).await),
            SyncRequest::Delete {
                name,
                servers,
                skips_unreachable,
                is_confirmed,
            } => json!(
                self.delete_on(name, servers, skips_unreachable, is_confirmed)
                    .await
            ),
            SyncRequest::DeleteOrphan {
                name,
                server,
                is_confirmed,
            } => json!(self.delete_orphan(name, server, is_confirmed).await),
            SyncRequest::Path { name, server } => json!(self.path(&name, server).await),
            SyncRequest::ServerChanged { server } => json!(self.server_changed(&server).await),
        };
        answer.to_string().into()
    }

    async fn stop(self: &Arc<Self>, name: &SyncName) -> Result<Stopped, CliError> {
        let deadline = Instant::now() + INTERRUPTION_LIMIT;
        let key = self.find(name).await?;
        let _turn = self.turn(&key.id).await;
        let sync = self.sync(&key).await?;
        self.set_state(&key, SyncState::Stopped).await?;
        self.commands.stop(&key.id);
        self.update_watch(&key).await;
        let unfinished_servers = self.unfinished_servers(name, &sync, deadline).await;
        Ok(Stopped { unfinished_servers })
    }

    /// Waits until the servers have answered to every change that they got, at most until `deadline`.
    /// Returns those that can still change files afterwards.
    async fn unfinished_servers(
        &self,
        name: &SyncName,
        sync: &Sync,
        deadline: Instant,
    ) -> Vec<ServerName> {
        let finished = sync.servers.keys().map(async |server| {
            let copy = sync.copy(name, server);
            let is_finished = self.servers.finish_changes(server, &copy, deadline).await;
            (!is_finished).then(|| server.clone())
        });
        join_all(finished).await.into_iter().flatten().collect()
    }

    async fn start(
        self: &Arc<Self>,
        name: &SyncName,
        is_watched: bool,
    ) -> Result<Started, CliError> {
        let deadline = Instant::now() + INTERRUPTION_LIMIT;
        let key = self.find(name).await?;
        self.config().await?;
        let turn = self.turn(&key.id).await;
        let sync = self.sync(&key).await?;
        let directory = sync.directory.clone();
        let state = SyncState::started(is_watched);
        if !blocking(move || directory.is_in_place()).await {
            return Err(self.root_missing(name, &Sync { state, ..sync }));
        }
        self.set_state(&key, state).await?;
        self.update_watch(&key).await;
        let watching = self.watching(&key.id).await;
        if !is_watched {
            return Ok(Started {
                watching,
                unavailable_servers: Vec::new(),
                unfinished_servers: self.unfinished_servers(name, &sync, deadline).await,
            });
        }
        // An automatic flush can go on with the servers that answer.
        drop(turn);
        // The daemon connects by itself only to servers that a command has tried to reach.
        let checked = self.check(sync.servers.keys()).await;
        let unavailable = checked.into_iter().filter_map(|(server, answer)| {
            Some(UnavailableServer {
                server,
                error: answer.err()?,
            })
        });
        // The user can have deleted the directory meanwhile.
        self.sync(&key).await?;
        Ok(Started {
            watching,
            unavailable_servers: unavailable.collect(),
            unfinished_servers: Vec::new(),
        })
    }

    async fn path(&self, name: &SyncName, server: Option<ServerName>) -> Result<String, CliError> {
        let key = self.find(name).await?;
        let sync = self.sync(&key).await?;
        let server = match (server, sync.servers.keys().next()) {
            (Some(server), _) => {
                self.refuse_other_servers(name, &sync, [&server]).await?;
                server
            }
            (None, Some(only)) if sync.servers.len() == 1 => only.clone(),
            (None, _) => {
                let message = format!(
                    "`{name}` is on {}. Choose one with `--server`",
                    join(sync.servers.keys())
                );
                return Err(CliError::usage(message));
            }
        };
        // Something else can have the name on a server that refused the sync.
        let created = ServerSync {
            key: sync.copy(name, &server),
            state: RecordState::Created,
        };
        let find_path = async |primary: Arc<Primary>| {
            let is_created = primary.list_syncs().await?.contains(&created);
            Ok(is_created.then(|| remote_path(&primary.root, name)))
        };
        let caller = Caller::Command;
        if let Some(path) = self.ask_one(&server, caller, &find_path).await? {
            return Ok(path);
        }
        Err(not_created(name, &sync, &server))
    }

    /// Applies the configuration at once and not at the next command, and allows a new connection to
    /// a server that failed before. Returns the syncs that use the server.
    async fn server_changed(&self, server: &ServerName) -> Result<Vec<SyncName>, CliError> {
        self.servers.forget_failure(server).await?;
        let registry = self.registry.lock().await;
        let syncs = registry.syncs().iter();
        let users = syncs.filter(|(_, sync)| sync.servers.contains_key(server));
        Ok(users.map(|(name, _)| name.clone()).collect())
    }

    /// Waits until no other command works on the sync.
    async fn turn(&self, sync: &Id) -> LoneTurn {
        self.turns.of(sync).alone().await
    }

    /// Keeps every other command away from a sync until the result is dropped.
    #[cfg(test)]
    pub(super) async fn lone_turn(&self, name: &SyncName) -> impl Sized + use<> {
        let key = self.find(name).await.unwrap();
        self.turn(&key.id).await
    }

    async fn config(&self) -> Result<Config, CliError> {
        self.servers.config().await
    }

    /// Finds out which sync a command means. The command calls this once, before it waits for anything, and uses
    /// the key from then on, because another sync can get the name.
    async fn find(&self, name: &SyncName) -> Result<LocalKey, CliError> {
        let registry = self.registry.lock().await;
        let sync = registry.syncs().get(name);
        let sync = sync.ok_or_else(|| self.not_found(name, &registry))?;
        Ok(sync.key(name))
    }

    /// Returns a sync for a command. If its directory was deleted, the answer is the same before and after the
    /// daemon has stored that.
    async fn sync(&self, key: &LocalKey) -> Result<Sync, CliError> {
        // This comes first, because the end of the deletion removes the sync before it forgets the directory.
        let is_deleted = self.is_directory_deleted(&key.id).await;
        let sync = self.registered(key).await?;
        if !is_deleted {
            return Ok(sync);
        }
        // The watcher can have missed that.
        self.turns.of(&key.id).changes.report_missing_root();
        let mut error = deleted_with_directory(&key.name, &sync.directory);
        self.add_last_errors(&mut error, &sync.servers);
        Err(error)
    }

    /// Returns a sync that is in the registry, whatever happened to its directory.
    async fn registered(&self, key: &LocalKey) -> Result<Sync, CliError> {
        let registry = self.registry.lock().await;
        match registry.sync(key) {
            Some(sync) => Ok(sync.clone()),
            None if registry.syncs().contains_key(&key.name) => Err(replaced(&key.name)),
            None => Err(self.not_found(&key.name, &registry)),
        }
    }

    /// Returns the error for a sync whose directory is not in its place.
    fn root_missing(&self, name: &SyncName, sync: &Sync) -> CliError {
        if self.turns.of(&sync.id).root.is_deleted() {
            return deleted_with_directory(name, &sync.directory);
        }
        local_root_missing(name, sync)
    }

    /// Refuses servers from the user that the sync does not have. The error says so when the configuration does not
    /// have the server either.
    async fn refuse_other_servers(
        &self,
        name: &SyncName,
        sync: &Sync,
        servers: impl IntoIterator<Item = &ServerName>,
    ) -> Result<(), CliError> {
        for server in servers {
            if let Err(error) = refuse_other_server(name, sync, server) {
                self.config().await?.server(server)?;
                return Err(error);
            }
        }
        Ok(())
    }

    async fn set_state(&self, key: &LocalKey, state: SyncState) -> Result<(), CliError> {
        let key = key.clone();
        self.change(move |content| {
            if let Some(sync) = content.sync_mut(&key) {
                sync.state = state;
            }
        })
        .await
    }

    /// Changes the registry on another thread, because a slow disk would stop the pings on this one.
    async fn change(
        &self,
        change: impl FnOnce(&mut registry::Content) + Send + 'static,
    ) -> Result<(), CliError> {
        let mut registry = Arc::clone(&self.registry).lock_owned().await;
        let changed = blocking(move || registry.change(change)).await;
        changed.map_err(|error| registry_unavailable(&error))
    }

    /// Checks that several servers answer now, before a command changes something on any of them. A server that
    /// only says that it still works, which it can do for ever, has failed after [`RESPONSE_LIMIT`].
    async fn check(&self, servers: impl IntoIterator<Item = &ServerName>) -> Vec<Answer<()>> {
        let check = async |primary: Arc<Primary>| self.servers.check(&primary).await;
        let checked = servers.into_iter().map(async |server| {
            let answer = self.ask_one(server, Caller::Command, &check);
            let answer = timeout(RESPONSE_LIMIT, answer).await;
            let answer = answer.unwrap_or_else(|_| {
                Err(not_responding(format!(
                    "the server was not ready within {} seconds",
                    RESPONSE_LIMIT.as_secs()
                )))
            });
            (server.clone(), answer)
        });
        join_all(checked).await
    }

    /// Asks several servers at the same time. A server that cannot be reached gives an error.
    async fn ask<T, Asked: Future<Output = Result<T, CliError>>>(
        &self,
        servers: impl IntoIterator<Item = &ServerName>,
        caller: Caller,
        ask: impl Fn(ServerName, Arc<Primary>) -> Asked,
    ) -> Vec<Answer<T>> {
        let ask = &ask;
        join_all(servers.into_iter().map(async |server| {
            let ask = |primary| ask(server.clone(), primary);
            (server.clone(), self.ask_one(server, caller, &ask).await)
        }))
        .await
    }

    /// Asks one server of a sync. If the data root was replaced, this asks again over a new
    /// connection.
    async fn ask_one<T, Asked: Future<Output = Result<T, CliError>>>(
        &self,
        server: &ServerName,
        caller: Caller,
        ask: &impl Fn(Arc<Primary>) -> Asked,
    ) -> Result<T, CliError> {
        match ask(self.primary(server, caller).await?).await {
            Err(error) if error.code == ROOT_REPLACED => {
                ask(self.primary(server, caller).await?).await
            }
            answer => answer,
        }
    }

    /// Returns the connection to a server of a sync.
    async fn primary(&self, server: &ServerName, caller: Caller) -> Result<Arc<Primary>, CliError> {
        let primary = self.servers.primary(server, caller).await;
        primary.map_err(|error| match &*error.code {
            SERVER_NOT_FOUND => missing_server(server),
            _ => error,
        })
    }
}

/// Runs work that can wait for a disk or a network drive.
pub(super) async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    let finished = spawn_blocking(work).await;
    finished.expect("the work does not panic")
}

/// Returns the error for a command that began with a sync whose name another sync has now.
fn replaced(name: &SyncName) -> CliError {
    CliError::new(
        "sync-not-found",
        3,
        format!("`{name}` has been deleted, and another sync has its name now"),
        "Nothing has been done with the new sync. `yonder sync list` shows it.".to_owned(),
    )
}

fn remote_path(root: &str, name: &SyncName) -> String {
    format!("{}/{name}", root.trim_end_matches('/'))
}

fn join<'a>(servers: impl IntoIterator<Item = &'a ServerName>) -> String {
    let names: Vec<_> = servers.into_iter().map(ServerName::as_str).collect();
    names.join(", ")
}

/// Makes one error of the errors of several servers, with the code and the hint of the first.
fn combine(errors: Vec<(ServerName, CliError)>) -> CliError {
    let messages: Vec<_> = errors
        .iter()
        .map(|(server, error)| format!("{server}: {}", error.message))
        .collect();
    let (_, first) = errors.into_iter().next().expect("there is an error");
    CliError {
        message: messages.join("\n"),
        ..first
    }
}

/// The error for a server that a sync uses. A name from the user gets the one of
/// [`Config::server`], because the user can just correct it.
fn missing_server(server: &ServerName) -> CliError {
    CliError {
        hint: Some(format!(
            "Syncs still use this name. {MISSING_SERVER_ADVICE}"
        )),
        ..ConfigError::ServerNotFound(server.clone()).into()
    }
}

fn refuse_other_server(name: &SyncName, sync: &Sync, server: &ServerName) -> Result<(), CliError> {
    if sync.servers.contains_key(server) {
        return Ok(());
    }
    let servers = join(sync.servers.keys());
    let message = format!("`{name}` is not on {server}. It is on {servers}");
    Err(CliError::usage(message))
}

fn not_created(name: &SyncName, sync: &Sync, server: &ServerName) -> CliError {
    let directory = &sync.directory;
    CliError::new(
        "sync-not-created",
        6,
        format!("{server} does not have the sync `{name}` or its directory"),
        format!(
            "Run `yonder sync create \"{directory}\" --name {name} {}` with the other \
             options that you used before. It creates the sync where it is missing, and \
             the next flush copies the files again.",
            creation_options(sync)
        ),
    )
}

/// Returns the options of `yonder sync create` for the servers of a sync.
fn server_options(sync: &Sync) -> String {
    let options = sync.servers.keys().map(|name| format!("--server {name}"));
    options.collect::<Vec<_>>().join(" ")
}

/// Returns the options with which `yonder sync create` keeps the servers of a sync and does not start to watch it.
fn creation_options(sync: &Sync) -> String {
    let option = match sync.state {
        SyncState::StartedWithoutWatching => " --no-watch",
        SyncState::Started | SyncState::Stopped => "",
    };
    server_options(sync) + option
}

fn deleted_with_directory(name: &SyncName, directory: &LocalDirectory) -> CliError {
    CliError::new(
        "sync-not-found",
        3,
        format!(
            "there is no sync called `{name}` any more. Its directory `{directory}` was deleted, so Yonder \
             deletes the sync on its servers too"
        ),
        "Nobody has to do anything. `yonder sync list` shows the servers that still have it."
            .to_owned(),
    )
}

fn local_root_missing(name: &SyncName, sync: &Sync) -> CliError {
    CliError::new(
        "local-root-missing",
        6,
        format!(
            "the directory `{}` of `{name}` is missing, or another directory has taken its place",
            sync.directory
        ),
        format!(
            "Put the original directory back. If you renamed it, run `yonder sync create <DIRECTORY> \
             --name {name} {}` with its new path, and add other servers only after that. If it is gone \
             for good, save the files that you need from the server, and then run `yonder sync delete \
             {name}`, which deletes them there.",
            creation_options(sync)
        ),
    )
}

pub(super) fn registry_unavailable(error: &std::io::Error) -> CliError {
    let message = format!("could not write the list of syncs: {error}");
    CliError::unexpected("state-unavailable", message)
}
