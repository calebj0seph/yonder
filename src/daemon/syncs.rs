//! Managing syncs in the daemon for commands and watches.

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
    servers::{Caller, Dials, Servers},
    watcher::StartWatcher,
};
use crate::{
    config::{Config, ServerName},
    error::{CliError, SERVER_NOT_FOUND},
    ipc::sync::{Started, Stopped, SyncRequest, UnavailableServer},
    protocol::message::{RecordState, ServerSync},
    sync::{blocks::recent::RecentLists, id::Id, name::SyncName},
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

/// State and coordination for this client's syncs and the servers that hold their copies.
pub struct Syncs {
    /// Directories holding Yonder's own files, which no sync may overlap.
    own_directories: Vec<PathBuf>,

    /// Directory holding a [cache](crate::sync::scan) for each sync.
    caches: PathBuf,

    pub(super) registry: Arc<tokio::sync::Mutex<Registry>>,
    pub(super) servers: Arc<Servers>,
    turns: Turns,
    start_watcher: Arc<StartWatcher>,
    watches: Mutex<BTreeMap<Id, watch::Tasks>>,

    /// Background deletion tasks that run without a command awaiting them directly.
    deletions: Mutex<JoinSet<()>>,

    attempts: Attempts,

    /// Local directory of the last sync with each name, if that sync was deleted because its local directory
    /// was deleted.
    deleted_directories: Mutex<BTreeMap<SyncName, LocalDirectory>>,

    /// How long a watched sync goes without a comparison. See [`watch::CHECK_INTERVAL`].
    check_interval: Duration,

    /// Lets one automatic flush at a time scan a directory.
    automatic_scans: Semaphore,

    pub(super) recent_lists: RecentLists,

    /// Active `yonder exec` commands and waiting flushes, notified when a sync is stopped or deleted.
    commands: Commands,
}

/// The result of asking one server.
type Answer<T> = (ServerName, Result<T, CliError>);

impl Syncs {
    pub fn new(
        registry: Registry,
        config: PathBuf,
        caches: PathBuf,
        dials: Dials,
        start_watcher: StartWatcher,
        check_interval: Duration,
    ) -> Self {
        let servers = Servers::new(registry, config.clone(), dials);

        Self {
            // Both `config` and `caches` sit inside their own Yonder directory, so taking their parents
            // reserves those directories.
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
            recent_lists: RecentLists::default(),
            commands: Commands::default(),
        }
    }

    /// Runs a command's request and returns the `Result` as JSON.
    pub async fn answer(self: &Arc<Self>, request: SyncRequest) -> String {
        let answer = match request {
            SyncRequest::Create(new) => json!(self.create(new).await),

            SyncRequest::List => json!(self.list().await),

            SyncRequest::Status { name } => {
                // The status report can name every file, so serialising it on the async runtime would
                // stall connection pings.
                let status = self.status(name).await;
                return blocking(move || json!(status).to_string()).await;
            }

            SyncRequest::Flush {
                syncs,
                servers,
                time_limit,
            } => {
                let report = self.flush(syncs, servers, time_limit).await;
                return blocking(move || json!(report).to_string()).await;
            }

            SyncRequest::Verify { name, servers } => {
                let verification = self.verify(&name, servers).await;
                return blocking(move || json!(verification).to_string()).await;
            }

            SyncRequest::Stop { name } => json!(self.stop(&name).await),
            SyncRequest::Start {
                name,
                is_watched,
                keeps_remote,
            } => json!(self.start(&name, is_watched, keeps_remote).await),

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

        answer.to_string()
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

    /// Waits until each server has replied to every change request it received, up to `deadline`. Returns the
    /// servers that can still change files afterwards.
    async fn unfinished_servers(
        &self,
        name: &SyncName,
        sync: &Sync,
        deadline: Instant,
    ) -> Vec<ServerName> {
        let unfinished = sync.servers.keys().map(async |server| {
            let copy = sync.copy(name, server);
            let is_finished = self.servers.finish_changes(server, &copy, deadline).await;
            (!is_finished).then(|| server.clone())
        });
        join_all(unfinished).await.into_iter().flatten().collect()
    }

    async fn start(
        self: &Arc<Self>,
        name: &SyncName,
        is_watched: bool,
        keeps_remote: Option<bool>,
    ) -> Result<Started, CliError> {
        let deadline = Instant::now() + INTERRUPTION_LIMIT;
        let key = self.find(name).await?;
        self.config().await?;

        let turn = self.turn(&key.id).await;
        let sync = self.sync(&key).await?;
        let state = SyncState::started(is_watched);
        let directory = sync.directory.clone();
        if !blocking(move || directory.is_in_place()).await {
            let wanted = Sync {
                state,
                keeps_remote: sync.keeps_remote || keeps_remote == Some(true),
                ..sync
            };
            return Err(self.root_missing(name, &wanted));
        }

        self.set_state(&key, state).await?;
        if let Some(keeps_remote) = keeps_remote {
            self.set_keeps_remote(&key, keeps_remote).await?;
        }
        self.update_watch(&key).await;
        let watching = self.watching(&key.id).await;

        if !is_watched {
            return Ok(Started {
                watching,
                unavailable_servers: Vec::new(),
                unfinished_servers: self.unfinished_servers(name, &sync, deadline).await,
            });
        }

        // Release the turn so automatic flushes can continue on the servers that respond.
        drop(turn);

        // The daemon only connects automatically to servers that a command has tried to reach.
        let checked = self.check(sync.servers.keys()).await;
        let unavailable = checked.into_iter().filter_map(|(server, answer)| {
            Some(UnavailableServer {
                server,
                error: answer.err()?,
            })
        });

        // The user may have deleted the local directory while we checked the servers.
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
                    "`{name}` is on {}. Choose a server with `--server`",
                    join(sync.servers.keys())
                );
                return Err(CliError::usage(message));
            }
        };

        // Verify the server holds our copy, because something else can have this name if the server refused
        // the sync.
        let created = ServerSync {
            key: sync.copy(name, &server),
            state: RecordState::Created,
        };
        let find_path = async |primary: Arc<Primary>| {
            let is_created = primary.list_syncs().await?.contains(&created);
            Ok(is_created.then(|| remote_path(&primary.root, name)))
        };

        if let Some(path) = self.ask_one(&server, Caller::Command, &find_path).await? {
            return Ok(path);
        }

        Err(not_created(name, &sync, &server))
    }

    /// Applies configuration changes immediately instead of waiting for the next command, and allows
    /// reconnecting to `server` after an earlier failure. Returns the syncs that use `server`.
    async fn server_changed(&self, server: &ServerName) -> Result<Vec<SyncName>, CliError> {
        self.servers.forget_failure(server).await?;

        let registry = self.registry.lock().await;
        let users = registry
            .syncs()
            .iter()
            .filter(|(_, sync)| sync.servers.contains_key(server))
            .map(|(name, _)| name.clone())
            .collect();
        Ok(users)
    }

    /// Waits for an exclusive turn on the sync, blocking flushes and other turn-taking commands.
    async fn turn(&self, sync: &Id) -> LoneTurn {
        self.turns.of(sync).alone().await
    }

    /// Holds an exclusive turn on the sync until the returned guard is dropped.
    #[cfg(test)]
    pub(super) async fn lone_turn(&self, name: &SyncName) -> impl Sized + use<> {
        let key = self.find(name).await.unwrap();
        self.turn(&key.id).await
    }

    async fn config(&self) -> Result<Config, CliError> {
        self.servers.config().await
    }

    /// Resolves `name` to a [`LocalKey`]. Call this once before waiting on anything and use the returned key
    /// afterwards, because another sync can take the same name later.
    async fn find(&self, name: &SyncName) -> Result<LocalKey, CliError> {
        let registry = self.registry.lock().await;
        let sync = registry
            .syncs()
            .get(name)
            .ok_or_else(|| self.not_found(name, &registry))?;
        Ok(sync.key(name))
    }

    /// Looks up a sync for a command. If its local directory was deleted, returns the same error whether or
    /// not the daemon has recorded the deletion yet.
    async fn sync(&self, key: &LocalKey) -> Result<Sync, CliError> {
        // Check deletion before reading the registry, because deletion removes the sync from the registry
        // before forgetting its watched directory.
        let is_deleted = self.is_directory_deleted(&key.id).await;
        let sync = self.registered(key).await?;
        if !is_deleted {
            return Ok(sync);
        }

        // The watcher may have missed the deletion.
        self.turns.of(&key.id).changes.report_missing_root();
        let mut error = deleted_with_directory(&key.name, &sync.directory);
        self.add_last_errors(&mut error, &sync.servers);
        Err(error)
    }

    /// Looks up a sync in the registry regardless of the state of its local directory.
    async fn registered(&self, key: &LocalKey) -> Result<Sync, CliError> {
        let registry = self.registry.lock().await;
        match registry.sync(key) {
            Some(sync) => Ok(sync.clone()),
            None if registry.syncs().contains_key(&key.name) => Err(replaced(&key.name)),
            None => Err(self.not_found(&key.name, &registry)),
        }
    }

    /// Returns the error for a sync whose local directory is no longer in place.
    fn root_missing(&self, name: &SyncName, sync: &Sync) -> CliError {
        if !sync.keeps_remote && self.turns.of(&sync.id).root.is_deleted() {
            return deleted_with_directory(name, &sync.directory);
        }

        local_root_missing(name, sync)
    }

    /// Rejects servers named by the user that the sync does not have. If the configuration does not have such
    /// a server either, the error says that instead.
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

    async fn set_keeps_remote(&self, key: &LocalKey, keeps_remote: bool) -> Result<(), CliError> {
        let key = key.clone();
        self.change(move |content| {
            if let Some(sync) = content.sync_mut(&key) {
                sync.keeps_remote = keeps_remote;
            }
        })
        .await
    }

    /// Updates the registry on a blocking thread so slow disk I/O does not stall connection pings.
    async fn change(
        &self,
        change: impl FnOnce(&mut registry::Content) + Send + 'static,
    ) -> Result<(), CliError> {
        // A scan waits for the registry on such a thread, and the system can refuse a second one. So this
        // waits for the registry only when it has a thread.
        let registry = Arc::clone(&self.registry);
        blocking(move || registry.blocking_lock().change(change))
            .await
            .map_err(|error| registry_unavailable(&error))
    }

    /// Checks that each server responds now, before a command changes anything on any of them. Times out
    /// after [`RESPONSE_LIMIT`] even if a server keeps reporting that it is still working.
    async fn check(&self, servers: impl IntoIterator<Item = &ServerName>) -> Vec<Answer<()>> {
        let check = async |primary: Arc<Primary>| self.servers.check(&primary).await;

        let checks = servers.into_iter().map(async |server| {
            let asked = self.ask_one(server, Caller::Command, &check);
            let answer = timeout(RESPONSE_LIMIT, asked).await.unwrap_or_else(|_| {
                Err(not_responding(format!(
                    "the server was not ready within {} seconds",
                    RESPONSE_LIMIT.as_secs()
                )))
            });
            (server.clone(), answer)
        });

        join_all(checks).await
    }

    /// Runs `ask` against `servers` concurrently, returning an error for each server that cannot be reached.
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

    /// Runs `ask` against one server, retrying once over a new connection if the server's data root was
    /// replaced.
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

    /// Returns the primary connection to a sync's server.
    async fn primary(&self, server: &ServerName, caller: Caller) -> Result<Arc<Primary>, CliError> {
        self.servers
            .primary(server, caller)
            .await
            .map_err(|error| match &*error.code {
                SERVER_NOT_FOUND => missing_server(server),
                _ => error,
            })
    }
}

/// Runs blocking work that can wait for a disk or a network drive.
pub(super) async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    spawn_blocking(work).await.expect("the work does not panic")
}

/// Returns the error when another sync has taken `name` since the command started.
fn replaced(name: &SyncName) -> CliError {
    CliError::new(
        "sync-not-found",
        3,
        format!("`{name}` was deleted and replaced by another sync with the same name"),
        "Nothing was done to the new sync. Run `yonder sync list` to see the current syncs."
            .to_owned(),
    )
}

fn remote_path(root: &str, name: &SyncName) -> String {
    format!("{}/{name}", root.trim_end_matches('/'))
}

fn join<'a>(servers: impl IntoIterator<Item = &'a ServerName>) -> String {
    let names: Vec<_> = servers.into_iter().map(ServerName::as_str).collect();
    names.join(", ")
}

/// Combines errors from several servers into one error, using the code and hint of the first.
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

/// Returns the missing-server error for a server already referenced by a sync. Server names passed by the
/// user get the error from [`Config::server`] instead, because the user can correct the argument.
fn missing_server(server: &ServerName) -> CliError {
    CliError::new(
        SERVER_NOT_FOUND,
        3,
        format!("there is no server called `{server}`, but a sync still uses it"),
        format!(
            "Add the server again under this name. If it is gone, run `yonder sync delete <NAME> \
             --server {server} --skip-unreachable` instead (leave out `--server` if the sync has \
             no other server)."
        ),
    )
}

fn refuse_other_server(name: &SyncName, sync: &Sync, server: &ServerName) -> Result<(), CliError> {
    if sync.servers.contains_key(server) {
        return Ok(());
    }

    let servers = join(sync.servers.keys());
    let message = format!("`{name}` is not on {server}. Its servers are {servers}");
    Err(CliError::usage(message))
}

fn not_created(name: &SyncName, sync: &Sync, server: &ServerName) -> CliError {
    let directory = &sync.directory;
    CliError::new(
        "sync-not-created",
        6,
        format!("{server} does not have the sync `{name}` or its directory"),
        format!(
            "Run `yonder sync create \"{directory}\" --name {name} {}` with the other options \
             that you used before to create it there again.",
            creation_options(sync)
        ),
    )
}

/// Formats the `--server` flags for `yonder sync create` from a sync's servers.
fn server_options(sync: &Sync) -> String {
    let options: Vec<_> = sync
        .servers
        .keys()
        .map(|name| format!("--server {name}"))
        .collect();
    options.join(" ")
}

/// Returns the options that make `yonder sync create` keep the sync's servers, with `--no-watch` if the sync
/// runs without watching, and `--keep-remote` if the sync has it.
fn creation_options(sync: &Sync) -> String {
    let option = match sync.state {
        SyncState::StartedWithoutWatching => " --no-watch",
        SyncState::Started | SyncState::Stopped => "",
    };
    let keep_remote = if sync.keeps_remote {
        " --keep-remote"
    } else {
        ""
    };
    server_options(sync) + option + keep_remote
}

fn deleted_with_directory(name: &SyncName, directory: &LocalDirectory) -> CliError {
    CliError::new(
        "sync-not-found",
        3,
        format!(
            "`{name}` no longer exists, because its local directory `{directory}` was deleted. \
             Yonder deletes its remote copies too"
        ),
        "Run `yonder sync list` to see which servers still have a remote copy.".to_owned(),
    )
}

fn local_root_missing(name: &SyncName, sync: &Sync) -> CliError {
    CliError::new(
        "local-root-missing",
        6,
        format!(
            "the directory `{}` for `{name}` is missing, or another directory has taken its place",
            sync.directory
        ),
        format!(
            "If you renamed it, run `yonder sync create <DIRECTORY> --name {name} {}` with the new \
             path. If you deleted it, save any files you need from the servers, then run `yonder sync \
             delete {name}`.",
            creation_options(sync)
        ),
    )
}

pub(super) fn registry_unavailable(error: &std::io::Error) -> CliError {
    let message = format!("could not write the list of syncs: {error}");
    CliError::unexpected("state-unavailable", message)
}
