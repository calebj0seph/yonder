//! What the daemon does for the `yonder sync` commands.

use std::{collections::BTreeSet, path::PathBuf, sync::Arc};

use futures_util::future::join_all;
use serde_json::json;
use tokio::{sync::OwnedRwLockWriteGuard, task::spawn_blocking};

use super::{
    primary::{Primary, ROOT_REPLACED},
    registry::{self, Registry, Sync, SyncState},
    servers::{Dial, Servers},
};
use crate::{
    config::{Config, ConfigError, ServerName},
    error::{CliError, MISSING_SERVER_ADVICE},
    ipc::{flush::FlushReport, sync::SyncRequest},
    protocol::message::{RecordState, ServerSync, SyncKey},
    sync::name::SyncName,
};
use turns::Turns;

mod create;
mod delete;
mod flush;
mod report;
mod scan;
mod status;
#[cfg(test)]
mod tests;
mod turns;
mod verify;

/// The syncs of this client and the servers that have them.
pub struct Syncs {
    /// We read the file for each command, so an edit applies to the next command.
    config: PathBuf,
    /// The directory with a [cache](crate::sync::scan) for each sync.
    caches: PathBuf,
    registry: Arc<tokio::sync::Mutex<Registry>>,
    servers: Servers,
    turns: Turns,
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
    pub fn new(registry: Registry, config: PathBuf, caches: PathBuf, dial: Dial) -> Self {
        Self {
            config,
            caches,
            servers: Servers::new(registry.client().clone(), dial),
            registry: Arc::new(tokio::sync::Mutex::new(registry)),
            turns: Turns::default(),
        }
    }

    pub async fn answer(self: &Arc<Self>, request: SyncRequest) -> Response {
        let answer = match request {
            SyncRequest::Create {
                name,
                directory,
                servers,
            } => json!(self.create(name, directory, servers).await),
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
            SyncRequest::Start { name } => json!(self.start(&name).await),
            SyncRequest::Delete {
                name,
                skips_unreachable,
                is_confirmed,
            } => json!(self.delete(name, skips_unreachable, is_confirmed).await),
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

    async fn stop(&self, name: &SyncName) -> Result<(), CliError> {
        let _turn = self.turn(name).await;
        let sync = self.sync(name).await?;
        refuse_while_deleting(name, &sync)?;
        self.set_state(name, SyncState::Stopped).await
    }

    async fn start(&self, name: &SyncName) -> Result<(), CliError> {
        let _turn = self.turn(name).await;
        let sync = self.sync(name).await?;
        refuse_while_deleting(name, &sync)?;
        let directory = sync.directory.clone();
        if !blocking(move || directory.is_in_place()).await {
            return Err(local_root_missing(name, &sync));
        }
        self.set_state(name, SyncState::Started).await
    }

    async fn path(&self, name: &SyncName, server: Option<ServerName>) -> Result<String, CliError> {
        let sync = self.sync(name).await?;
        refuse_while_deleting(name, &sync)?;
        let server = match server {
            Some(server) => {
                refuse_other_server(name, &sync, &server)?;
                server
            }
            None if sync.servers.len() == 1 => sync.servers.iter().next().cloned().unwrap(),
            None => {
                let message = format!(
                    "`{name}` is on {}. Choose one with `--server`",
                    join(&sync.servers)
                );
                return Err(CliError::usage(message));
            }
        };
        let key = SyncKey {
            name: name.clone(),
            id: sync.id.clone(),
        };
        // Something else can have the name on a server that refused the sync.
        let created = ServerSync {
            key,
            state: RecordState::Created,
        };
        let find_path = async |primary: Arc<Primary>| {
            let is_created = primary.list_syncs().await?.contains(&created);
            Ok(is_created.then(|| remote_path(&primary.root, name)))
        };
        let config = self.config()?;
        if let Some(path) = self.ask_one(&config, &server, &find_path).await? {
            return Ok(path);
        }
        Err(not_created(name, &sync, &server))
    }

    /// Applies the configuration at once and not at the next command, and allows a new connection to
    /// a server that failed before. Returns the syncs that use the server.
    async fn server_changed(&self, server: &ServerName) -> Result<Vec<SyncName>, CliError> {
        self.config()?;
        self.servers.forget_failure(server).await;
        let registry = self.registry.lock().await;
        let syncs = registry.syncs().iter();
        let users = syncs.filter(|(_, sync)| sync.servers.contains(server));
        Ok(users.map(|(name, _)| name.clone()).collect())
    }

    /// Waits until no other command works on the sync.
    async fn turn(&self, name: &SyncName) -> OwnedRwLockWriteGuard<()> {
        self.turns.of(name).alone().await
    }

    fn config(&self) -> Result<Config, CliError> {
        let config = Config::load(&self.config)?;
        self.servers.keep_only(&config);
        Ok(config)
    }

    async fn sync(&self, name: &SyncName) -> Result<Sync, CliError> {
        let registry = self.registry.lock().await;
        registry.syncs().get(name).cloned().ok_or_else(|| {
            CliError::new(
                "sync-not-found",
                3,
                format!("there is no sync called `{name}`"),
                "Run `yonder sync list` to see the names.".to_owned(),
            )
        })
    }

    async fn set_state(&self, name: &SyncName, state: SyncState) -> Result<(), CliError> {
        let name = name.clone();
        self.change(move |syncs| {
            if let Some(sync) = syncs.get_mut(&name) {
                sync.state = state;
            }
        })
        .await
    }

    /// Changes the registry on another thread, because a slow disk would stop the pings on this one.
    async fn change(
        &self,
        change: impl FnOnce(&mut registry::Syncs) + Send + 'static,
    ) -> Result<(), CliError> {
        let mut registry = Arc::clone(&self.registry).lock_owned().await;
        let changed = blocking(move || registry.change(change)).await;
        changed.map_err(|error| registry_unavailable(&error))
    }

    /// Checks that several servers answer now, before a command changes something on any of them.
    async fn check(&self, config: &Config, servers: &BTreeSet<ServerName>) -> Vec<Answer<()>> {
        self.ask(config, servers, async |primary| {
            self.servers.check(&primary).await
        })
        .await
    }

    /// Asks several servers at the same time. A server that cannot be reached gives an error.
    async fn ask<T, Asked: Future<Output = Result<T, CliError>>>(
        &self,
        config: &Config,
        servers: impl IntoIterator<Item = &ServerName>,
        ask: impl Fn(Arc<Primary>) -> Asked,
    ) -> Vec<Answer<T>> {
        let ask = &ask;
        join_all(
            servers
                .into_iter()
                .map(async |server| (server.clone(), self.ask_one(config, server, ask).await)),
        )
        .await
    }

    /// Asks one server of a sync. If the data root was replaced, this asks again over a new
    /// connection.
    async fn ask_one<T, Asked: Future<Output = Result<T, CliError>>>(
        &self,
        config: &Config,
        server: &ServerName,
        ask: &impl Fn(Arc<Primary>) -> Asked,
    ) -> Result<T, CliError> {
        match ask(self.primary(config, server).await?).await {
            Err(error) if error.code == ROOT_REPLACED => {
                ask(self.primary(config, server).await?).await
            }
            answer => answer,
        }
    }

    /// Returns the connection to a server of a sync.
    async fn primary(
        &self,
        config: &Config,
        server: &ServerName,
    ) -> Result<Arc<Primary>, CliError> {
        if !config.servers.contains_key(server) {
            return Err(missing_server(server));
        }
        self.servers.primary(config, server).await
    }
}

/// Runs work that can wait for a disk or a network drive.
async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    let finished = spawn_blocking(work).await;
    finished.expect("the work does not panic")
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

fn refuse_while_deleting(name: &SyncName, sync: &Sync) -> Result<(), CliError> {
    if sync.state == SyncState::Deleting {
        return Err(being_deleted(name));
    }
    Ok(())
}

fn refuse_other_server(name: &SyncName, sync: &Sync, server: &ServerName) -> Result<(), CliError> {
    if sync.servers.contains(server) {
        return Ok(());
    }
    let servers = join(&sync.servers);
    let message = format!("`{name}` is not on {server}. It is on {servers}");
    Err(CliError::usage(message))
}

fn not_created(name: &SyncName, sync: &Sync, server: &ServerName) -> CliError {
    let servers = sync
        .servers
        .iter()
        .map(|server| format!(" --server {server}"));
    let directory = sync.directory.display_path();
    CliError::new(
        "sync-not-created",
        6,
        format!("{server} does not have the sync `{name}` or its directory"),
        format!(
            "Run `yonder sync create \"{directory}\" --name {name}{}`. It creates the sync where it is \
             missing, or says why it cannot. The next flush copies the files again.",
            servers.collect::<String>()
        ),
    )
}

fn being_deleted(name: &SyncName) -> CliError {
    CliError::new(
        "sync-being-deleted",
        2,
        format!("the deletion of `{name}` was interrupted"),
        format!("`yonder sync delete {name}` shows what is left to delete, and how to finish it."),
    )
}

fn local_root_missing(name: &SyncName, sync: &Sync) -> CliError {
    CliError::new(
        "local-root-missing",
        6,
        format!(
            "the directory `{}` of `{name}` is missing, or another directory has taken its place",
            sync.directory.display_path()
        ),
        format!(
            "Put the original directory back. If it is gone for good, first save the files that you \
             need from the server, because deleting the sync deletes them there. `yonder sync delete \
             {name}` shows what it would delete."
        ),
    )
}

fn registry_unavailable(error: &std::io::Error) -> CliError {
    let message = format!("could not write the list of syncs: {error}");
    CliError::unexpected("state-unavailable", message)
}
