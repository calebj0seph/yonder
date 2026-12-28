//! Deleting a sync.

use std::sync::Arc;

use super::{Syncs, create::failure, remote_path};
use crate::{
    config::{Config, Server, ServerName},
    daemon::{primary::Primary, registry::SyncState, servers::Caller},
    error::CliError,
    ipc::sync::{Deletion, RemoteDirectory},
    protocol::message::SyncKey,
    sync::name::SyncName,
};

impl Syncs {
    /// Deletes a sync on its servers, and then from the registry. An interrupted deletion leaves the
    /// sync in the registry, so that the command can be repeated.
    pub(super) async fn delete(
        self: &Arc<Self>,
        name: SyncName,
        skips_unreachable: bool,
        is_confirmed: bool,
    ) -> Result<Deletion, CliError> {
        let key = self.find(&name).await?;
        let _turn = self.turn(&key.id).await;
        let sync = self.sync(&key).await?;
        let config = self.config()?;
        if !is_confirmed {
            return Err(unconfirmed(&config, &name, &sync.servers));
        }

        let reached = self.check(&sync.servers).await;
        let (reachable, unreachable): (Vec<_>, Vec<_>) =
            reached.into_iter().partition(|(_, answer)| answer.is_ok());
        let skipped = unreachable
            .iter()
            .map(|(server, _)| server.clone())
            .collect();
        if !skips_unreachable && let Some(mut error) = failure(unreachable) {
            error.message = format!("{}\nNothing has been deleted", error.message);
            // The hint for a server that is not in the configuration says this already.
            if error.code != "server-not-found" {
                error.hint = Some(format!(
                    "{} If the server is gone for good, add `--skip-unreachable`.",
                    error.hint.unwrap_or_default()
                ));
            }
            return Err(error);
        }

        self.set_state(&key, SyncState::Deleting).await?;
        self.update_watch(&key).await;
        let reachable = reachable.iter().map(|(server, _)| server);
        let deleted = self.delete_on(reachable, &key).await?;
        self.forget(&key).await?;
        Ok(Deletion { deleted, skipped })
    }

    pub(super) async fn delete_orphan(
        &self,
        name: SyncName,
        server: ServerName,
        is_confirmed: bool,
    ) -> Result<Deletion, CliError> {
        // This needs no turn, because no sync can get the ID of an orphan.
        let config = self.config()?;
        config.server(&server)?;
        // Everything goes over one connection, because the name of the server can lead to another machine later.
        let delete = async |primary: Arc<Primary>| {
            let syncs = primary.list_syncs().await?;
            let registry = self.registry.lock().await;
            let is_ours = |key: &SyncKey| registry.syncs().values().any(|sync| sync.id == key.id);
            let mut keys = syncs.into_iter().map(|sync| sync.key);
            let orphan = keys.find(|key| key.name == name && !is_ours(key));
            drop(registry);
            let Some(key) = orphan else {
                return Err(CliError::new(
                    "sync-not-found",
                    3,
                    format!("there is no orphan called `{name}` on {server}"),
                    "Run `yonder sync list` to see the orphans.".to_owned(),
                ));
            };
            if !is_confirmed {
                return Err(unconfirmed(&config, &name, [&server]));
            }
            delete_through(&primary, &key).await.map_err(incomplete)
        };
        let path = self.ask_one(&server, Caller::Command, &delete).await?;
        Ok(Deletion {
            deleted: Vec::from_iter(path.map(|path| RemoteDirectory { server, path })),
            skipped: Vec::new(),
        })
    }

    /// Deletes a sync on servers. Each server waits until the programs in its directory have ended, so this
    /// tells them to.
    async fn delete_on(
        &self,
        servers: impl IntoIterator<Item = &ServerName>,
        key: &SyncKey,
    ) -> Result<Vec<RemoteDirectory>, CliError> {
        self.commands.end(&key.id);
        let answers = self
            .ask(servers, Caller::Command, async |primary| {
                delete_through(&primary, key).await
            })
            .await;
        let deleted = answers
            .iter()
            .filter_map(|(server, answer)| {
                Some(RemoteDirectory {
                    server: server.clone(),
                    path: answer.as_ref().ok()?.clone()?,
                })
            })
            .collect();
        failure(answers).map_or(Ok(deleted), |error| Err(incomplete(error)))
    }
}

/// Asks a server for a deletion. Returns the directory that this deleted, if the server had it.
async fn delete_through(primary: &Primary, key: &SyncKey) -> Result<Option<String>, CliError> {
    let had_directory = primary.delete_sync(key.clone()).await?;
    Ok(had_directory.then(|| remote_path(&primary.root, &key.name)))
}

fn incomplete(mut error: CliError) -> CliError {
    error.message = format!(
        "{}\nThe deletion is not complete until the same command succeeds",
        error.message
    );
    error
}

/// Says what a deletion would remove.
fn unconfirmed<'a>(
    config: &Config,
    name: &SyncName,
    servers: impl IntoIterator<Item = &'a ServerName>,
) -> CliError {
    let directories: Vec<_> = servers
        .into_iter()
        .map(|server| match config.server(server) {
            Ok(Server { root, .. }) => {
                format!("  {server}: {}/{name}", root.as_str().trim_end_matches('/'))
            }
            Err(error) => format!("  {server}: {error}"),
        })
        .collect();
    CliError::new(
        "confirmation-required",
        2,
        format!(
            "this deletes these directories, with every file in them:\n{}\nNothing has been deleted",
            directories.join("\n")
        ),
        "Run the same command with `--yes` to delete them. The directory on this machine stays."
            .to_owned(),
    )
}
