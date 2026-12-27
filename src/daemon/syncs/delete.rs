//! Deleting a sync.

use super::{Syncs, create::failure, remote_path};
use crate::{
    config::{Config, Server, ServerName},
    daemon::registry::SyncState,
    error::CliError,
    ipc::sync::{Deletion, RemoteDirectory},
    protocol::message::SyncKey,
    sync::name::SyncName,
};

impl Syncs {
    /// Deletes a sync on its servers, and then from the registry. An interrupted deletion leaves the
    /// sync in the registry, so that the command can be repeated.
    pub(super) async fn delete(
        &self,
        name: SyncName,
        skips_unreachable: bool,
        is_confirmed: bool,
    ) -> Result<Deletion, CliError> {
        let _turn = self.turn(&name).await;
        let sync = self.sync(&name).await?;
        let config = self.config()?;
        if !is_confirmed {
            return Err(unconfirmed(&config, &name, &sync.servers));
        }

        let reached = self.check(&config, &sync.servers).await;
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

        self.set_state(&name, SyncState::Deleting).await?;
        let key = SyncKey {
            name: name.clone(),
            id: sync.id,
        };
        let reachable = reachable.iter().map(|(server, _)| server);
        let deleted = self.delete_on(&config, reachable, &key).await?;
        self.forget(&name).await?;
        Ok(Deletion { deleted, skipped })
    }

    pub(super) async fn delete_orphan(
        &self,
        name: SyncName,
        server: ServerName,
        is_confirmed: bool,
    ) -> Result<Deletion, CliError> {
        let _turn = self.turn(&name).await;
        let config = self.config()?;
        config.server(&server)?;
        let syncs = self
            .ask_one(&config, &server, &async |primary| {
                primary.list_syncs().await
            })
            .await?;
        let registry = self.registry.lock().await;
        let is_ours = |key: &SyncKey| registry.syncs().values().any(|sync| sync.id == key.id);
        let mut orphans = syncs.into_iter().map(|sync| sync.key);
        let orphan = orphans.find(|key| key.name == name && !is_ours(key));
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
        let deleted = self.delete_on(&config, [&server], &key).await?;
        Ok(Deletion {
            deleted,
            skipped: Vec::new(),
        })
    }

    async fn delete_on(
        &self,
        config: &Config,
        servers: impl IntoIterator<Item = &ServerName>,
        key: &SyncKey,
    ) -> Result<Vec<RemoteDirectory>, CliError> {
        let answers = self
            .ask(config, servers, async |primary| {
                let had_directory = primary.delete_sync(key.clone()).await?;
                Ok(had_directory.then(|| remote_path(&primary.root, &key.name)))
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
        match failure(answers) {
            None => Ok(deleted),
            Some(mut error) => {
                error.message = format!(
                    "{}\nThe deletion is not complete until the same command succeeds",
                    error.message
                );
                Err(error)
            }
        }
    }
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
