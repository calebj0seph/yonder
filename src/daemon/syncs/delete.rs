//! Deleting a sync, either for a command or after its local directory is deleted.

use std::{collections::BTreeSet, fs, path::Path, sync::Arc};

use tokio::time::sleep;
use tracing::{info, warn};

use super::{
    Syncs, blocking, combine, create::failure, join, missing_server, owed::Settled, remote_path,
    watch::next_retry,
};
use crate::{
    config::{Config, Server, ServerName},
    daemon::{
        local::LocalDirectory,
        primary::Primary,
        registry::{LocalKey, OwedDeletion, Sync, SyncState},
        servers::Caller,
    },
    error::{CliError, SERVER_NOT_FOUND, UNAVAILABLE},
    ipc::sync::{Deletion, RemoteDirectory},
    protocol::message::SyncKey,
    sync::{id::Id, name::SyncName},
    transport::escape_controls,
};

impl Syncs {
    /// Deletes a sync on `servers` while keeping it on the rest, or deletes it everywhere if `servers` is
    /// empty. If a server fails after the initial check, the daemon retries that deletion automatically.
    ///
    /// A server can take arbitrarily long to reply, even deliberately, so other commands do not wait for
    /// pending deletions. The exception is creating a new copy with the same name on that server, which
    /// waits for the older deletion while other commands for the new sync wait for creation.
    pub(super) async fn delete_on(
        self: &Arc<Self>,
        name: SyncName,
        servers: BTreeSet<ServerName>,
        skips_unreachable: bool,
        is_confirmed: bool,
    ) -> Result<Deletion, CliError> {
        let key = self.find(&name).await?;
        let sync = self.sync(&key).await?;
        self.refuse_other_servers(&name, &sync, &servers).await?;

        if servers.len() == sync.servers.len() {
            return Err(CliError::usage(format!(
                "`{name}` has no other servers. To delete the whole sync, run `yonder sync delete {name}`"
            )));
        }

        let is_removal = !servers.is_empty();
        let all_servers: BTreeSet<_> = sync.servers.keys().cloned().collect();
        let chosen = if is_removal { &servers } else { &all_servers };
        let config = self.servers.existing_config().await?;
        let remaining: Vec<_> = all_servers.difference(chosen).cloned().collect();

        if !is_confirmed {
            return Err(if is_removal {
                unconfirmed_removal(&config, &name, chosen, &remaining, skips_unreachable)
            } else {
                unconfirmed(&config, &name, chosen)
            });
        }

        let mut answers = self.check(chosen).await;
        for (server, answer) in &mut answers {
            // The server may have been re-added to the configuration after we read `config` above.
            if !config.servers.contains_key(server) {
                *answer = Err(missing_server(server));
            }
        }

        // Another sync may have taken `name` while `check` ran, and the error hint below would delete it.
        self.sync(&key).await?;

        let unreachable: Vec<_> = answers
            .into_iter()
            .filter(|(_, answer)| answer.is_err())
            .collect();
        let skipped: Vec<_> = unreachable
            .iter()
            .map(|(server, _)| server.clone())
            .collect();

        if !skips_unreachable && let Some(error) = failure(unreachable) {
            return Err(nothing_deleted(error));
        }

        let turn = self.turn(&key.id).await;
        if self.sync(&key).await?.servers != sync.servers {
            return Err(CliError::usage(format!(
                "the servers for `{name}` changed while this command was running, so nothing was \
                 deleted. Run the command again"
            )));
        }

        // When removing servers, configured skipped servers still owe a deletion once reachable again. When
        // deleting the whole sync, skipped servers keep their copies as orphans.
        let may_owe = chosen
            .iter()
            .filter(|server| is_removal || !skipped.contains(server));
        let owed = owed_by(&config, &name, &sync, may_owe);
        let owing: Vec<_> = owed
            .iter()
            .map(|owed| &owed.server)
            .filter(|server| skipped.contains(server))
            .cloned()
            .collect();

        // Another command can finish a deletion as soon as it is stored, and this command still needs the
        // result.
        let deletion = self.prepare_deletion(&owed);
        self.forget(&key, chosen, owed).await?;
        let attempts = self.start_deletion(deletion);
        drop(turn);

        if is_removal && sync.state == SyncState::Started {
            // The daemon only connects automatically after a command has tried the server, and this
            // command counts for all remaining servers of the sync.
            let (syncs, remaining) = (Arc::clone(self), remaining.clone());
            tokio::spawn(async move { syncs.check(&remaining).await });
        }

        let mut deleted = Vec::new();
        let mut missing = Vec::new();
        let mut failed = Vec::new();
        for (server, attempt) in attempts {
            if skipped.contains(&server) {
                continue;
            }

            match attempt.await.expect("the daemon keeps the task") {
                Ok(Settled::Deleted(Some(path))) => deleted.push(RemoteDirectory { server, path }),
                Ok(Settled::Deleted(None)) => missing.push(server),
                Ok(Settled::NotOwed) => {
                    let error = configuration_changed(&name, &server);
                    failed.push((server, error));
                }
                Err(error) => failed.push((server, error)),
            }
        }

        if !failed.is_empty() {
            let mut error = combine(failed);
            if !skipped.is_empty() {
                error.message = format!(
                    "{}\nYonder could not reach {}, which may still have a remote copy of `{name}`",
                    error.message,
                    join(&skipped)
                );
            }
            return Err(error);
        }

        Ok(Deletion {
            deleted,
            skipped,
            owing,
            missing,
            remaining,
        })
    }

    pub(super) async fn delete_orphan(
        &self,
        name: SyncName,
        server: ServerName,
        is_confirmed: bool,
    ) -> Result<Deletion, CliError> {
        // No turn is needed because no active sync can reuse an orphan copy's ID.
        let config = self.config().await?;
        config.server(&server)?;

        // Delete over the same connection that found the orphan, because the server name can point to a
        // different machine or data root later.
        let list = async |primary: Arc<Primary>| Ok((primary.list_syncs().await?, primary));
        let (syncs, primary) = self.ask_one(&server, Caller::Command, &list).await?;

        let known = self.registry.lock().await.known_copies();
        let copy = syncs
            .into_iter()
            .map(|sync| sync.key)
            .find(|key| key.name == name);
        let is_synced = copy
            .as_ref()
            .is_some_and(|key| known.synced.contains(&key.id));
        if is_synced {
            return Err(in_use(&name, &server));
        }

        let orphan = copy.filter(|key| !known.has(&key.id, &server));
        let Some(key) = orphan else {
            return Err(CliError::new(
                "sync-not-found",
                3,
                format!("there is no orphan called `{name}` on {server}"),
                "Run `yonder sync list` to see all orphans.".to_owned(),
            ));
        };

        if !is_confirmed {
            return Err(unconfirmed(&config, &name, [&server]));
        }

        let deleted = delete_through(&primary, &server, &key).await;
        let path = deleted.map_err(|mut error| {
            error.message = format!(
                "{}\nThe deletion is not complete until the same command succeeds",
                error.message
            );
            error
        })?;

        Ok(Deletion {
            deleted: Vec::from_iter(path.map(|path| RemoteDirectory { server, path })),
            skipped: Vec::new(),
            owing: Vec::new(),
            missing: Vec::new(),
            remaining: Vec::new(),
        })
    }

    /// Spawns a background task to delete a sync whose local directory was deleted, retrying until the
    /// deletion is recorded in the registry. Runs in its own task because the deletion stops the watch.
    pub(super) fn start_deletion_with_directory(self: &Arc<Self>, key: LocalKey) {
        let syncs = Arc::downgrade(self);
        let deletion = async move {
            let mut retry = None;
            loop {
                let Some(syncs) = syncs.upgrade() else { return };
                let Err(error) = syncs.delete_with_directory(&key).await else {
                    return;
                };
                drop(syncs);

                warn!(
                    "could not delete {} with its directory: {}",
                    key.name, error.message
                );

                let wait = next_retry(retry);
                retry = Some(wait);
                sleep(wait).await;
            }
        };

        self.deletions.lock().unwrap().spawn(deletion);
    }

    /// Deletes any sync whose local directory was already deleted if it would otherwise block a new sync
    /// from using `name` or `path`.
    pub(super) async fn make_way(
        self: &Arc<Self>,
        name: &SyncName,
        path: &Path,
    ) -> Result<(), CliError> {
        let syncs = self.registry.lock().await.syncs().clone();
        for (other, sync) in syncs {
            if !self.is_directory_deleted(&sync.id).await {
                continue;
            }

            let key = sync.key(&other);
            let path = path.to_owned();
            let has_path = blocking(move || {
                LocalDirectory::find(&path).is_ok_and(|new| sync.directory.overlaps(&new))
            });
            if other == *name || has_path.await {
                self.delete_with_directory(&key).await?;
            }
        }

        Ok(())
    }

    /// Deletes a sync on all its servers if its local directory was deleted during the watch, without
    /// waiting for the servers to finish.
    async fn delete_with_directory(self: &Arc<Self>, key: &LocalKey) -> Result<(), CliError> {
        let _turn = self.turn(&key.id).await;
        if !self.is_directory_deleted(&key.id).await {
            return Ok(());
        }

        let sync = self.registered(key).await?;

        // Record the deleted directory before removing the sync from the registry, because a command can
        // look up the sync as soon as it leaves the registry.
        let (name, directory) = (key.name.clone(), sync.directory.clone());
        self.deleted_directories
            .lock()
            .unwrap()
            .insert(name, directory);

        let servers = sync.servers.keys().cloned().collect();
        let store = async {
            let config = self.servers.existing_config().await?;
            let owed = owed_by(&config, &key.name, &sync, &servers);
            // Record the owed deletions in the registry before asking any server to delete its copy.
            self.forget(key, &servers, owed.clone()).await?;
            Ok(owed)
        };
        let stored: Result<_, CliError> = store.await;

        for copy in sync.servers.values() {
            self.attempts.note(copy, stored.as_ref().err());
        }
        let owed = stored?;

        info!(
            "deleting {} on {}, because its directory `{}` was deleted",
            key.name,
            join(owed.iter().map(|owed| &owed.server)),
            sync.directory
        );

        self.start_deletion(self.prepare_deletion(&owed));
        Ok(())
    }

    /// Records pending deletions for syncs whose local directories were deleted while watched and not yet
    /// handled. Called on daemon shutdown because the next daemon cannot tell a deletion from a rename.
    pub async fn store_deletions(&self) -> Result<(), CliError> {
        let syncs = self.registry.lock().await.syncs().clone();
        let mut deleted = Vec::new();
        for (name, sync) in syncs {
            if self.is_directory_deleted(&sync.id).await {
                deleted.push((sync.key(&name), sync));
            }
        }
        if deleted.is_empty() {
            return Ok(());
        }

        let config = self.servers.existing_config().await?;
        let caches: Vec<_> = deleted.iter().map(|(_, sync)| self.cache(sync)).collect();

        self.change(move |content| {
            for (key, sync) in deleted {
                // The deletion task may have already removed the sync.
                if content.sync_mut(&key).is_some() {
                    content.syncs.remove(&key.name);
                    let owed = owed_by(&config, &key.name, &sync, sync.servers.keys());
                    content.owed_deletions.extend(owed);
                }
            }
        })
        .await?;

        blocking(move || {
            for cache in caches {
                // As in `forget`, leaving a cache file behind only wastes disk space.
                let _ = fs::remove_file(cache);
            }
        })
        .await;

        Ok(())
    }

    /// Returns whether the sync's local directory was deleted while it was watched, and its remote copies have
    /// to go too. A deletion in a sync with `keeps_remote` counts as a rename, which keeps the sync.
    pub(super) async fn is_directory_deleted(&self, sync: &Id) -> bool {
        let Some(turns) = self.turns.find(sync) else {
            return false;
        };

        let registry = self.registry.lock().await;
        let mut syncs = registry.syncs().values();
        if syncs.any(|one| one.id == *sync && one.keeps_remote) {
            return false;
        }
        drop(registry);

        blocking(move || turns.root.is_deleted()).await
    }
}

/// Adds to the error for unreachable servers that nothing has been deleted, and how to skip them.
fn nothing_deleted(mut error: CliError) -> CliError {
    error.message = format!("{}\nNothing has been deleted", error.message);

    // The hint for an unconfigured server already covers this.
    if error.code != SERVER_NOT_FOUND {
        error.hint = Some(format!(
            "{} If the server is gone for good, add `--skip-unreachable`.",
            error.hint.unwrap_or_default()
        ));
    }

    error
}

/// Asks a server to delete a sync copy. Returns the deleted remote path if the server had a directory.
pub(super) async fn delete_through(
    primary: &Primary,
    server: &ServerName,
    key: &SyncKey,
) -> Result<Option<String>, CliError> {
    let name = &key.name;
    if !primary.delete_sync(key.clone()).await? {
        info!("{server} has no directory left for deleted sync {name}");
        return Ok(None);
    }

    let path = remote_path(&primary.root, name);
    info!("deleted {name} on {server} (`{}`)", escape_controls(&path));
    Ok(Some(path))
}

/// Returns the error when a server's configuration changed while its copy was being deleted.
fn configuration_changed(name: &SyncName, server: &ServerName) -> CliError {
    CliError::new(
        "server-changed",
        UNAVAILABLE,
        format!(
            "the configuration for {server} changed during the deletion, so `{name}` was left on \
             the server"
        ),
        format!(
            "If the configuration points to that server again later, `yonder sync list` shows \
             `{name}` as an orphan, which `yonder sync delete {name} --orphan {server}` \
             removes."
        ),
    )
}

fn in_use(name: &SyncName, server: &ServerName) -> CliError {
    CliError::new(
        "sync-in-use",
        2,
        format!(
            "the remote copy of `{name}` on {server} is not an orphan, because it belongs to a \
             sync of this client"
        ),
        format!(
            "If `yonder sync list` shows `in-use` for {server}, first restore that server's \
             previous name in the configuration file. To delete the sync, run `yonder sync delete \
             {name}`. If it has other servers and only this remote copy should go, add `--server` with \
             the name of this one."
        ),
    )
}

/// Builds owed deletions for `servers`, omitting any server missing from `config`.
fn owed_by<'a>(
    config: &Config,
    name: &SyncName,
    sync: &Sync,
    servers: impl IntoIterator<Item = &'a ServerName>,
) -> Vec<OwedDeletion> {
    servers
        .into_iter()
        .filter_map(|server| {
            Some(OwedDeletion {
                key: sync.copy(name, server),
                directory: sync.directory.clone(),
                server: server.clone(),
                route: config.route(server)?,
            })
        })
        .collect()
}

/// Returns the confirmation-required error listing the remote directories that would be deleted.
fn unconfirmed<'a>(
    config: &Config,
    name: &SyncName,
    servers: impl IntoIterator<Item = &'a ServerName>,
) -> CliError {
    let directories: Vec<_> = servers
        .into_iter()
        .map(|server| match config.server(server) {
            Ok(Server { root, .. }) => {
                format!("  {server}: {}", remote_path(root.as_str(), name))
            }
            Err(error) => format!("  {server}: {error}"),
        })
        .collect();

    CliError::new(
        "confirmation-required",
        2,
        format!(
            "this would delete these directories and every file in them:\n{}\nNothing has been deleted",
            directories.join("\n")
        ),
        "Run the same command with `--yes` to delete them. The local directory is not deleted."
            .to_owned(),
    )
}

/// Returns the [`unconfirmed`] error for a command that keeps the sync on the `remaining` servers.
fn unconfirmed_removal(
    config: &Config,
    name: &SyncName,
    chosen: &BTreeSet<ServerName>,
    remaining: &[ServerName],
    skips_unreachable: bool,
) -> CliError {
    let mut error = unconfirmed(config, name, chosen);

    let hint = error.hint.get_or_insert_default();
    *hint += &format!(" The sync continues on {}.", join(remaining));
    if skips_unreachable {
        *hint += " If a configured server cannot be reached now, Yonder deletes the remote copy there \
                  as soon as the server is reachable again.";
    }

    error
}
