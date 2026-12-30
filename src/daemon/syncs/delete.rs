//! Deleting a sync, because a command asks for it or because its directory was deleted.

use std::{collections::BTreeSet, fs, path::Path, sync::Arc};

use tokio::time::sleep;
use tracing::{info, warn};

use super::{
    Syncs, blocking, combine, create::failure, join, missing_server, owed::Settled,
    refuse_other_server, remote_path, watch::next_retry,
};
use crate::{
    config::{Config, Server, ServerName},
    daemon::{
        local::LocalDirectory,
        primary::Primary,
        registry::{LocalKey, OwedDeletion, Sync, SyncState},
        servers::Caller,
    },
    error::{CliError, SERVER_NOT_FOUND},
    ipc::sync::{Deletion, RemoteDirectory},
    protocol::message::SyncKey,
    sync::{id::Id, name::SyncName},
    transport::escape_controls,
};

impl Syncs {
    /// Deletes a sync on these servers and keeps it on the others, or deletes it everywhere when this names none.
    /// When one fails after the check, the daemon tries that one again by itself.
    ///
    /// A server can take any time to answer, also on purpose, so other commands do not wait for that. The
    /// exception is one that makes a new copy with the name on that server. It comes after the deletion, and the
    /// other commands for its sync wait for it.
    pub(super) async fn delete_on(
        self: &Arc<Self>,
        name: SyncName,
        servers: BTreeSet<ServerName>,
        skips_unreachable: bool,
        is_confirmed: bool,
    ) -> Result<Deletion, CliError> {
        let key = self.find(&name).await?;
        let sync = self.sync(&key).await?;
        for server in &servers {
            refuse_other_server(&name, &sync, server)?;
        }
        if servers.len() == sync.servers.len() {
            return Err(CliError::usage(format!(
                "`{name}` is on no other server. To delete the sync itself, run `yonder sync delete {name}`"
            )));
        }
        let is_removal = !servers.is_empty();
        let all: BTreeSet<_> = sync.servers.keys().cloned().collect();
        let chosen = if is_removal { &servers } else { &all };
        let config = self.servers.existing_config().await?;
        let remaining: Vec<_> = all.difference(chosen).cloned().collect();
        if !is_confirmed {
            let mut error = unconfirmed(&config, &name, chosen);
            if is_removal {
                let hint = error.hint.get_or_insert_default();
                *hint += &format!(" The sync goes on with {}.", join(&remaining));
                if skips_unreachable {
                    *hint += " A server that cannot be reached, but is in the configuration, deletes its \
                              directory as soon as it is back.";
                }
            }
            return Err(error);
        }

        let mut reached = self.check(chosen).await;
        for (server, answer) in &mut reached {
            // The server can have come back into the configuration since the command read it.
            if !config.servers.contains_key(server) {
                *answer = Err(missing_server(server));
            }
        }
        // Another sync can have the name now, which the advice below would delete.
        self.sync(&key).await?;
        let unreachable = reached.into_iter().filter(|(_, answer)| answer.is_err());
        let unreachable: Vec<_> = unreachable.collect();
        let skipped: Vec<_> = unreachable
            .iter()
            .map(|(server, _)| server.clone())
            .collect();
        if !skips_unreachable && let Some(mut error) = failure(unreachable) {
            error.message = format!("{}\nNothing has been deleted", error.message);
            // The hint for a server that is not in the configuration says this already.
            if error.code != SERVER_NOT_FOUND {
                error.hint = Some(format!(
                    "{} If the server is gone for good, add `--skip-unreachable`.",
                    error.hint.unwrap_or_default()
                ));
            }
            return Err(error);
        }

        let turn = self.turn(&key.id).await;
        if self.sync(&key).await?.servers != sync.servers {
            return Err(CliError::usage(format!(
                "the servers of `{name}` have changed meanwhile, so nothing was deleted. Run the command again"
            )));
        }
        // After a removal, a skipped server deletes its copy later. When the whole sync goes, the copy stays there as
        // an orphan.
        let owing = chosen
            .iter()
            .filter(|server| is_removal || !skipped.contains(server));
        let owed = owed_by(&config, &name, &sync, owing);
        let owing = owed.iter().map(|owed| &owed.server);
        let owing: Vec<_> = owing.filter(|on| skipped.contains(on)).cloned().collect();
        // Another command can finish the deletion as soon as it is stored, and this one needs the result.
        let deletion = self.prepare_deletion(&owed);
        self.forget(&key, chosen, owed).await?;
        let attempts = self.start_deletion(deletion);
        drop(turn);
        if is_removal && sync.state == SyncState::Started {
            // The daemon logs in to a server by itself only after a command has tried it. This command is for every
            // server of the sync.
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
                    "{}\nYonder could not reach {}, which may still have the directory",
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
        // This needs no turn, because no sync can get the ID of an orphan.
        let config = self.config().await?;
        config.server(&server)?;
        // The deletion uses the connection that found the orphan and never another one, because the name of the
        // server can lead to another machine or data root later.
        let list = async |primary: Arc<Primary>| Ok((primary.list_syncs().await?, primary));
        let (syncs, primary) = self.ask_one(&server, Caller::Command, &list).await?;
        let known = self.registry.lock().await.known_copies();
        let mut keys = syncs.into_iter().map(|sync| sync.key);
        let copy = keys.find(|key| key.name == name);
        if copy
            .as_ref()
            .is_some_and(|key| known.synced.contains(&key.id))
        {
            return Err(in_use(&name, &server));
        }
        let orphan = copy.filter(|key| !known.has(&key.id, &server));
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
        let path = delete_through(&primary, &server, &key).await;
        let path = path.map_err(|mut error| {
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

    /// Deletes a sync whose directory was deleted, and tries again until that is stored. This has a task of its
    /// own, because the deletion ends the watch.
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

    /// Deletes the syncs that would keep the name or the path from a new one, although their directories were
    /// deleted.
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

    /// Deletes a sync on all its servers if its directory was deleted during the watch. This does not wait for
    /// the servers.
    async fn delete_with_directory(self: &Arc<Self>, key: &LocalKey) -> Result<(), CliError> {
        let _turn = self.turn(&key.id).await;
        if !self.is_directory_deleted(&key.id).await {
            return Ok(());
        }
        let sync = self.registered(key).await?;
        // This comes first, because a command can look for the sync as soon as the registry does not have it.
        let (name, directory) = (key.name.clone(), sync.directory.clone());
        let deleted_directories = &self.deleted_directories;
        deleted_directories.lock().unwrap().insert(name, directory);
        let servers = sync.servers.keys().cloned().collect();
        let stored = async {
            let config = self.servers.existing_config().await?;
            let owed = owed_by(&config, &key.name, &sync, &servers);
            // No server may delete anything before this is stored.
            self.forget(key, &servers, owed.clone()).await?;
            Ok(owed)
        };
        let stored: Result<_, CliError> = stored.await;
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

    /// Stores the deletions of syncs whose directory was deleted and that the watch has not handled yet. The
    /// daemon calls this at its end, because the next one cannot tell a deletion from a rename.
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
                // The watch can have done it meanwhile.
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
                // As in `forget`, one that stays only takes some space.
                let _ = fs::remove_file(cache);
            }
        })
        .await;
        Ok(())
    }

    /// Whether the directory of a sync was deleted while it was watched.
    pub(super) async fn is_directory_deleted(&self, sync: &Id) -> bool {
        let Some(turns) = self.turns.find(sync) else {
            return false;
        };
        blocking(move || turns.root.is_deleted()).await
    }
}

/// Asks a server for a deletion. Returns the directory that this deleted, if the server had it.
pub(super) async fn delete_through(
    primary: &Primary,
    server: &ServerName,
    key: &SyncKey,
) -> Result<Option<String>, CliError> {
    let name = &key.name;
    if !primary.delete_sync(key.clone()).await? {
        info!("{server} has no directory of the deleted sync {name}");
        return Ok(None);
    }
    let path = remote_path(&primary.root, name);
    info!(
        "deleted {name} on {server}, with its directory `{}`",
        escape_controls(&path)
    );
    Ok(Some(path))
}

/// Returns the error for a server that no longer has the configuration with which its sync was deleted.
fn configuration_changed(name: &SyncName, server: &ServerName) -> CliError {
    CliError::new(
        "server-changed",
        4,
        format!(
            "the configuration of {server} has changed during the deletion, so `{name}` stays there"
        ),
        format!(
            "If the configuration leads to that server again, `yonder sync list` shows the sync as an orphan, \
             which `yonder sync delete {name} --orphan {server}` deletes."
        ),
    )
}

fn in_use(name: &SyncName, server: &ServerName) -> CliError {
    CliError::new(
        "sync-in-use",
        2,
        format!(
            "the copy of `{name}` on {server} is no orphan, because it belongs to a sync of this machine"
        ),
        format!(
            "To delete the sync, run `yonder sync delete {name}`, or with `--server {server}` only this copy. If \
             `yonder sync list` shows `in-use` for {server}, first give that server its old name back."
        ),
    )
}

/// Returns the deletions of the copies on these servers, without those that the configuration does not have.
fn owed_by<'a>(
    config: &Config,
    name: &SyncName,
    sync: &Sync,
    servers: impl IntoIterator<Item = &'a ServerName>,
) -> Vec<OwedDeletion> {
    let servers = servers.into_iter();
    let owed = servers.filter_map(|server| {
        Some(OwedDeletion {
            key: sync.copy(name, server),
            directory: sync.directory.clone(),
            server: server.clone(),
            route: config.route(server)?,
        })
    });
    owed.collect()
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
                format!("  {server}: {}", remote_path(root.as_str(), name))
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
