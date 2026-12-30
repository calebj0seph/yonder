//! Creating a sync.

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::PathBuf,
    sync::Arc,
};

use super::{
    Answer, Syncs, blocking, combine, join, local_root_missing, missing_server,
    registry_unavailable, scan::reserved, server_options, turns::LoneTurn,
};
use crate::{
    advice::start_command,
    config::ServerName,
    daemon::{
        local::{ACCESS_HINT, LocalDirectory},
        registry::{Direction, LocalKey, OwedDeletion, Sync, SyncState},
        servers::Caller,
    },
    error::CliError,
    ipc::sync::Creation,
    protocol::message::{CreationRefusal, RecordState, ServerSync, SyncKey},
    sync::{id::Id, ignore::IGNORE_FILE, name::SyncName, path::WirePath, scan::LeftOut},
    transport::escape_controls,
};

/// What the registry knew of a sync that a command creates.
enum Registered {
    /// Nothing, so this has the first turn of the sync.
    New(LoneTurn),
    Before,
    /// The sync, with an old path of its directory.
    Renamed,
}

impl Syncs {
    /// Creates a sync on every server, finishes an attempt that did not reach them all, or adds servers to a
    /// sync.
    ///
    /// The registry gets the sync first. After an interruption, the next attempt therefore uses the
    /// same IDs, with which a server recognises what the first one left there. When no server can have
    /// anything of a new sync, the registry forgets it again. Otherwise the sync stays, so that the
    /// user can repeat the command or delete the sync.
    ///
    /// The files are not copied yet when this returns. A sync that stays after a failure is watched too,
    /// because some servers can have it.
    ///
    /// With `skipped`, each server that makes the directory first copies what Yonder did not put into the base,
    /// apart from these paths.
    ///
    /// A sync whose directory was deleted a moment ago does not keep the name or the path.
    pub(super) async fn create(
        self: &Arc<Self>,
        name: SyncName,
        directory: PathBuf,
        servers: BTreeSet<ServerName>,
        is_watched: bool,
        base: Option<SyncName>,
        skipped: Option<Vec<WirePath>>,
    ) -> Result<Creation, CliError> {
        self.make_way(&name, &directory).await?;
        let config = self.config().await?;
        let existing = self.registry.lock().await.syncs().get(&name).cloned();
        for server in &servers {
            config.server(server).map_err(|error| match &existing {
                Some(sync) if sync.servers.contains_key(server) => missing_server(server),
                _ => error.into(),
            })?;
        }
        // The files of a sync that exists come from the base that it has got, or from none.
        let base = match base {
            Some(base) if existing.is_none() => Some(self.find_base(&name, base, &servers).await?),
            base => base.map(|_| BTreeMap::new()),
        };
        let state = SyncState::started(is_watched);
        let registered = self.register(name, directory, servers.clone(), state, base);
        let (key, registered) = registered.await?;
        let is_new = matches!(registered, Registered::New(_));
        let is_renamed = matches!(registered, Registered::Renamed);
        let turn = match registered {
            Registered::New(turn) => turn,
            Registered::Before | Registered::Renamed => self.turn(&key.id).await,
        };
        let sync = self.sync(&key).await?;
        let before = sync.servers.clone();
        let created = if is_renamed {
            // The new path is only for this machine.
            self.end_watch(&key.id).await;
            Ok(Vec::new())
        } else {
            let created = self.create_on_servers(&key, sync, servers, is_new, skipped);
            created.await
        };
        self.update_watch(&key).await;
        let left_out = created?;
        self.watching(&key.id).await;
        // A server that is slow to answer must not hold up the flushes to the others.
        drop(turn);
        let sync = self.sync(&key).await?;
        let report = self.report(&key.name, &sync).await?;
        // The user can have deleted the directory meanwhile.
        self.sync(&key).await?;
        let added = sync.servers.into_keys();
        let added = added.filter(|on| !before.contains_key(on)).collect();
        Ok(Creation {
            sync: report,
            is_new,
            added,
            left_out,
        })
    }

    /// Returns the copies of the sync from which the servers of a new one take files, if each of them has one.
    async fn find_base(
        &self,
        name: &SyncName,
        base: SyncName,
        servers: &BTreeSet<ServerName>,
    ) -> Result<BTreeMap<ServerName, SyncKey>, CliError> {
        if base == *name {
            let message = format!("`{name}` cannot be its own base");
            return Err(CliError::usage(message));
        }
        let found = async {
            let key = self.find(&base).await?;
            self.sync(&key).await
        };
        let sync = found.await.map_err(|error: CliError| CliError {
            hint: Some(
                "Choose another base, which `yonder sync list` shows, or leave out `--base`."
                    .to_owned(),
            ),
            ..error
        })?;
        let on_base = servers
            .iter()
            .filter(|server| sync.servers.contains_key(server));
        let copies = on_base.map(|server| (server.clone(), sync.copy(&base, server)));
        let copies: BTreeMap<_, _> = copies.collect();
        let answers = self
            .ask(servers, Caller::Command, async |server, primary| {
                let syncs = primary.list_syncs().await?;
                Ok(syncs.iter().any(|ServerSync { key, state }| {
                    copies.get(&server) == Some(key) && *state == RecordState::Created
                }))
            })
            .await;
        let without: Vec<_> = answers
            .iter()
            .filter(|(_, has_base)| matches!(has_base, Ok(false)))
            .map(|(server, _)| server.clone())
            .collect();
        if let Some(error) = failure(answers) {
            return Err(error);
        }
        if !without.is_empty() {
            return Err(CliError::new(
                "base-not-on-server",
                2,
                format!(
                    "`{base}` is not on {}, so no file can come from it there",
                    join(&without)
                ),
                "Choose a base that is on every server of the new sync, or leave out `--base`."
                    .to_owned(),
            ));
        }
        Ok(copies)
    }

    /// Creates the copies on the servers of a new sync, on those that it does not have yet, or on all of them again.
    async fn create_on_servers(
        self: &Arc<Self>,
        key: &LocalKey,
        mut sync: Sync,
        mut servers: BTreeSet<ServerName>,
        is_new: bool,
        skipped: Option<Vec<WirePath>>,
    ) -> Result<Vec<(ServerName, Vec<LeftOut>)>, CliError> {
        let name = &key.name;
        let is_addition = servers
            .iter()
            .any(|server| !sync.servers.contains_key(server));
        // A server that is gone for good must not be in the way of a new one.
        servers.retain(|server| !is_addition || !sync.servers.contains_key(server));
        if let Some(error) = failure(self.check(&servers).await) {
            if is_new {
                self.forget(key, &servers, Vec::new()).await?;
            }
            return Err(error);
        }
        if let Some(mut error) = failure(self.delete_older(name, &servers).await) {
            error.message = format!(
                "{}\nAn older sync called `{name}` has to be deleted there first",
                error.message
            );
            error.hint = Some(
                "Yonder goes on with that by itself. Run the same command again when `yonder sync list` does \
                 not show the older sync any more."
                    .to_owned(),
            );
            if is_new {
                self.forget(key, &servers, Vec::new()).await?;
            }
            return Err(error);
        }
        if is_addition {
            let (changed, added) = (key.clone(), servers.clone());
            self.change(move |content| {
                let sync = content.sync_mut(&changed).expect("this has the turn");
                let added = added.into_iter().map(|server| (server, Id::random()));
                sync.servers.extend(added);
            })
            .await?;
            self.end_watch(&key.id).await;
            sync = self.registered(key).await?;
        }

        let created = self
            .ask(&servers, Caller::Command, async |server, primary| {
                let copy = sync.base.get(&server).cloned().zip(skipped.clone());
                primary.create_sync(sync.copy(name, &server), copy).await
            })
            .await;
        let refused_by = created
            .iter()
            .filter(|(_, answer)| matches!(answer, Ok(Err(_))));
        let refused_by: BTreeSet<_> = refused_by.map(|(server, _)| server.clone()).collect();
        let is_kept = !(is_new && refused_by == servers);
        let next_step = if !is_kept {
            "Or choose another name with `--name`.".to_owned()
        } else if is_new {
            format!(
                "Then run the same command again, or delete this sync with `yonder sync \
                 delete {name}` to use another name."
            )
        } else {
            "Then run the same command again.".to_owned()
        };
        let created = created
            .into_iter()
            .map(|(server, answer)| {
                let answer = answer.and_then(|created| {
                    created.map_err(|refusal| refused(refusal, name, &server, &next_step))
                });
                // The server may have made the directory again, even if its answer was lost, or be another
                // one now.
                self.turns.of(&key.id).start_empty(&server);
                (server, answer)
            })
            .collect::<Vec<_>>();
        let is_somewhere: Vec<_> = created
            .iter()
            .filter(|(_, answer)| answer.is_ok())
            .map(|(server, _)| server.clone())
            .collect();
        let left_out = created
            .iter()
            .filter_map(|(server, answer)| Some((server.clone(), answer.as_ref().ok()?.clone())));
        let left_out = left_out.collect();
        if let Some(mut error) = failure(created) {
            if !is_kept || is_addition {
                self.forget(key, &refused_by, Vec::new()).await?;
            }
            if !is_somewhere.is_empty() {
                error.message = format!(
                    "{}\nThe sync exists on {}. Run the same command again to finish it",
                    error.message,
                    join(&is_somewhere),
                );
                // Undoing an older sync would delete the files that it already has on a server.
                if is_new {
                    error.message += &format!(
                        ". To undo it, delete the sync, for which `yonder sync delete {name}` shows how"
                    );
                }
            }
            return Err(error);
        }
        Ok(left_out)
    }

    /// Puts a new sync into the registry. An equal sync that is there already gets the new path if its directory
    /// was renamed, and `base` changes nothing about it.
    async fn register(
        self: &Arc<Self>,
        name: SyncName,
        path: PathBuf,
        servers: BTreeSet<ServerName>,
        state: SyncState,
        base: Option<BTreeMap<ServerName, SyncKey>>,
    ) -> Result<(LocalKey, Registered), CliError> {
        let shown_path = escape_controls(&path.display().to_string());
        let found = blocking(move || LocalDirectory::find(&path)).await;
        let directory = found.map_err(|error| {
            CliError::new(
                "directory-unusable",
                2,
                format!("could not use the directory `{shown_path}`: {error}"),
                match error.kind() {
                    io::ErrorKind::PermissionDenied => ACCESS_HINT,
                    _ => "Name a directory that exists.",
                }
                .to_owned(),
            )
        })?;

        let mut registry = Arc::clone(&self.registry).lock_owned().await;
        let syncs = Arc::clone(self);
        blocking(move || {
            if let Some(own) = directory.find_overlap(&syncs.own_directories) {
                return Err(reserved(&directory, own));
            }
            let mut others = registry.syncs().iter();
            if let Some((other, sync)) =
                others.find(|(other, sync)| **other != name && sync.directory.overlaps(&directory))
            {
                return Err(CliError::new(
                    "directory-taken",
                    2,
                    format!(
                        "the sync `{other}` already has the directory `{}`, and no directory can \
                         be in two syncs",
                        sync.directory
                    ),
                    format!(
                        "Use `{other}`. If nobody needs it, `yonder sync delete {other}` shows what \
                         deleting it would delete on its servers."
                    ),
                ));
            }
            if let Some(existing) = registry.syncs().get(&name) {
                let is_same = existing.directory.is_same(&directory);
                let is_renamed = existing.directory.was_renamed_to(&directory)
                    && existing.servers.keys().eq(&servers);
                let wants_no_watch = state == SyncState::StartedWithoutWatching
                    && existing.state == SyncState::Started;
                let key = existing.key(&name);
                if is_renamed {
                    registry
                        .change(|content| {
                            let sync = content.sync_mut(&key).expect("the registry is locked");
                            sync.directory = directory;
                            if wants_no_watch {
                                sync.state = state;
                            }
                        })
                        .map_err(|error| registry_unavailable(&error))?;
                    return Ok((key, Registered::Renamed));
                }
                if is_same && existing.servers.keys().all(|server| servers.contains(server)) {
                    if wants_no_watch {
                        return Err(already_watched(&name));
                    }
                    if base.is_some() && existing.servers.len() < servers.len() {
                        return Err(CliError::usage(format!(
                            "`--base` works only for a new sync, and `{name}` exists. Add the server without it"
                        )));
                    }
                    return Ok((key, Registered::Before));
                }
                if !existing.directory.is_in_place() {
                    let mut wanted = existing.clone();
                    if state == SyncState::StartedWithoutWatching {
                        wanted.state = state;
                    }
                    let mut error = local_root_missing(&name, &wanted);
                    let old = &existing.directory;
                    if old.resembles(&directory) && !old.was_renamed_to(&directory) {
                        let reason = if old.path().symlink_metadata().is_ok() {
                            "something else is at the old path. Move that away, and run the same command again."
                        } else {
                            "its volume has another number than before, as after a restart. Rename it back."
                        };
                        error.hint = Some(format!("Yonder cannot be sure that it was renamed: {reason}"));
                    }
                    return Err(error);
                }
                let hint = if is_same {
                    format!(
                        "To add a server, repeat the command with {} and the new one. `yonder sync delete \
                         {name} --server <SERVER>` removes one, and first shows what it would delete there.",
                        server_options(existing)
                    )
                } else {
                    "Choose another name with `--name`.".to_owned()
                };
                return Err(CliError::new(
                    "sync-exists",
                    2,
                    format!(
                        "there is already a sync called `{name}`, from `{}` to {}",
                        existing.directory,
                        join(existing.servers.keys())
                    ),
                    hint,
                ));
            }
            let ignore_file = directory.path().join(IGNORE_FILE);
            let sync = Sync {
                id: Id::random(),
                has_seen_ignore_file: ignore_file.symlink_metadata().is_ok(),
                directory,
                base: base.unwrap_or_default(),
                servers: servers.into_iter().map(|server| (server, Id::random())).collect(),
                direction: Direction::ClientToServer,
                state,
                unseen: Default::default(),
            };
            let key = sync.key(&name);
            registry
                .change(|content| {
                    content.syncs.insert(name, sync);
                })
                .map_err(|error| registry_unavailable(&error))?;
            syncs.deleted_directories.lock().unwrap().remove(&key.name);
            // Nobody can look the sync up before this has the turn, because the registry is still locked.
            let turn = syncs.turns.of(&key.id).first();
            Ok((key, Registered::New(turn)))
        })
        .await
    }

    /// Removes servers from a sync in the registry. Without the last one, the sync goes too, with its watch and
    /// what this machine keeps for it. The registry gets what servers still owe in the same step. The programs of
    /// the sync there end, for which a server waits before it deletes the directory.
    pub(super) async fn forget(
        self: &Arc<Self>,
        key: &LocalKey,
        servers: &BTreeSet<ServerName>,
        owed: Vec<OwedDeletion>,
    ) -> Result<(), CliError> {
        let sync = self.registered(key).await?;
        let cache = self.cache(&sync);
        let (changed, removed) = (key.clone(), servers.clone());
        self.change(move |content| {
            if let Some(sync) = content.sync_mut(&changed) {
                sync.servers.retain(|server, _| !removed.contains(server));
                sync.base.retain(|server, _| !removed.contains(server));
                sync.unseen.retain(|server, _| !removed.contains(server));
                if sync.servers.is_empty() {
                    content.syncs.remove(&changed.name);
                }
            }
            content.owed_deletions.extend(owed);
        })
        .await?;
        self.commands.end(&sync.id, servers);
        let turns = self.turns.of(&sync.id);
        self.end_watch(&sync.id).await;
        // The errors of the other copies can name the servers that are gone.
        turns.forget_automatic();
        self.update_watch(key).await;
        if sync.servers.keys().any(|server| !servers.contains(server)) {
            return Ok(());
        }
        // A sync that was never scanned has no cache. A cache that stays only takes some space.
        let _ = blocking(move || std::fs::remove_file(cache)).await;
        Ok(())
    }
}

/// Without this error, the user would believe that nothing changes on the servers.
fn already_watched(name: &SyncName) -> CliError {
    CliError::new(
        "sync-exists",
        2,
        format!("there is already a sync called `{name}`, whose changes Yonder copies by itself"),
        format!(
            "`{}` turns that off and keeps the sync.",
            start_command(name, false)
        ),
    )
}

/// Returns the errors among the answers as one error.
pub(super) fn failure<T>(answers: Vec<Answer<T>>) -> Option<CliError> {
    let errors: Vec<_> = answers
        .into_iter()
        .filter_map(|(server, answer)| Some((server, answer.err()?)))
        .collect();
    (!errors.is_empty()).then(|| combine(errors))
}

fn refused(
    refusal: CreationRefusal,
    name: &SyncName,
    server: &ServerName,
    next_step: &str,
) -> CliError {
    match refusal {
        CreationRefusal::DirectoryExists => CliError::new(
            "server-directory-exists",
            2,
            format!(
                "the data root already has `{name}`, which is not the directory of a sync that \
                 Yonder knows"
            ),
            format!("Move it away on {server}. {next_step}"),
        ),
        CreationRefusal::NameTaken => CliError::new(
            "server-name-taken",
            2,
            format!("the server already has another sync called `{name}`"),
            format!(
                "If `yonder sync list` shows it as an orphan, copy the files that you need \
                 from the server, which can be the only copy, and then run `yonder sync \
                 delete {name} --orphan {server}`. If it shows `in-use`, give that server its old name back. \
                 {next_step}"
            ),
        ),
    }
}
