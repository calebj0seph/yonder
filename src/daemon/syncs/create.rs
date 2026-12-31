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
    ipc::sync::{Creation, NewSync, State},
    protocol::message::{CreationRefusal, RecordState, ServerSync, SyncKey},
    sync::{id::Id, ignore::IGNORE_FILE, name::SyncName, path::WirePath, scan::LeftOut},
    transport::escape_controls,
};

/// Whether the registry already knew about the sync being created.
enum Registered {
    /// Newly registered, carrying the sync's first exclusive turn.
    New(LoneTurn),
    Before,
    /// Already registered under an older path for its local directory.
    Renamed,
}

impl Syncs {
    /// Creates a sync on every server, finishes an earlier attempt that did not reach them all, or adds
    /// servers to an existing sync.
    ///
    /// The sync is recorded in the registry first so that a retry after an interruption reuses the same IDs,
    /// allowing each server to recognise what the first attempt left behind. If no server can have anything
    /// from a new sync, it is removed from the registry again. Otherwise it stays so the user can repeat the
    /// command or delete it.
    ///
    /// Does not wait for local files to be copied before returning, though automatic flushes can start once
    /// the sync is created. A sync that remains in the registry after a failure is still watched when
    /// watching is enabled, because some servers can already have it.
    ///
    /// When `base` and `skipped` are given, each server that creates the sync directory first copies
    /// whatever Yonder did not put into the base, excluding the paths in `skipped`.
    ///
    /// A sync whose local directory was recently deleted does not keep its name or path occupied, unless it
    /// has `keeps_remote`.
    pub(super) async fn create(self: &Arc<Self>, new: NewSync) -> Result<Creation, CliError> {
        let NewSync {
            name,
            directory,
            servers,
            is_watched,
            keeps_remote,
            base,
            skipped,
        } = new;
        self.make_way(&name, &directory).await?;

        let config = self.config().await?;
        let existing = self.registry.lock().await.syncs().get(&name).cloned();
        for server in &servers {
            config.server(server).map_err(|error| match &existing {
                Some(sync) if sync.servers.contains_key(server) => missing_server(server),
                _ => error.into(),
            })?;
        }

        // An existing sync keeps whatever base it already has (or none), so only look up `base` for a new
        // sync. Otherwise the empty map only tells `register` that a base was given.
        let base = match base {
            None => None,
            Some(base) if existing.is_none() => Some(self.find_base(&name, base, &servers).await?),
            Some(_) => Some(BTreeMap::new()),
        };

        let state = SyncState::started(is_watched);
        let (key, registered) = self
            .register(name, directory, servers.clone(), state, keeps_remote, base)
            .await?;

        let is_new = matches!(registered, Registered::New(_));
        let is_renamed = matches!(registered, Registered::Renamed);
        let turn = match registered {
            Registered::New(turn) => turn,
            Registered::Before | Registered::Renamed => self.turn(&key.id).await,
        };

        let sync = self.sync(&key).await?;
        let servers_before = sync.servers.clone();

        let created = if is_renamed {
            // A renamed directory is local to this machine, so only restart the watch.
            self.end_watch(&key.id).await;
            Ok(Vec::new())
        } else {
            self.create_on_servers(&key, sync, servers, is_new, skipped)
                .await
        };

        self.update_watch(&key).await;
        let left_out = created?;
        // A command that failed changes nothing about an existing sync.
        if keeps_remote {
            self.set_keeps_remote(&key, true).await?;
        }
        self.watching(&key.id).await;

        // A slow server must not hold up flushes to the other servers.
        drop(turn);

        let sync = self.sync(&key).await?;
        let report = self.report(&key.name, &sync).await?;
        // The user may have deleted the local directory meanwhile.
        self.sync(&key).await?;

        let added: Vec<_> = sync
            .servers
            .into_keys()
            .filter(|server| !servers_before.contains_key(server))
            .collect();

        // Adding a server skips the others, and an earlier attempt can have failed on one of those.
        let lacking: Vec<_> = report
            .servers
            .iter()
            .filter(|one| one.state == State::NotCreated)
            .map(|one| one.server.clone())
            .collect();
        if !is_new && !lacking.is_empty() {
            return Err(still_lacking(&key.name, &lacking, &added));
        }

        Ok(Creation {
            sync: report,
            is_new,
            added,
            left_out,
        })
    }

    /// Returns the base sync's [`SyncKey`] on each server in `servers`, failing if any of those servers does
    /// not hold a created copy of `base`.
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
                "Choose another base from `yonder sync list`, or leave out `--base`.".to_owned(),
            ),
            ..error
        })?;

        let copies: BTreeMap<_, _> = servers
            .iter()
            .filter(|server| sync.servers.contains_key(server))
            .map(|server| (server.clone(), sync.copy(&base, server)))
            .collect();

        let answers = self
            .ask(servers, Caller::Command, async |server, primary| {
                let syncs = primary.list_syncs().await?;
                Ok(syncs.iter().any(|ServerSync { key, state }| {
                    copies.get(&server) == Some(key) && *state == RecordState::Created
                }))
            })
            .await;

        let without_base: Vec<_> = answers
            .iter()
            .filter(|(_, has_base)| matches!(has_base, Ok(false)))
            .map(|(server, _)| server.clone())
            .collect();

        if let Some(error) = failure(answers) {
            return Err(error);
        }

        if !without_base.is_empty() {
            return Err(CliError::new(
                "base-not-on-server",
                2,
                format!(
                    "`{base}` is not on {}, so `{name}` cannot use it as a base",
                    join(&without_base)
                ),
                "Choose a base that is on every server of the new sync, or leave out `--base`."
                    .to_owned(),
            ));
        }

        Ok(copies)
    }

    /// Creates copies on all servers of a new sync, on newly added servers of an existing sync, or again on
    /// all servers of an existing sync.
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
        if is_addition {
            // When adding servers, skip existing servers so a permanently unreachable one cannot block the
            // addition.
            servers.retain(|server| !sync.servers.contains_key(server));
        }

        if let Some(error) = failure(self.check(&servers).await) {
            if is_new {
                self.forget(key, &servers, Vec::new()).await?;
            }
            return Err(error);
        }

        if let Some(mut error) = failure(self.delete_older(name, &servers).await) {
            error.message = format!(
                "{}\nAn older sync called `{name}` has to finish being deleted on the server first",
                error.message
            );
            error.hint = Some(
                "Yonder continues trying to delete it in the background. Run the same command \
                 again once `yonder sync list` no longer shows the older sync."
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
                let with_ids = added.into_iter().map(|server| (server, Id::random()));
                sync.servers.extend(with_ids);
            })
            .await?;

            self.end_watch(&key.id).await;
            sync = self.registered(key).await?;
        }

        let answers = self
            .ask(&servers, Caller::Command, async |server, primary| {
                let copy = sync.base.get(&server).cloned().zip(skipped.clone());
                primary.create_sync(sync.copy(name, &server), copy).await
            })
            .await;

        let refused_by: BTreeSet<_> = answers
            .iter()
            .filter(|(_, answer)| matches!(answer, Ok(Err(_))))
            .map(|(server, _)| server.clone())
            .collect();
        let is_kept = !(is_new && refused_by == servers);

        let next_step = step_after_refusal(name, is_new, is_kept);
        let created = answers
            .into_iter()
            .map(|(server, answer)| {
                let answer = answer.and_then(|reply| {
                    reply.map_err(|refusal| refused(refusal, name, &server, &next_step))
                });
                // The server may have recreated the directory even if its reply was lost, or this server
                // name may now point elsewhere.
                self.turns.of(&key.id).start_empty(&server);
                (server, answer)
            })
            .collect::<Vec<_>>();

        let created_on: Vec<_> = created
            .iter()
            .filter(|(_, answer)| answer.is_ok())
            .map(|(server, _)| server.clone())
            .collect();
        let left_out = created
            .iter()
            .filter_map(|(server, answer)| Some((server.clone(), answer.as_ref().ok()?.clone())))
            .collect();

        if let Some(mut error) = failure(created) {
            if !is_kept || is_addition {
                self.forget(key, &refused_by, Vec::new()).await?;
            }

            if !created_on.is_empty() {
                error.message = format!(
                    "{}\nThe sync exists on {}. Run the same command again to finish creating \
                     the sync",
                    error.message,
                    join(&created_on),
                );

                // Only suggest deleting a new sync, because deleting an existing one would remove files
                // already on its servers.
                if is_new {
                    error.message +=
                        &format!(", or run `yonder sync delete {name}` to see how to delete it");
                }
            }

            return Err(error);
        }

        Ok(left_out)
    }

    /// Registers a new sync, or matches an existing one. Updates the stored path if an existing sync's local
    /// directory was renamed. For an existing sync with the same servers, `base` is ignored.
    async fn register(
        self: &Arc<Self>,
        name: SyncName,
        path: PathBuf,
        servers: BTreeSet<ServerName>,
        state: SyncState,
        keeps_remote: bool,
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
                    _ => "Specify an existing directory.",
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

            let overlapping = registry
                .syncs()
                .iter()
                .find(|(other, sync)| **other != name && sync.directory.overlaps(&directory));
            if let Some((other, sync)) = overlapping {
                return Err(directory_taken(other, sync));
            }

            if let Some(existing) = registry.syncs().get(&name) {
                let is_same_directory = existing.directory.is_same(&directory);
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

                let has_all_existing_servers = existing
                    .servers
                    .keys()
                    .all(|server| servers.contains(server));
                if is_same_directory && has_all_existing_servers {
                    if wants_no_watch {
                        return Err(already_watched(&name, keeps_remote));
                    }

                    if base.is_some() && existing.servers.len() < servers.len() {
                        return Err(CliError::usage(format!(
                            "`--base` only works for a new sync, and `{name}` already exists. Run \
                             the command again without `--base`"
                        )));
                    }

                    return Ok((key, Registered::Before));
                }

                if !existing.directory.is_in_place() {
                    return Err(directory_missing(
                        &name,
                        existing,
                        &directory,
                        state,
                        keeps_remote,
                    ));
                }

                return Err(sync_exists(&name, existing, is_same_directory));
            }

            let ignore_file = directory.path().join(IGNORE_FILE);
            let sync = Sync {
                id: Id::random(),
                has_seen_ignore_file: ignore_file.symlink_metadata().is_ok(),
                directory,
                base: base.unwrap_or_default(),
                servers: servers
                    .into_iter()
                    .map(|server| (server, Id::random()))
                    .collect(),
                direction: Direction::ClientToServer,
                state,
                keeps_remote,
                unseen: Default::default(),
            };

            let key = sync.key(&name);
            registry
                .change(|content| {
                    content.syncs.insert(name, sync);
                })
                .map_err(|error| registry_unavailable(&error))?;
            syncs.deleted_directories.lock().unwrap().remove(&key.name);

            // No other task can look up the new sync before we take the first turn, because the registry
            // lock is still held.
            let turn = syncs.turns.of(&key.id).first();
            Ok((key, Registered::New(turn)))
        })
        .await
    }

    /// Removes `servers` from a sync in the registry and records `owed` deletions in the same write. If no
    /// servers remain, removes the sync, stops its watch and deletes its scan cache.
    ///
    /// Also ends `yonder exec` programs on the removed servers, because a server will not delete a directory
    /// while a program runs in it.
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
        // Stored errors on remaining copies can still mention the removed servers in their hints.
        turns.forget_automatic();
        self.update_watch(key).await;

        if sync.servers.keys().any(|server| !servers.contains(server)) {
            return Ok(());
        }

        // A sync that was never scanned has no cache file, and leaving a cache behind only wastes disk space.
        let _ = blocking(move || std::fs::remove_file(cache)).await;
        Ok(())
    }
}

fn directory_taken(other: &SyncName, sync: &Sync) -> CliError {
    CliError::new(
        "directory-taken",
        2,
        format!(
            "the sync `{other}` already uses `{}`, and a directory cannot be in two syncs",
            sync.directory
        ),
        format!(
            "Use `{other}` instead. If you no longer need `{other}`, run `yonder sync delete \
             {other}` to see what would be deleted on its servers."
        ),
    )
}

/// Error when `--no-watch` is used on an already-watched sync. Without it, the user would assume nothing is
/// copied automatically. The command fails before it sets `keeps_remote`, so the suggested command has to.
fn already_watched(name: &SyncName, keeps_remote: bool) -> CliError {
    let keep_remote = if keeps_remote { " --keep-remote" } else { "" };
    CliError::new(
        "sync-exists",
        2,
        format!("`{name}` already exists and is watched for automatic copying"),
        format!(
            "Run `{}{keep_remote}` to turn off automatic copying while keeping the sync.",
            start_command(name, false)
        ),
    )
}

/// Returns the error for a sync that still has to be created on the `lacking` servers, after this command has
/// created it on the `added` ones.
fn still_lacking(name: &SyncName, lacking: &[ServerName], added: &[ServerName]) -> CliError {
    let mut message = format!(
        "the sync `{name}` still has to be created on {}",
        join(lacking)
    );
    if !added.is_empty() {
        message += &format!(". It was created on {}", join(added));
    }

    let hint = "Run the same command again to create it there.".to_owned();
    CliError::new("sync-not-created", 6, message, hint)
}

/// Returns the [`local_root_missing`] error. If `directory` may be the sync's directory under a new path but
/// the rename cannot be confirmed, the hint says why.
fn directory_missing(
    name: &SyncName,
    existing: &Sync,
    directory: &LocalDirectory,
    state: SyncState,
    keeps_remote: bool,
) -> CliError {
    let mut wanted = existing.clone();
    wanted.keeps_remote |= keeps_remote;
    if state == SyncState::StartedWithoutWatching {
        wanted.state = state;
    }
    let mut error = local_root_missing(name, &wanted);

    let old = &existing.directory;
    if old.resembles(directory) && !old.was_renamed_to(directory) {
        let reason = if old.path().symlink_metadata().is_ok() {
            "something else is at the old path. Move whatever is at the old path out of the \
             way, then run the same command again."
        } else {
            "its volume ID has changed since the sync was created, which can happen after a \
             restart. Rename the directory back to its original path."
        };
        error.hint = Some(format!(
            "Yonder cannot be sure that the directory was renamed because {reason}"
        ));
    }

    error
}

fn sync_exists(name: &SyncName, existing: &Sync, is_same_directory: bool) -> CliError {
    let hint = if is_same_directory {
        format!(
            "To add a server, run the command again with {} and the new server. To remove a \
             server, run `yonder sync delete {name} --server <SERVER>`, which first shows what \
             would be deleted on that server.",
            server_options(existing)
        )
    } else {
        "Choose another name with `--name`.".to_owned()
    };

    CliError::new(
        "sync-exists",
        2,
        format!(
            "there is already a sync called `{name}`, from `{}` to {}",
            existing.directory,
            join(existing.servers.keys())
        ),
        hint,
    )
}

/// Combines any failed server answers into a single error.
pub(super) fn failure<T>(answers: Vec<Answer<T>>) -> Option<CliError> {
    let errors: Vec<_> = answers
        .into_iter()
        .filter_map(|(server, answer)| Some((server, answer.err()?)))
        .collect();
    (!errors.is_empty()).then(|| combine(errors))
}

fn step_after_refusal(name: &SyncName, is_new: bool, is_kept: bool) -> String {
    if !is_kept {
        "Then run the same command again, or choose another name with `--name`.".to_owned()
    } else if is_new {
        format!(
            "Then run the same command again, or delete this sync with `yonder sync \
             delete {name}` to use another name."
        )
    } else {
        "Then run the same command again.".to_owned()
    }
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
                "`{name}` already exists in the data root and does not belong to a sync Yonder \
                 knows"
            ),
            format!("Move `{name}` out of the way in the data root on {server}. {next_step}"),
        ),

        CreationRefusal::NameTaken => CliError::new(
            "server-name-taken",
            2,
            format!("the server already has another sync called `{name}`"),
            format!(
                "If `yonder sync list` shows `{name}` as an orphan, copy any files you still need \
                 from {server} (they may exist nowhere else), then run `yonder sync delete \
                 {name} --orphan {server}`. If `yonder sync list` shows `in-use`, restore that \
                 server's previous name in the configuration file. {next_step}"
            ),
        ),
    }
}
