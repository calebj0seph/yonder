//! Creating a sync.

use std::{collections::BTreeSet, io, path::PathBuf, sync::Arc};

use super::{
    Answer, Syncs, blocking, combine, join, local_root_missing, scan::reserved, turns::LoneTurn,
};
use crate::{
    advice::start_command,
    config::ServerName,
    daemon::{
        local::{ACCESS_HINT, LocalDirectory},
        registry::{Base, Direction, OwedDeletion, Sync, SyncState},
        servers::Caller,
    },
    error::CliError,
    ipc::sync::Creation,
    protocol::message::{CreationRefusal, RecordState, ServerSync, SyncKey},
    sync::{id::Id, ignore::IGNORE_FILE, name::SyncName, path::WirePath, scan::LeftOut},
    transport::escape_controls,
};

impl Syncs {
    /// Creates a sync on every server, or finishes an attempt that did not reach them all.
    ///
    /// The registry gets the sync first. After an interruption, the next attempt therefore uses the
    /// same ID, with which a server recognises what the first one left there. When no server can have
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
        for server in &servers {
            config.server(server)?;
        }
        // The files of a sync that exists come from the base that it has got, or from none.
        let is_known = self.registry.lock().await.syncs().contains_key(&name);
        let base = match base.filter(|_| !is_known) {
            Some(base) => Some(self.find_base(&name, base, &servers).await?),
            None => None,
        };
        let state = SyncState::started(is_watched);
        let (key, first_turn) = self.register(name, directory, servers, state, base).await?;
        let is_new = first_turn.is_some();
        let _turn = match first_turn {
            Some(turn) => turn,
            None => self.turn(&key.id).await,
        };
        let sync = self.sync(&key).await?;
        let created = self.create_on_servers(&key, &sync, is_new, skipped).await;
        self.update_watch(&key).await;
        let left_out = created?;
        self.watching(&key.id).await;
        let report = self.report(&key.name, &sync).await?;
        // The user can have deleted the directory meanwhile.
        self.sync(&key).await?;
        Ok(Creation {
            sync: report,
            is_new,
            left_out,
        })
    }

    /// Returns the sync from which the servers of a new one take files, if each of them has it.
    async fn find_base(
        &self,
        name: &SyncName,
        base: SyncName,
        servers: &BTreeSet<ServerName>,
    ) -> Result<SyncKey, CliError> {
        if base == *name {
            let message = format!("`{name}` cannot be its own base");
            return Err(CliError::usage(message));
        }
        let found = async {
            let key = self.find(&base).await?;
            self.sync(&key).await?;
            Ok(key)
        };
        let key = found.await.map_err(|error: CliError| CliError {
            hint: Some(
                "Choose another base, which `yonder sync list` shows, or leave out `--base`."
                    .to_owned(),
            ),
            ..error
        })?;
        let created = ServerSync {
            key,
            state: RecordState::Created,
        };
        let answers = self
            .ask(servers, Caller::Command, async |primary| {
                Ok(primary.list_syncs().await?.contains(&created))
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
        let key = created.key;
        if !without.is_empty() {
            return Err(CliError::new(
                "base-not-on-server",
                2,
                format!(
                    "`{}` is not on {}, so no file can come from it there",
                    key.name,
                    join(&without)
                ),
                "Choose a base that is on every server of the new sync, or leave out `--base`."
                    .to_owned(),
            ));
        }
        Ok(key)
    }

    async fn create_on_servers(
        self: &Arc<Self>,
        key: &SyncKey,
        sync: &Sync,
        is_new: bool,
        skipped: Option<Vec<WirePath>>,
    ) -> Result<Vec<(ServerName, Vec<LeftOut>)>, CliError> {
        let name = &key.name;
        if let Some(error) = failure(self.check(&sync.servers).await) {
            if is_new {
                self.forget(key, None).await?;
            }
            return Err(error);
        }
        if let Some(mut error) = failure(self.delete_older(name, &sync.servers).await) {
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
                self.forget(key, None).await?;
            }
            return Err(error);
        }

        let copy = sync.base.as_ref().map(|base| base.key.clone()).zip(skipped);
        let created = self
            .ask(&sync.servers, Caller::Command, async |primary| {
                primary.create_sync(key.clone(), copy.clone()).await
            })
            .await;
        let are_all_refused = created
            .iter()
            .all(|(_, answer)| matches!(answer, Ok(Err(_))));
        let is_kept = !(is_new && are_all_refused);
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
            if !is_kept {
                self.forget(key, None).await?;
            } else if !is_somewhere.is_empty() {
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

    /// Puts a new sync into the registry, and returns it with its first turn. An equal sync that is there
    /// already is returned without a turn, and `base` changes nothing about it.
    async fn register(
        self: &Arc<Self>,
        name: SyncName,
        path: PathBuf,
        servers: BTreeSet<ServerName>,
        state: SyncState,
        base: Option<SyncKey>,
    ) -> Result<(SyncKey, Option<LoneTurn>), CliError> {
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
            if let Some(existing) = registry.syncs().get(&name) {
                if existing.directory.is_same(&directory) && existing.servers == servers {
                    let wants_no_watch = state == SyncState::StartedWithoutWatching;
                    if wants_no_watch && existing.state == SyncState::Started {
                        return Err(already_watched(&name));
                    }
                    return Ok((existing.key(&name), None));
                }
                if !existing.directory.is_in_place() {
                    return Err(local_root_missing(&name, existing));
                }
                let hint = if existing.directory.is_same(&directory) {
                    format!(
                        "Use `{name}` as it is, because the servers of a sync cannot change yet. To start \
                         over, run `yonder sync delete {name}`, which first shows what it would delete on \
                         the servers, also files that are only there."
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
                        join(&existing.servers)
                    ),
                    hint,
                ));
            }
            let mut others = registry.syncs().iter();
            if let Some((other, sync)) = others.find(|(_, sync)| sync.directory.overlaps(&directory))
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
            let ignore_file = directory.path().join(IGNORE_FILE);
            let sync = Sync {
                id: Id::random(),
                has_seen_ignore_file: ignore_file.symlink_metadata().is_ok(),
                directory,
                base: base.map(|key| Base {
                    key,
                    servers: servers.clone(),
                }),
                servers,
                direction: Direction::ClientToServer,
                state,
                unseen: Default::default(),
            };
            let key = sync.key(&name);
            registry
                .change(|content| {
                    content.syncs.insert(name, sync);
                })
                .map_err(|error| super::registry_unavailable(&error))?;
            // Nobody can look the sync up before this has the turn, because the registry is still locked.
            let turn = syncs.turns.of(&key.id).first();
            Ok((key, Some(turn)))
        })
        .await
    }

    /// Removes a sync from the registry, with its watch and what this machine keeps for it. The registry gets
    /// what servers still owe in the same step. The programs of the sync end, for which a server waits before
    /// it deletes the directory.
    pub(super) async fn forget(
        self: &Arc<Self>,
        key: &SyncKey,
        owed: Option<OwedDeletion>,
    ) -> Result<(), CliError> {
        let sync = self.registered(key).await?;
        let cache = self.cache(&sync);
        let removed = key.name.clone();
        self.change(move |content| {
            content.syncs.remove(&removed);
            // `yonder sync delete` can have skipped every server.
            let owed = owed.filter(|owed| !owed.servers.is_empty());
            content.owed_deletions.extend(owed);
        })
        .await?;
        self.commands.end(&sync.id);
        self.update_watch(key).await;
        self.deleted_directories.lock().unwrap().remove(&key.name);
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
                 delete {name} --orphan {server}`. {next_step}"
            ),
        ),
    }
}
