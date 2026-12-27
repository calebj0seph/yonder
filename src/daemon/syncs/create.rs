//! Creating a sync.

use std::{collections::BTreeSet, path::PathBuf, sync::Arc};

use super::{Answer, Syncs, being_deleted, blocking, combine, join, local_root_missing};
use crate::{
    config::ServerName,
    daemon::{
        local::LocalDirectory,
        registry::{Direction, Sync, SyncState},
    },
    error::CliError,
    ipc::sync::Creation,
    protocol::message::{CreationRefusal, SyncKey},
    sync::{id::Id, name::SyncName},
};

impl Syncs {
    /// Creates a sync on every server, or finishes an attempt that did not reach them all.
    ///
    /// The registry gets the sync first. After an interruption, the next attempt therefore uses the
    /// same ID, with which a server recognises what the first one left there. When no server can have
    /// anything of a new sync, the registry forgets it again. Otherwise the sync stays, so that the
    /// user can repeat the command or delete the sync.
    pub(super) async fn create(
        &self,
        name: SyncName,
        directory: PathBuf,
        servers: BTreeSet<ServerName>,
    ) -> Result<Creation, CliError> {
        let _turn = self.turn(&name).await;
        let config = self.config()?;
        for server in &servers {
            config.server(server)?;
        }
        let (sync, is_new) = self.register(&name, directory, servers).await?;

        if let Some(error) = failure(self.check(&config, &sync.servers).await) {
            if is_new {
                self.forget(&name).await?;
            }
            return Err(error);
        }

        let key = SyncKey {
            name: name.clone(),
            id: sync.id.clone(),
        };
        let created = self
            .ask(&config, &sync.servers, async |primary| {
                primary.create_sync(key.clone()).await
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
                "Then run the same command again. To use another name instead, delete this sync first. \
                 `yonder sync delete {name}` shows how."
            )
        } else {
            "Then run the same command again.".to_owned()
        };
        let created = created
            .into_iter()
            .map(|(server, answer)| {
                let answer = answer.and_then(|created| {
                    created.map_err(|refusal| refused(refusal, &name, &server, &next_step))
                });
                (server, answer)
            })
            .collect::<Vec<_>>();
        let is_somewhere: Vec<_> = created
            .iter()
            .filter(|(_, answer)| answer.is_ok())
            .map(|(server, _)| server.clone())
            .collect();
        if let Some(mut error) = failure(created) {
            if !is_kept {
                self.forget(&name).await?;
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
        let sync = self.report(&config, &name, &sync).await?;
        Ok(Creation { sync, is_new })
    }

    /// Puts a new sync into the registry, and returns it with `true`. An equal sync that is there
    /// already is returned with `false`.
    async fn register(
        &self,
        name: &SyncName,
        path: PathBuf,
        servers: BTreeSet<ServerName>,
    ) -> Result<(Sync, bool), CliError> {
        let shown_path = path.display().to_string();
        let found = blocking(move || LocalDirectory::find(&path)).await;
        let directory = found.map_err(|error| {
            CliError::new(
                "directory-unusable",
                2,
                format!("could not use the directory `{shown_path}`: {error}"),
                "Name a directory that exists.".to_owned(),
            )
        })?;

        let mut registry = Arc::clone(&self.registry).lock_owned().await;
        let name = name.clone();
        blocking(move || {
            if let Some(existing) = registry.syncs().get(&name) {
                if existing.state == SyncState::Deleting {
                    return Err(being_deleted(&name));
                }
                if existing.directory.is_same(&directory) && existing.servers == servers {
                    return Ok((existing.clone(), false));
                }
                if !existing.directory.is_in_place() {
                    return Err(local_root_missing(&name, existing));
                }
                let hint = if existing.directory.is_same(&directory) {
                    format!(
                        "Use `{name}` as it is. The servers of a sync cannot change yet, and another \
                         name does not help, because a directory can be in one sync only."
                    )
                } else {
                    "Choose another name with `--name`.".to_owned()
                };
                return Err(CliError::new(
                    "sync-exists",
                    2,
                    format!(
                        "there is already a sync called `{name}`, from `{}` to {}",
                        existing.directory.display_path(),
                        join(&existing.servers)
                    ),
                    hint,
                ));
            }
            let mut syncs = registry.syncs().iter();
            if let Some((other, sync)) = syncs.find(|(_, sync)| sync.directory.overlaps(&directory))
            {
                return Err(CliError::new(
                    "directory-taken",
                    2,
                    format!(
                        "the sync `{other}` already has the directory `{}`, and no directory can \
                         be in two syncs",
                        sync.directory.display_path()
                    ),
                    format!(
                        "Use `{other}`. If nobody needs it, `yonder sync delete {other}` shows what \
                         deleting it would delete on its servers."
                    ),
                ));
            }
            let sync = Sync {
                id: Id::random(),
                directory,
                servers,
                direction: Direction::ClientToServer,
                state: SyncState::Started,
            };
            registry
                .change(|syncs| {
                    syncs.insert(name, sync.clone());
                })
                .map_err(|error| super::registry_unavailable(&error))?;
            Ok((sync, true))
        })
        .await
    }

    /// Removes a sync from the registry, with what this machine keeps for it.
    pub(super) async fn forget(&self, name: &SyncName) -> Result<(), CliError> {
        let cache = self.cache(&self.sync(name).await?);
        self.turns.of(name).forget_copies();
        let name = name.clone();
        self.change(move |syncs| {
            syncs.remove(&name);
        })
        .await?;
        // A sync that was never scanned has no cache. A cache that stays only takes some space.
        let _ = blocking(move || std::fs::remove_file(cache)).await;
        Ok(())
    }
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
            format!("Move it on {server} away. {next_step}"),
        ),
        CreationRefusal::NameTaken => CliError::new(
            "server-name-taken",
            2,
            format!("the server already has another sync called `{name}`"),
            format!(
                "If `yonder sync list` shows the other sync as an orphan that nobody needs, delete \
                 it with `yonder sync delete {name} --orphan {server}`. {next_step}"
            ),
        ),
        CreationRefusal::BeingDeleted => being_deleted(name),
    }
}
