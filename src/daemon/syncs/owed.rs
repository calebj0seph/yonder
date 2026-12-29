//! The deletions that servers still owe, after the client has deleted a sync.
//!
//! The list in the registry decides what is still owed. Whoever needs a deletion on a server calls
//! [`Syncs::delete_owed`], which reads the configuration and looks at the list right before it asks the server.
//! A server therefore gets a deletion only as it is configured at that moment. Removing it for a moment does
//! not always cancel the deletion, because the request can be on its way already, or nobody may read the
//! configuration in between.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, Weak},
};

use futures_util::future::join_all;
use tokio::{select, sync::oneshot, time::sleep};
use tracing::warn;

use super::{
    Answer, Syncs,
    delete::delete_through,
    deleted_with_directory, join,
    watch::{LAST_RETRY, next_retry},
};
use crate::{
    config::ServerName,
    daemon::{
        primary::Primary,
        registry::{OwedDeletion, Registry},
        servers::{Caller, LOGIN_REFUSED, NOT_USED},
    },
    error::{CliError, UNAVAILABLE},
    protocol::message::SyncKey,
    sync::{id::Id, name::SyncName},
};

#[cfg(test)]
mod tests;

/// What we know of the attempts to delete a sync on a server, until the server has done it.
#[derive(Default)]
pub struct Attempts(Mutex<BTreeMap<(Id, ServerName), Arc<Attempt>>>);

#[derive(Default)]
struct Attempt {
    /// What became of the deletion, for those who waited. Held during an attempt, so that nobody asks the
    /// server twice.
    settled: tokio::sync::Mutex<Option<Settled>>,
    last_error: Mutex<Option<CliError>>,
}

/// What became of a deletion that a server owed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Settled {
    /// The server has done it, and this deleted the directory at the path, if there was one.
    Deleted(Option<String>),
    /// The server owes it no more, because its configuration has changed.
    NotOwed,
}

impl Attempts {
    fn of(&self, key: &SyncKey, server: &ServerName) -> Arc<Attempt> {
        let mut attempts = self.0.lock().unwrap();
        let attempt = attempts.entry((key.id.clone(), server.clone()));
        Arc::clone(attempt.or_default())
    }

    /// Returns the reason that the last attempt failed.
    pub fn last_error(&self, key: &SyncKey, server: &ServerName) -> Option<CliError> {
        let attempts = self.0.lock().unwrap();
        let attempt = attempts.get(&(key.id.clone(), server.clone()))?;
        attempt.last_error.lock().unwrap().clone()
    }

    /// Notes how the last attempt ended.
    pub fn note(&self, key: &SyncKey, server: &ServerName, error: Option<&CliError>) {
        let error = error.map(|error| with_next_step(error.clone()));
        *self.of(key, server).last_error.lock().unwrap() = error;
    }

    fn forget(&self, key: &SyncKey, server: &ServerName) {
        let mut attempts = self.0.lock().unwrap();
        attempts.remove(&(key.id.clone(), server.clone()));
    }
}

impl Syncs {
    /// Returns what deletes a sync on each server that owes that. Everyone who deletes the sync there after this
    /// shares the result with it.
    pub(super) fn prepare_deletion(&self, owed: &OwedDeletion) -> Vec<KeepDeleting> {
        let servers = owed.servers.keys().map(|server| KeepDeleting {
            key: owed.key.clone(),
            server: server.clone(),
            attempt: self.attempts.of(&owed.key, server),
        });
        servers.collect()
    }

    /// Deletes a sync on the servers that still owe that, and tries again until each one has done it. Returns
    /// what gets the result of the first attempt on each server.
    pub(super) fn start_deletion(
        self: &Arc<Self>,
        on_servers: Vec<KeepDeleting>,
    ) -> Vec<(ServerName, oneshot::Receiver<Result<Settled, CliError>>)> {
        let mut deletions = self.deletions.lock().unwrap();
        while deletions.try_join_next().is_some() {}
        let first_attempts = on_servers.into_iter().map(|task| {
            let (first, result) = oneshot::channel();
            let server = task.server.clone();
            deletions.spawn(task.run(Arc::downgrade(self), first));
            (server, result)
        });
        first_attempts.collect()
    }

    /// Deletes the older syncs with this name that these servers still owe.
    pub(super) async fn delete_older(
        &self,
        name: &SyncName,
        servers: &BTreeSet<ServerName>,
    ) -> Vec<Answer<Settled>> {
        let owed = self.registry.lock().await.owed_deletions().to_vec();
        let older = owed.iter().filter(|owed| owed.key.name == *name);
        let on_servers = older.flat_map(|owed| {
            let owing = owed
                .servers
                .keys()
                .filter(|server| servers.contains(server));
            owing.map(|server| (server, &owed.key))
        });
        let deletions = on_servers.map(async |(server, key)| {
            let attempt = self.attempts.of(key, server);
            let settled = self
                .delete_owed(&attempt, server, key, Caller::Command)
                .await;
            (server.clone(), settled)
        });
        join_all(deletions).await
    }

    /// Deletes a sync on a server if the server still owes that, after an attempt that runs already.
    async fn delete_owed(
        &self,
        attempt: &Attempt,
        server: &ServerName,
        key: &SyncKey,
        caller: Caller,
    ) -> Result<Settled, CliError> {
        let mut settled = attempt.settled.lock().await;
        if let Some(settled) = &*settled {
            return Ok(settled.clone());
        }
        let delete = async |primary: Arc<Primary>| {
            // The configuration can have changed during the login, which strikes the deletion from the list. An
            // attempt before this one can have done the same.
            // While the file is missing, nobody can tell, so this fails.
            self.servers.existing_config().await?;
            if !self.is_owed(server, key).await {
                return Ok(Settled::NotOwed);
            }
            let path = delete_through(&primary, server, key).await?;
            Ok(Settled::Deleted(path))
        };
        let mut deleted = self.ask_one(server, caller, &delete).await;
        if self.is_owed(server, key).await {
            if deleted.is_ok()
                && let Err(error) = self.strike(server, key).await
            {
                deleted = Err(error);
            }
            if let Err(error) = deleted {
                if error.code != NOT_USED {
                    self.attempts.note(key, server, Some(&error));
                }
                return Err(with_next_step(error));
            }
        }
        self.attempts.forget(key, server);
        // An error does not matter when the server owes nothing any more.
        let deleted = deleted.unwrap_or(Settled::NotOwed);
        *settled = Some(deleted.clone());
        Ok(deleted)
    }

    async fn is_owed(&self, server: &ServerName, key: &SyncKey) -> bool {
        let registry = self.registry.lock().await;
        let mut owed = registry.owed_deletions().iter();
        owed.any(|owed| owed.key == *key && owed.servers.contains_key(server))
    }

    /// Notes that a server has deleted a sync.
    async fn strike(&self, server: &ServerName, key: &SyncKey) -> Result<(), CliError> {
        let (server, key) = (server.clone(), key.clone());
        self.change(move |content| {
            content.owed_deletions.retain_mut(|owed| {
                if owed.key == key {
                    owed.servers.remove(&server);
                }
                !owed.servers.is_empty()
            });
        })
        .await
    }

    /// Returns the error for a name that no sync has, which says what happened to the last one.
    pub(super) fn not_found(&self, name: &SyncName, registry: &Registry) -> CliError {
        let owed = registry.owed_deletions().iter();
        let owed: Vec<_> = owed
            .filter(|owed| owed.key.name == *name)
            .flat_map(|owed| owed.servers.keys().map(|server| (server, &owed.key)))
            .collect();
        let deleted_directories = self.deleted_directories.lock().unwrap();
        let mut error = match deleted_directories.get(name) {
            Some(directory) => deleted_with_directory(name, directory),
            None if owed.is_empty() => CliError::new(
                "sync-not-found",
                3,
                format!("there is no sync called `{name}`"),
                "Run `yonder sync list` to see the names.".to_owned(),
            ),
            None => CliError::new(
                "sync-not-found",
                3,
                format!(
                    "there is no sync called `{name}` any more. Yonder still deletes it on {}",
                    join(owed.iter().map(|(server, _)| *server))
                ),
                "Yonder goes on when a command has reached the server, such as `yonder sync list`, which \
                 also shows what is left."
                    .to_owned(),
            ),
        };
        self.add_last_errors(&mut error, owed);
        error
    }

    /// Adds to an error why servers have not deleted a sync yet.
    pub(super) fn add_last_errors<'a>(
        &self,
        error: &mut CliError,
        owed: impl IntoIterator<Item = (&'a ServerName, &'a SyncKey)>,
    ) {
        let errors = owed.into_iter().filter_map(|(server, key)| {
            let error = self.attempts.last_error(key, server)?;
            let next_step = error.hint.unwrap_or_default();
            Some(format!("{server}: {}\n{next_step}", error.message))
        });
        let errors: Vec<_> = errors.collect();
        if !errors.is_empty() {
            error.hint = Some(format!(
                "The last attempt failed. `yonder sync list` shows where the sync is left.\n{}",
                errors.join("\n")
            ));
        }
    }
}

/// A task that deletes a sync on a server.
pub(super) struct KeepDeleting {
    key: SyncKey,
    server: ServerName,
    attempt: Arc<Attempt>,
}

impl KeepDeleting {
    /// Tries until the server owes nothing any more, and sends the result of the first attempt. This connects
    /// as an automatic flush does, so it can wait for a command that reaches the server.
    async fn run(self, syncs: Weak<Syncs>, first: oneshot::Sender<Result<Settled, CliError>>) {
        let Self {
            key,
            server,
            attempt,
        } = self;
        let Some(mut reached) = syncs
            .upgrade()
            .map(|syncs| syncs.servers.subscribe(&server))
        else {
            return;
        };
        let mut first = Some(first);
        let mut retry = None;
        loop {
            let Some(syncs) = syncs.upgrade() else { return };
            reached.borrow_and_update();
            let settled = syncs
                .delete_owed(&attempt, &server, &key, Caller::Watcher)
                .await;
            drop(syncs);
            let error = settled.as_ref().err().cloned();
            if let Some(first) = first.take() {
                // A command can wait for this.
                let _ = first.send(settled);
            }
            let Some(error) = error else { return };
            let is_away = error.exit_code == UNAVAILABLE;
            if !is_away {
                warn!(
                    "could not delete {} on {server} yet: {}",
                    key.name, error.message
                );
            }
            let wait = next_retry(retry);
            retry = Some(wait);
            select! {
                () = sleep(wait) => {}
                _ = reached.changed(), if is_away => {}
            }
        }
    }
}

/// Replaces the advice of an error. Repeating a command would not help, and by then another sync can have the
/// name.
fn with_next_step(error: CliError) -> CliError {
    // Nothing goes on before the user has done what this says.
    if error.code == LOGIN_REFUSED {
        return error;
    }
    let hint = format!(
        "Yonder goes on by itself within {} minutes after nothing stands in the way any more.",
        LAST_RETRY.as_secs() / 60
    );
    CliError {
        hint: Some(hint),
        ..error
    }
}
