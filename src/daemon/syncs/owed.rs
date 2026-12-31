//! Deletions that servers still owe after the client deletes a sync or removes a server from one.
//!
//! The registry's list of owed deletions is the source of truth. Every deletion attempt goes through
//! [`Syncs::delete_owed`], which reloads the configuration and re-checks the list right before contacting
//! the server, so a server receives a deletion only as it is configured at that moment. Temporarily removing
//! a server from the configuration does not always cancel its deletion, because the request can already be
//! in flight or nothing may reload the configuration in the meantime.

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
        servers::{Caller, NOT_USED},
    },
    error::{CliError, UNAVAILABLE},
    protocol::message::SyncKey,
    sync::{id::Id, name::SyncName},
    transport::error::LOGIN_REFUSED,
};

#[cfg(test)]
mod tests;

/// In-memory tracking of deletion attempts per copy ID until each server completes or no longer owes it.
#[derive(Default)]
pub struct Attempts(Mutex<BTreeMap<Id, Arc<Attempt>>>);

#[derive(Default)]
struct Attempt {
    /// Outcome of the deletion once settled, shared with waiting callers. The lock is held throughout an
    /// attempt so two tasks do not ask the server to delete the same copy concurrently.
    settled: tokio::sync::Mutex<Option<Settled>>,

    last_error: Mutex<Option<CliError>>,
}

/// Final outcome of an owed deletion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Settled {
    /// The server completed the deletion. Holds the deleted remote path if a directory existed.
    Deleted(Option<String>),
    /// The server no longer owes the deletion because its configuration changed.
    NotOwed,
}

impl Attempts {
    fn of(&self, copy: &Id) -> Arc<Attempt> {
        let mut attempts = self.0.lock().unwrap();
        Arc::clone(attempts.entry(copy.clone()).or_default())
    }

    /// Returns the error from the last failed deletion attempt for `copy`, if any.
    pub fn last_error(&self, copy: &Id) -> Option<CliError> {
        let attempts = self.0.lock().unwrap();
        let attempt = attempts.get(copy)?;
        attempt.last_error.lock().unwrap().clone()
    }

    /// Records the error from the latest deletion attempt for `copy`, or clears it on `None`.
    pub fn note(&self, copy: &Id, error: Option<&CliError>) {
        let error = error.map(|error| with_next_step(error.clone()));
        *self.of(copy).last_error.lock().unwrap() = error;
    }

    fn forget(&self, copy: &Id) {
        self.0.lock().unwrap().remove(copy);
    }
}

impl Syncs {
    /// Creates background deletion tasks for `owed` and registers their [`Attempt`] entries so any later
    /// caller deleting the same copy shares the result.
    pub(super) fn prepare_deletion(&self, owed: &[OwedDeletion]) -> Vec<KeepDeleting> {
        owed.iter()
            .map(|owed| KeepDeleting {
                key: owed.key.clone(),
                server: owed.server.clone(),
                attempt: self.attempts.of(&owed.key.id),
            })
            .collect()
    }

    /// Spawns background tasks that retry each owed deletion until it settles, returning a receiver for the
    /// result of each server's first attempt.
    pub(super) fn start_deletion(
        self: &Arc<Self>,
        on_servers: Vec<KeepDeleting>,
    ) -> Vec<(ServerName, oneshot::Receiver<Result<Settled, CliError>>)> {
        let mut deletions = self.deletions.lock().unwrap();
        while deletions.try_join_next().is_some() {}

        on_servers
            .into_iter()
            .map(|task| {
                let (first, result) = oneshot::channel();
                let server = task.server.clone();
                deletions.spawn(task.run(Arc::downgrade(self), first));
                (server, result)
            })
            .collect()
    }

    /// Runs pending deletions for any older sync named `name` on `servers`.
    pub(super) async fn delete_older(
        &self,
        name: &SyncName,
        servers: &BTreeSet<ServerName>,
    ) -> Vec<Answer<Settled>> {
        let owed = self.registry.lock().await.owed_deletions().to_vec();
        let older = owed
            .iter()
            .filter(|owed| owed.key.name == *name && servers.contains(&owed.server));

        let deletions = older.map(async |OwedDeletion { key, server, .. }| {
            let attempt = self.attempts.of(&key.id);
            let settled = self
                .delete_owed(&attempt, server, key, Caller::Command)
                .await;
            (server.clone(), settled)
        });

        join_all(deletions).await
    }

    /// Deletes a sync copy on `server` if still owed, waiting for any in-flight attempt on the same copy to
    /// finish first.
    async fn delete_owed(
        &self,
        attempt: &Attempt,
        server: &ServerName,
        key: &SyncKey,
        caller: Caller,
    ) -> Result<Settled, CliError> {
        let mut settled = attempt.settled.lock().await;
        if let Some(outcome) = &*settled {
            return Ok(outcome.clone());
        }

        let delete = async |primary: Arc<Primary>| {
            // The configuration may have changed during login, cancelling the deletion, or an earlier
            // attempt may have already finished it. Fail if the configuration file is missing, because we
            // cannot verify whether the deletion is still owed.
            self.servers.existing_config().await?;
            if !self.is_owed(key).await {
                return Ok(Settled::NotOwed);
            }

            let path = delete_through(&primary, server, key).await?;
            Ok(Settled::Deleted(path))
        };

        let mut deleted = self.ask_one(server, caller, &delete).await;
        if self.is_owed(key).await {
            if deleted.is_ok()
                && let Err(error) = self.strike(key).await
            {
                deleted = Err(error);
            }

            if let Err(error) = deleted {
                if error.code != NOT_USED {
                    self.attempts.note(&key.id, Some(&error));
                }
                return Err(with_next_step(error));
            }
        }

        self.attempts.forget(&key.id);
        // Ignore any error if the deletion is no longer owed.
        let outcome = deleted.unwrap_or(Settled::NotOwed);
        *settled = Some(outcome.clone());
        Ok(outcome)
    }

    async fn is_owed(&self, key: &SyncKey) -> bool {
        let registry = self.registry.lock().await;
        registry
            .owed_deletions()
            .iter()
            .any(|owed| owed.key == *key)
    }

    /// Removes a completed deletion from the registry's owed list.
    async fn strike(&self, key: &SyncKey) -> Result<(), CliError> {
        let key = key.clone();
        self.change(move |content| {
            content.owed_deletions.retain(|owed| owed.key != key);
        })
        .await
    }

    /// Returns a not-found error for `name`, including any known reason why the previous sync is gone.
    pub(super) fn not_found(&self, name: &SyncName, registry: &Registry) -> CliError {
        let owed: Vec<_> = registry
            .owed_deletions()
            .iter()
            .filter(|owed| owed.key.name == *name)
            .map(|owed| (&owed.server, &owed.key.id))
            .collect();

        let deleted_directories = self.deleted_directories.lock().unwrap();
        let mut error = match deleted_directories.get(name) {
            Some(directory) => deleted_with_directory(name, directory),
            None if owed.is_empty() => CliError::new(
                "sync-not-found",
                3,
                format!("there is no sync called `{name}`"),
                "Run `yonder sync list` to see your syncs.".to_owned(),
            ),
            None => CliError::new(
                "sync-not-found",
                3,
                format!(
                    "`{name}` no longer exists, and Yonder is still deleting it on {}",
                    join(owed.iter().map(|(server, _)| *server))
                ),
                "Yonder continues deleting once a command such as `yonder sync list` reaches the \
                 server, and `yonder sync list` also shows which servers still have a remote copy."
                    .to_owned(),
            ),
        };

        self.add_last_errors(&mut error, owed);
        error
    }

    /// Replaces `error`'s hint with the latest deletion failure for each copy in `copies`, if any.
    pub(super) fn add_last_errors<'a>(
        &self,
        error: &mut CliError,
        copies: impl IntoIterator<Item = (&'a ServerName, &'a Id)>,
    ) {
        let errors: Vec<_> = copies
            .into_iter()
            .filter_map(|(server, copy)| {
                let last_error = self.attempts.last_error(copy)?;
                let next_step = last_error.hint.unwrap_or_default();
                Some(format!("{server}: {}\n{next_step}", last_error.message))
            })
            .collect();
        if !errors.is_empty() {
            error.hint = Some(format!(
                "The last attempt failed. Run `yonder sync list` to see where a deletion is still \
                 pending.\n{}",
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
    /// Retries the deletion until it settles, sending the first attempt's outcome on `first`. Connects with
    /// [`Caller::Watcher`] like an automatic flush, so it can wait until a command reaches the server.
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
                // A command may be waiting for the first attempt's result.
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

/// Replaces an error's hint with automatic-retry advice, because repeating the delete command would not help
/// and another sync can take the same name in the meantime.
fn with_next_step(error: CliError) -> CliError {
    // Keep the login-refused hint, because automatic retries will not proceed until the user resolves it.
    if error.code == LOGIN_REFUSED {
        return error;
    }

    let hint = format!(
        "Yonder retries the deletion automatically within {} minutes once the problem is resolved.",
        LAST_RETRY.as_secs() / 60
    );
    CliError {
        hint: Some(hint),
        ..error
    }
}
