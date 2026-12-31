//! Reporting syncs and their states.

use std::collections::{BTreeMap, BTreeSet};

use super::{Syncs, blocking, remote_path, turns::SyncTurns, watch};
use crate::{
    config::ServerName,
    daemon::{
        local::LocalDirectory,
        registry::{KnownCopies, OwedDeletion, Sync, SyncState},
        servers::Caller,
        watcher::WatchError,
    },
    error::CliError,
    ipc::sync::{Reports, ServerReport, State, SyncReport, UnavailableServer, Watching},
    protocol::message::{RecordState, ServerSync},
    sync::{id::Id, name::SyncName},
};

#[cfg(test)]
mod tests;

/// Data root path and sync records reported by a server.
pub(super) struct Holdings {
    root: String,
    syncs: Vec<ServerSync>,
}

impl Holdings {
    /// Returns the remote directory path for `copy` if the server holds a created record for it. Something
    /// else can hold `name` when the server refused the sync or its directory is gone.
    fn path(&self, name: &SyncName, copy: &Id) -> Option<String> {
        let has_directory = self
            .syncs
            .iter()
            .any(|sync| sync.key.id == *copy && sync.state == RecordState::Created);
        has_directory.then(|| remote_path(&self.root, name))
    }

    /// Finds any copy belonging to `sync` on this server, even if it was registered under another server
    /// name.
    fn find_copy(&self, sync: &Sync) -> Option<&ServerSync> {
        self.syncs
            .iter()
            .find(|held| sync.servers.values().any(|copy| *copy == held.key.id))
    }
}

/// Per-server responses to listing syncs.
pub(super) type Answers = BTreeMap<ServerName, Result<Holdings, CliError>>;

impl Syncs {
    pub(super) async fn list(&self) -> Result<Reports, CliError> {
        let config = self.config().await?;

        let (before, known_before) = {
            let registry = self.registry.lock().await;
            (registry.syncs().clone(), registry.known_copies())
        };

        let in_syncs = before.values().flat_map(|sync| sync.servers.keys());
        let servers: BTreeSet<_> = config.servers.keys().chain(in_syncs).collect();
        let answers = self.holdings(servers, Caller::Command).await;

        let (after, owed_deletions, known_after) = {
            let registry = self.registry.lock().await;
            (
                registry.syncs().clone(),
                registry.owed_deletions().to_vec(),
                registry.known_copies(),
            )
        };

        let mut reports = Vec::new();
        for (name, sync) in &after {
            let mut report = self.report_on(name, sync, &answers).await;
            report.servers.extend(in_use(sync, &answers));
            reports.push(report);
        }

        for OwedDeletion {
            key,
            directory,
            server,
            ..
        } in &owed_deletions
        {
            let copies = [(server, &key.id)];
            reports.push(self.report_deletion(&key.name, &key.id, directory, copies, &answers));
        }

        // A copy created or deleted while we queried servers may appear in only one snapshot. Neither makes
        // it an orphan.
        reports.extend(orphans(&answers, [&known_before, &known_after]));

        Ok(with_errors(reports, answers))
    }

    pub(super) async fn report(
        &self,
        name: &SyncName,
        sync: &Sync,
    ) -> Result<SyncReport, CliError> {
        let answers = self.holdings(sync.servers.keys(), Caller::Command).await;
        Ok(self.report_on(name, sync, &answers).await)
    }

    async fn report_on(&self, name: &SyncName, sync: &Sync, answers: &Answers) -> SyncReport {
        let directory = sync.directory.clone();
        let is_in_place = blocking(move || directory.is_in_place()).await;
        let turns = self.turns.of(&sync.id);

        if !is_in_place {
            // The watcher may have missed that the local directory is gone.
            turns.changes.report_missing_root();
            if self.is_directory_deleted(&sync.id).await {
                let Sync {
                    id,
                    directory,
                    servers,
                    ..
                } = sync;
                return self.report_deletion(name, id, directory, servers, answers);
            }
        }

        report_with(name, sync, answers, is_in_place, &turns)
    }

    /// Builds a sync report for copies that servers still owe deleting.
    fn report_deletion<'a>(
        &self,
        name: &SyncName,
        id: &Id,
        directory: &LocalDirectory,
        copies: impl IntoIterator<Item = (&'a ServerName, &'a Id)>,
        answers: &Answers,
    ) -> SyncReport {
        let servers = copies.into_iter().map(|(server, copy)| {
            let holdings = answers.get(server).and_then(|answer| answer.as_ref().ok());
            ServerReport {
                server: server.clone(),
                state: State::Deleting,
                path: holdings.and_then(|holdings| holdings.path(name, copy)),
                differences: None,
                automatic_flushes: None,
                deletion_error: self.attempts.last_error(copy),
            }
        });

        SyncReport {
            name: name.clone(),
            id: id.clone(),
            directory: Some(directory.display_path()),
            direction: None,
            watching: None,
            keeps_remote: None,
            local_files: None,
            servers: servers.collect(),
        }
    }

    pub(super) async fn holdings(
        &self,
        servers: impl IntoIterator<Item = &ServerName>,
        caller: Caller,
    ) -> Answers {
        let answers = self.ask(servers, caller, async |_, primary| {
            Ok(Holdings {
                syncs: primary.list_syncs().await?,
                root: primary.root.clone(),
            })
        });
        answers.await.into_iter().collect()
    }
}

/// Builds a report for `sync`. `is_in_place` indicates whether its local directory is still in place.
pub(super) fn report_with(
    name: &SyncName,
    sync: &Sync,
    answers: &Answers,
    is_in_place: bool,
    turns: &SyncTurns,
) -> SyncReport {
    let servers = sync.servers.iter().map(|(server, copy)| {
        let holdings = answers.get(server).and_then(|answer| answer.as_ref().ok());
        let state = match state(sync, copy, is_in_place, holdings) {
            State::Connected if turns.copy(server).is_flushing() => State::Flushing,
            state => state,
        };
        let automatic_flushes = turns.copy(server).automatic.lock().unwrap().report();

        ServerReport {
            server: server.clone(),
            state,
            path: holdings.and_then(|holdings| holdings.path(name, copy)),
            differences: None,
            automatic_flushes,
            deletion_error: None,
        }
    });

    let watching = match &*turns.watching.borrow() {
        // The operating system does not always report that the directory was moved.
        Watching::On if !is_in_place => Watching::Failed {
            error: watch::not_watched(name, sync, &WatchError::RootGone),
        },
        watching => watching.clone(),
    };

    SyncReport {
        name: name.clone(),
        id: sync.id.clone(),
        directory: Some(sync.directory.display_path()),
        direction: Some(sync.direction),
        watching: Some(watching),
        keeps_remote: Some(sync.keeps_remote),
        local_files: None,
        servers: servers.collect(),
    }
}

/// Returns the state that matters most when deciding what to do about the copy.
fn state(sync: &Sync, copy: &Id, is_in_place: bool, holdings: Option<&Holdings>) -> State {
    match sync.state {
        _ if !is_in_place => return State::LocalRootMissing,
        SyncState::Stopped => return State::Stopped,
        SyncState::Started | SyncState::StartedWithoutWatching => {}
    }

    let Some(holdings) = holdings else {
        return State::Disconnected;
    };

    let record = holdings.syncs.iter().find(|held| held.key.id == *copy);
    match record.map(|record| record.state) {
        Some(RecordState::Created) => State::Connected,
        // Two servers may have swapped names in the configuration.
        None if holdings.find_copy(sync).is_some() => State::InUse,
        Some(RecordState::Creating | RecordState::Deleting) | None => State::NotCreated,
    }
}

/// Reports copies of `sync` found on servers not listed in `sync.servers`, which happens when a server was
/// renamed in the configuration.
fn in_use(sync: &Sync, answers: &Answers) -> Vec<ServerReport> {
    let others = answers
        .iter()
        .filter(|(server, _)| !sync.servers.contains_key(server));

    others
        .filter_map(|(server, answer)| {
            let holdings = answer.as_ref().ok()?;
            let ServerSync { key, .. } = holdings.find_copy(sync)?;
            Some(ServerReport {
                server: server.clone(),
                state: State::InUse,
                path: holdings.path(&key.name, &key.id),
                differences: None,
                automatic_flushes: None,
                deletion_error: None,
            })
        })
        .collect()
}

/// Returns server copies that were unknown to the registry both before and after querying the servers.
fn orphans(answers: &Answers, known: [&KnownCopies; 2]) -> Vec<SyncReport> {
    let mut orphans = Vec::new();
    for (server, answer) in answers {
        let Ok(holdings) = answer else { continue };

        for ServerSync { key, .. } in &holdings.syncs {
            if known.iter().any(|known| known.has(&key.id, server)) {
                continue;
            }

            orphans.push(SyncReport {
                name: key.name.clone(),
                id: key.id.clone(),
                directory: None,
                direction: None,
                watching: None,
                keeps_remote: None,
                local_files: None,
                servers: vec![ServerReport {
                    server: server.clone(),
                    state: State::Orphan,
                    path: holdings.path(&key.name, &key.id),
                    differences: None,
                    automatic_flushes: None,
                    deletion_error: None,
                }],
            });
        }
    }

    orphans
}

pub(super) fn with_errors(syncs: Vec<SyncReport>, answers: Answers) -> Reports {
    let unavailable = answers.into_iter().filter_map(|(server, answer)| {
        Some(UnavailableServer {
            server,
            error: answer.err()?,
        })
    });

    Reports {
        syncs,
        unavailable_servers: unavailable.collect(),
    }
}
