//! Reporting syncs and their states.

use std::collections::{BTreeMap, BTreeSet};

use super::{Syncs, blocking, remote_path, turns::SyncTurns, watch};
use crate::{
    config::ServerName,
    daemon::{
        registry::{self, Sync, SyncState},
        servers::Caller,
        watcher::WatchError,
    },
    error::CliError,
    ipc::sync::{Reports, ServerReport, State, SyncReport, UnavailableServer, Watching},
    protocol::message::{RecordState, ServerSync, SyncKey},
    sync::name::SyncName,
};

#[cfg(test)]
mod tests;

/// What a server that answered has.
pub(super) struct Holdings {
    root: String,
    syncs: Vec<ServerSync>,
}

impl Holdings {
    /// Returns the directory of a sync, if the server has it. Something else can have the name when the
    /// server refused the sync or its directory is gone.
    fn path(&self, key: &SyncKey) -> Option<String> {
        let mut syncs = self.syncs.iter();
        let has_directory =
            syncs.any(|sync| sync.key == *key && sync.state == RecordState::Created);
        has_directory.then(|| remote_path(&self.root, &key.name))
    }
}

/// What each server answered.
pub(super) type Answers = BTreeMap<ServerName, Result<Holdings, CliError>>;

impl Syncs {
    pub(super) async fn list(&self) -> Result<Reports, CliError> {
        let config = self.config()?;
        let before = self.registry.lock().await.syncs().clone();
        let in_syncs = before.values().flat_map(|sync| &sync.servers);
        let servers: BTreeSet<_> = config.servers.keys().chain(in_syncs).collect();
        let answers = self.holdings(servers, Caller::Command).await;
        let after = self.registry.lock().await.syncs().clone();

        let mut reports = Vec::new();
        for (name, sync) in &after {
            reports.push(self.report_on(name, sync, &answers).await);
        }
        // A sync that is being created is in the registry only after the servers answered, and one
        // that is being deleted only before. Neither is an orphan.
        reports.extend(orphans(&answers, [&before, &after]));
        Ok(with_errors(reports, answers))
    }

    pub(super) async fn report(
        &self,
        name: &SyncName,
        sync: &Sync,
    ) -> Result<SyncReport, CliError> {
        let answers = self.holdings(&sync.servers, Caller::Command).await;
        Ok(self.report_on(name, sync, &answers).await)
    }

    async fn report_on(&self, name: &SyncName, sync: &Sync, answers: &Answers) -> SyncReport {
        let directory = sync.directory.clone();
        let is_in_place = blocking(move || directory.is_in_place()).await;
        report_with(name, sync, answers, is_in_place, &self.turns.of(&sync.id))
    }

    pub(super) async fn holdings(
        &self,
        servers: impl IntoIterator<Item = &ServerName>,
        caller: Caller,
    ) -> Answers {
        let answers = self.ask(servers, caller, async |primary| {
            Ok(Holdings {
                syncs: primary.list_syncs().await?,
                root: primary.root.clone(),
            })
        });
        answers.await.into_iter().collect()
    }
}

/// Reports a sync. `is_in_place` says whether its directory on this machine is still there.
pub(super) fn report_with(
    name: &SyncName,
    sync: &Sync,
    answers: &Answers,
    is_in_place: bool,
    turns: &SyncTurns,
) -> SyncReport {
    let key = sync.key(name);
    let servers = sync.servers.iter().map(|server| {
        let holdings = answers.get(server).and_then(|answer| answer.as_ref().ok());
        let state = match state(&key, sync.state, is_in_place, holdings) {
            State::Connected if turns.copy(server).is_flushing() => State::Flushing,
            state => state,
        };
        let automatic = turns.copy(server).automatic.lock().unwrap().report();
        ServerReport {
            server: server.clone(),
            state,
            path: holdings.and_then(|holdings| holdings.path(&key)),
            differences: None,
            automatic_flushes: automatic,
        }
    });
    let watching = match &*turns.watching.borrow() {
        // The system does not always say that the directory was moved.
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
        local_files: None,
        servers: servers.collect(),
    }
}

/// Returns the state that matters most to someone who decides what to do about the sync.
fn state(
    key: &SyncKey,
    wanted: SyncState,
    is_in_place: bool,
    holdings: Option<&Holdings>,
) -> State {
    match wanted {
        SyncState::Deleting => return State::Deleting,
        _ if !is_in_place => return State::LocalRootMissing,
        SyncState::Stopped => return State::Stopped,
        SyncState::Started | SyncState::StartedWithoutWatching => {}
    }
    let Some(holdings) = holdings else {
        return State::Disconnected;
    };
    let record = holdings.syncs.iter().find(|sync| sync.key == *key);
    match record.map(|record| record.state) {
        Some(RecordState::Created) => State::Connected,
        Some(RecordState::Creating) | None => State::NotCreated,
        Some(RecordState::Deleting) => State::Deleting,
    }
}

/// Returns the syncs on the servers that are in none of the registries in `known`.
fn orphans(answers: &Answers, known: [&registry::Syncs; 2]) -> Vec<SyncReport> {
    let is_known = |key: &SyncKey| {
        let mut syncs = known.iter().flat_map(|syncs| syncs.values());
        syncs.any(|sync| sync.id == key.id)
    };
    let mut orphans = Vec::new();
    for (server, answer) in answers {
        let Ok(holdings) = answer else { continue };
        for ServerSync { key, .. } in &holdings.syncs {
            if is_known(key) {
                continue;
            }
            orphans.push(SyncReport {
                name: key.name.clone(),
                id: key.id.clone(),
                directory: None,
                direction: None,
                watching: None,
                local_files: None,
                servers: vec![ServerReport {
                    server: server.clone(),
                    state: State::Orphan,
                    path: holdings.path(key),
                    differences: None,
                    automatic_flushes: None,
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
