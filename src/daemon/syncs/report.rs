//! Reporting syncs and their states.

use std::collections::{BTreeMap, BTreeSet};

use super::{Syncs, blocking, remote_path};
use crate::{
    config::{Config, ServerName},
    daemon::registry::{self, Sync, SyncState},
    error::CliError,
    ipc::sync::{Reports, ServerReport, State, SyncReport, UnavailableServer},
    protocol::message::{RecordState, ServerSync, SyncKey},
    sync::name::SyncName,
};

#[cfg(test)]
mod tests;

/// What a server that answered has.
struct Holdings {
    root: String,
    syncs: Vec<ServerSync>,
}

/// What each server answered.
type Answers = BTreeMap<ServerName, Result<Holdings, CliError>>;

impl Syncs {
    pub(super) async fn list(&self) -> Result<Reports, CliError> {
        let config = self.config()?;
        let before = self.registry.lock().await.syncs().clone();
        let in_syncs = before.values().flat_map(|sync| &sync.servers);
        let servers: BTreeSet<_> = config.servers.keys().chain(in_syncs).collect();
        let answers = self.holdings(&config, servers).await;
        let after = self.registry.lock().await.syncs().clone();

        let mut reports = Vec::new();
        for (name, sync) in &after {
            reports.push(report(name, sync, &answers).await);
        }
        // A sync that is being created is in the registry only after the servers answered, and one
        // that is being deleted only before. Neither is an orphan.
        reports.extend(orphans(&answers, [&before, &after]));
        Ok(with_errors(reports, answers))
    }

    pub(super) async fn status(&self, name: SyncName) -> Result<Reports, CliError> {
        let config = self.config()?;
        let sync = self.sync(&name).await?;
        let answers = self.holdings(&config, &sync.servers).await;
        let reports = vec![report(&name, &sync, &answers).await];
        Ok(with_errors(reports, answers))
    }

    pub(super) async fn report(
        &self,
        config: &Config,
        name: &SyncName,
        sync: &Sync,
    ) -> Result<SyncReport, CliError> {
        let answers = self.holdings(config, &sync.servers).await;
        Ok(report(name, sync, &answers).await)
    }

    async fn holdings(
        &self,
        config: &Config,
        servers: impl IntoIterator<Item = &ServerName>,
    ) -> Answers {
        let answers = self.ask(config, servers, async |primary| {
            Ok(Holdings {
                syncs: primary.list_syncs().await?,
                root: primary.root.clone(),
            })
        });
        answers.await.into_iter().collect()
    }
}

async fn report(name: &SyncName, sync: &Sync, answers: &Answers) -> SyncReport {
    let directory = sync.directory.clone();
    let is_in_place = blocking(move || directory.is_in_place()).await;
    let key = SyncKey {
        name: name.clone(),
        id: sync.id.clone(),
    };
    // Something else can have the name when the server refused the sync or its directory is gone.
    let created = ServerSync {
        key: key.clone(),
        state: RecordState::Created,
    };
    let servers = sync.servers.iter().map(|server| {
        let holdings = answers.get(server).and_then(|answer| answer.as_ref().ok());
        ServerReport {
            server: server.clone(),
            state: state(&key, sync.state, is_in_place, holdings),
            path: holdings
                .filter(|holdings| holdings.syncs.contains(&created))
                .map(|holdings| remote_path(&holdings.root, name)),
        }
    });
    SyncReport {
        name: name.clone(),
        id: sync.id.clone(),
        directory: Some(sync.directory.display_path()),
        direction: Some(sync.direction),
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
        SyncState::Started => {}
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
                servers: vec![ServerReport {
                    server: server.clone(),
                    state: State::Orphan,
                    path: Some(remote_path(&holdings.root, &key.name)),
                }],
            });
        }
    }
    orphans
}

fn with_errors(syncs: Vec<SyncReport>, answers: Answers) -> Reports {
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
