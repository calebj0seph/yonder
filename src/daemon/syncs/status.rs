//! Comparing the files of a sync with those on its servers.

use std::{collections::HashSet, sync::Arc};

use super::{
    Syncs, blocking,
    flush::texts,
    report::{report_with, with_errors},
};
use crate::{
    daemon::{primary::INDEX_LOST, servers::Caller},
    error::CliError,
    ipc::sync::{DifferentPaths, Reports, State, UnavailableServer},
    protocol::message::FileCheck,
    sync::{
        compare::compare,
        index::Index,
        name::SyncName,
        path::WirePath,
        scan::{Reads, Scan},
    },
};

#[cfg(test)]
mod tests;

impl Syncs {
    pub(super) async fn status(&self, name: SyncName) -> Result<Reports, CliError> {
        let key = self.find(&name).await?;
        let turns = self.turns.of(&key.id);
        let _turn = turns.shared().await;
        self.config().await?;
        let sync = self.sync(&key).await?;
        let (answers, scan) = tokio::join!(
            self.holdings(&sync.servers, Caller::Viewer),
            self.scan(&name, &sync, Reads::Changed)
        );
        let scanned = scan?;
        if scanned.is_none() {
            // The directory can have been deleted meanwhile.
            self.sync(&key).await?;
        }
        // Without a scan, the state is that of the missing directory.
        let report = report_with(&name, &sync, &answers, scanned.is_some(), &turns);
        let mut reports = with_errors(vec![report], answers);
        let Some(scanned) = scanned else {
            return Ok(reports);
        };

        let report = &mut reports.syncs[0];
        // A server has a path only if it has the sync's directory.
        let servers = report.servers.iter().filter(|server| server.path.is_some());
        let servers: Vec<_> = servers.map(|server| server.server.clone()).collect();
        let compared = self
            .ask(&servers, Caller::Viewer, async |primary| {
                let compared = primary
                    .compare_index(key.clone(), scanned.digest, FileCheck::Modes)
                    .await?;
                let Some(index) = compared.index else {
                    return Ok(DifferentPaths::default());
                };
                let scanned = Arc::clone(&scanned);
                let compare = move || different_paths(&scanned.for_server(&index).scan, &index);
                Ok(blocking(compare).await)
            })
            .await;
        for (server, answer) in compared {
            let mut servers = report.servers.iter_mut();
            let on_server = servers
                .find(|on_server| on_server.server == server)
                .expect("we asked only servers of the report");
            match answer {
                Ok(differences) => on_server.differences = Some(differences),
                Err(error) => {
                    if error.code == INDEX_LOST {
                        on_server.state = State::IndexLost;
                    } else {
                        on_server.path = None;
                        if on_server.state == State::Connected {
                            on_server.state = State::Disconnected;
                        }
                    }
                    let unavailable = UnavailableServer { server, error };
                    reports.unavailable_servers.push(unavailable);
                }
            }
        }
        report.local_files = Some(scanned.local_files());
        // The user can have deleted the directory while the servers answered.
        self.sync(&key).await?;
        Ok(reports)
    }
}

pub(super) fn different_paths(scan: &Scan, server: &Index) -> DifferentPaths {
    let mut differences = compare(&scan.index, server, |path, entry| scan.absence(path, entry));
    let looks_different = |path: &WirePath| !scan.index[path].looks_like(&server[path]);
    differences.change.retain(looks_different);
    let mut keep = differences.forget;
    keep.extend(differences.keep);
    // Yonder cannot delete a directory in which something stays.
    let occupied: HashSet<_> = keep.iter().flat_map(WirePath::with_parents).collect();
    let (stays, remove): (Vec<_>, _) = differences
        .remove
        .into_iter()
        .partition(|path| occupied.contains(path.as_str()));
    keep.extend(stays);
    keep.sort();
    DifferentPaths {
        create: texts(differences.create, &scan.index),
        change: texts(differences.change, &scan.index),
        remove: texts(remove, server),
        keep: texts(keep, server),
    }
}
