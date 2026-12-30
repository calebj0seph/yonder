//! Comparing the files of a sync with those on its servers.

use std::{collections::HashSet, sync::Arc};

use super::{
    Syncs, blocking,
    flush::texts,
    report::{report_with, with_errors},
};
use crate::{
    daemon::{
        primary::{Compared, INDEX_LOST},
        registry::SyncState,
        servers::Caller,
    },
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
            self.holdings(sync.servers.keys(), Caller::Viewer),
            self.scan(&name, &sync, Reads::Changed)
        );

        let scanned = scan?;
        if scanned.is_none() {
            // The local directory may have been deleted meanwhile.
            self.sync(&key).await?;
        }

        // Without a scan, report the sync as having a missing local directory.
        let report = report_with(&name, &sync, &answers, scanned.is_some(), &turns);
        let mut reports = with_errors(vec![report], answers);
        let Some(scanned) = scanned else {
            return Ok(reports);
        };

        let report = &mut reports.syncs[0];
        // A server has a path only if it has the sync's directory.
        let servers: Vec<_> = report
            .servers
            .iter()
            .filter(|on_server| on_server.path.is_some())
            .map(|on_server| on_server.server.clone())
            .collect();

        let compared = self
            .ask(&servers, Caller::Viewer, async |server, primary| {
                let Compared { drifted, index, .. } = primary
                    .compare_index(
                        sync.copy(&key.name, &server),
                        scanned.digest,
                        FileCheck::Modes,
                    )
                    .await?;

                let scanned = Arc::clone(&scanned);
                let find_differences = move || {
                    let mut differences = index.map_or_else(DifferentPaths::default, |index| {
                        different_paths(&scanned.for_server(&index).scan, &index)
                    });

                    // Only report drifted paths that exist in our index as changes, because paths absent
                    // locally are already listed as removed or kept regardless of edits on the server.
                    let ours = &scanned.scan.index;
                    let drifted = drifted.iter().filter(|path| ours.contains_key(path));
                    let change = &mut differences.change;
                    change.extend(texts(drifted.cloned(), ours));
                    change.sort_unstable();
                    change.dedup();

                    differences
                };

                Ok(blocking(find_differences).await)
            })
            .await;

        for (server, answer) in compared {
            let on_server = report
                .servers
                .iter_mut()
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

        // The user may have deleted the local directory while the servers replied.
        self.sync(&key).await?;

        for on_server in &mut reports.syncs[0].servers {
            let is_not_tried = sync.state == SyncState::Started
                && on_server.state == State::Connected
                && !self.servers.is_used(&on_server.server);
            if is_not_tried {
                on_server.state = State::NotTried;
            }
        }

        Ok(reports)
    }
}

pub(super) fn different_paths(scan: &Scan, server: &Index) -> DifferentPaths {
    let mut differences = compare(&scan.index, server, |path, entry| scan.absence(path, entry));
    let looks_different = |path: &WirePath| !scan.index[path].looks_like(&server[path]);
    differences.change.retain(looks_different);

    let mut keep = differences.forget;
    keep.extend(differences.keep);

    // Keep any directory that contains a path in `keep`, because Yonder cannot delete a non-empty directory.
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
