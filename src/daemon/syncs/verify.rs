//! `yonder verify`, which reads every file on both sides and changes nothing.

use std::{
    collections::{BTreeSet, HashSet},
    sync::Arc,
};

use futures_util::future::join_all;

use super::{Syncs, blocking, flush::texts, status::different_paths};
use crate::{
    config::ServerName,
    daemon::{
        primary::{Compared, Primary},
        registry::SyncState,
        servers::Caller,
    },
    error::CliError,
    ipc::{
        flush::{Verification, VerificationResult, VerifiedCopy},
        sync::{DifferentPaths, LocalFiles},
    },
    protocol::message::FileCheck,
    sync::{
        compare::Absence,
        index::{Executable, Index},
        name::SyncName,
        path::WirePath,
        scan::{Reads, Scan},
    },
};

#[cfg(test)]
mod tests;

impl Syncs {
    /// Compares the full content of every file on both sides, waiting for in-flight flushes to the selected
    /// servers first.
    ///
    /// Scanning with [`Reads::All`] refreshes the scan cache, so a subsequent flush also copies any file
    /// whose content changed without changing its size or modification time.
    pub(super) async fn verify(
        &self,
        name: &SyncName,
        servers: BTreeSet<ServerName>,
    ) -> Result<Verification, CliError> {
        let key = self.find(name).await?;
        let turns = self.turns.of(&key.id);
        let _turn = turns.shared().await;
        self.config().await?;
        let sync = self.sync(&key).await?;

        self.refuse_other_servers(name, &sync, &servers).await?;
        let servers = if servers.is_empty() {
            sync.servers.keys().cloned().collect()
        } else {
            servers
        };

        // Lock each copy and scan per server so one slow server does not hold up flushes to others. Servers
        // whose scans start concurrently share a single scan.
        let verified = join_all(servers.iter().map(async |server| {
            let copy = turns.copy(server);
            let _flushes = copy.known.lock().await;
            let scanned = self.scan(name, &sync, Reads::All).await?;
            let scanned = scanned.ok_or_else(|| self.root_missing(name, &sync))?;

            let compare = async |primary: Arc<Primary>| {
                let compared =
                    primary.compare_index(sync.copy(name, server), scanned.digest, FileCheck::All);
                let Compared {
                    drifted,
                    other_modes,
                    index,
                    ..
                } = compared.await?;

                let scanned = Arc::clone(&scanned);
                let judge = move || {
                    let scanned = match &index {
                        Some(index) => scanned.for_server(index),
                        None => scanned,
                    };
                    let scan = &scanned.scan;
                    let index = index.as_ref().map_or(&*scan.index, |index| index);
                    Judgement::new(scan, index, &drifted, &other_modes)
                };

                Ok(blocking(judge).await)
            };

            let (mut judgement, error) = match self.ask_one(server, Caller::Viewer, &compare).await
            {
                Ok(judgement) => (judgement, None),
                Err(error) => (Judgement::default(), Some(error)),
            };

            let problem = scanned.git.problem.as_ref();
            if judgement.result == Some(VerificationResult::Equal)
                && problem.is_some_and(|problem| problem.hides_bits)
            {
                judgement.result = Some(VerificationResult::Unclear);
            }

            let copy = VerifiedCopy {
                server: server.clone(),
                result: judgement.result.unwrap_or(VerificationResult::Failed),
                differences: judgement.differences,
                changed_on_server: judgement.changed_on_server,
                changed_on_both: judgement.changed_on_both,
                error,
            };

            Ok::<_, CliError>((copy, scanned.local_files()))
        }))
        .await;
        let verified = verified.into_iter().collect::<Result<Vec<_>, _>>()?;

        // The user may have deleted the local directory while the servers replied.
        self.sync(&key).await?;

        let (servers, local_files): (_, Vec<_>) = verified.into_iter().unzip();

        // Servers may have used different scans, so pick the one with the most left-out paths because it
        // explains the most.
        let mut problems = local_files.iter().map(|one| &one.executable_problem);
        let problem = problems.find_map(Clone::clone);
        let local_files = local_files.into_iter().max_by_key(|one| one.left_out.len());

        Ok(Verification {
            name: name.clone(),
            directory: sync.directory.display_path(),
            is_stopped: sync.state == SyncState::Stopped,
            local_files: LocalFiles {
                executable_problem: problem,
                ..local_files.expect("a sync has a server")
            },
            servers,
        })
    }
}

/// Verification outcome derived from comparing both sides against the server's index. `result` and
/// `differences` are `None` when the server did not answer.
#[derive(Default)]
struct Judgement {
    result: Option<VerificationResult>,
    differences: Option<DifferentPaths>,
    changed_on_server: Vec<String>,
    changed_on_both: Vec<String>,
}

impl Judgement {
    /// Combines the local `scan` with the server's `index` and disk check results. `drifted` holds paths
    /// where the server's files differ from `index`, and `other_modes` holds paths where only the executable
    /// bit differs.
    fn new(
        scan: &Scan,
        index: &Index,
        drifted: &BTreeSet<WirePath>,
        other_modes: &BTreeSet<WirePath>,
    ) -> Self {
        let is_specified = |path: &&WirePath| {
            let ours = scan.index.get(*path);
            ours.is_none_or(|entry| entry.executable() != Executable::NotSpecified)
        };
        let other_modes = other_modes.iter().filter(is_specified);
        let drifted: BTreeSet<_> = drifted.iter().chain(other_modes).collect();

        // If a path was skipped or unreadable during the scan, the client may still match `index`, so keep
        // it out of `on_both`.
        let (known, unknown): (Vec<_>, Vec<_>) = drifted.into_iter().partition(|path| {
            scan.index.contains_key(path)
                || index
                    .get(path)
                    .is_none_or(|entry| scan.absence(path, entry) == Absence::Gone)
        });

        // Paths where both sides differ from the server's index have not been compared directly against each
        // other.
        let (on_both, mut on_server): (Vec<_>, Vec<_>) =
            known
                .into_iter()
                .partition(|path| match (scan.index.get(path), index.get(path)) {
                    (Some(ours), Some(theirs)) => !ours.looks_like(theirs),
                    (ours, theirs) => ours.is_some() || theirs.is_some(),
                });

        let on_both_paths: HashSet<_> = on_both.iter().map(|path| path.as_str()).collect();
        let mut differences = different_paths(scan, index);
        for paths in [&mut differences.change, &mut differences.remove] {
            paths.retain(|path| !on_both_paths.contains(path.trim_end_matches('/')));
        }

        let is_unread = scan.left_out.iter().any(|one| one.reason.is_unread());
        let result = if !on_server.is_empty()
            || !differences.change.is_empty()
            || !differences.remove.is_empty()
        {
            VerificationResult::Different
        } else if is_unread || !on_both.is_empty() || differences != DifferentPaths::default() {
            VerificationResult::Unclear
        } else {
            VerificationResult::Equal
        };

        on_server.extend(unknown);
        on_server.sort();

        Self {
            result: Some(result),
            differences: Some(differences),
            changed_on_server: texts(on_server.into_iter().cloned(), index),
            changed_on_both: texts(on_both.into_iter().cloned(), index),
        }
    }
}
