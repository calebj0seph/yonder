//! `yonder verify`, which reads every file on both sides and changes nothing.

use std::{
    collections::{BTreeSet, HashSet},
    sync::Arc,
};

use futures_util::future::join_all;

use super::{
    Syncs, blocking, flush::texts, local_root_missing, refuse_other_server, refuse_while_deleting,
    status::different_paths,
};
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
        sync::DifferentPaths,
    },
    protocol::message::FileCheck,
    sync::{
        compare::Absence,
        index::Index,
        name::SyncName,
        path::WirePath,
        scan::{Reads, Scan},
    },
};

#[cfg(test)]
mod tests;

impl Syncs {
    /// Compares the content of every file. It waits for the flushes to these servers first.
    ///
    /// What the scan learns replaces what earlier scans believed, so a flush afterwards also copies a
    /// file whose size and time did not change.
    pub(super) async fn verify(
        &self,
        name: &SyncName,
        servers: BTreeSet<ServerName>,
    ) -> Result<Verification, CliError> {
        let key = self.find(name).await?;
        let turns = self.turns.of(&key.id);
        let _turn = turns.shared().await;
        self.config()?;
        let sync = self.sync(&key).await?;
        refuse_while_deleting(name, &sync)?;
        for server in &servers {
            refuse_other_server(name, &sync, server)?;
        }
        let servers = if servers.is_empty() {
            &sync.servers
        } else {
            &servers
        };
        // Each server has its own turn and its own scan after that, so a slow one holds up only the
        // flushes to itself. The scans that start together are one.
        let verified = join_all(servers.iter().map(async |server| {
            let copy = turns.copy(server);
            let _flushes = copy.known.lock().await;
            let scanned = self.scan(name, &sync, Reads::All).await?;
            let scanned = scanned.ok_or_else(|| local_root_missing(name, &sync))?;
            let compare = async |primary: Arc<Primary>| {
                let compared = primary.compare_index(key.clone(), scanned.digest, FileCheck::All);
                let Compared { drifted, index, .. } = compared.await?;
                let scanned = Arc::clone(&scanned);
                let judge = move || {
                    let scan = &scanned.scan;
                    let index = index.as_ref().map_or(&*scan.index, |index| index);
                    Judgement::new(scan, index, &drifted)
                };
                Ok(blocking(judge).await)
            };
            let (judgement, error) = match self.ask_one(server, Caller::Viewer, &compare).await {
                Ok(judgement) => (judgement, None),
                Err(error) => (Judgement::default(), Some(error)),
            };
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
        let (servers, local_files): (_, Vec<_>) = verified.into_iter().unzip();
        // The scans can differ. The one that could read the least explains the most.
        let local_files = local_files.into_iter().max_by_key(|one| one.left_out.len());
        Ok(Verification {
            name: name.clone(),
            directory: sync.directory.display_path(),
            is_stopped: sync.state == SyncState::Stopped,
            local_files: local_files.expect("a sync has a server"),
            servers,
        })
    }
}

/// What the two comparisons with the server's index say about the two sides. Both are `None` for a server
/// that did not answer.
#[derive(Default)]
struct Judgement {
    result: Option<VerificationResult>,
    differences: Option<DifferentPaths>,
    changed_on_server: Vec<String>,
    changed_on_both: Vec<String>,
}

impl Judgement {
    /// `index` is the server's. `drifted` has the paths where the server has something else than that.
    fn new(scan: &Scan, index: &Index, drifted: &BTreeSet<WirePath>) -> Self {
        // Without an entry in the scan, the client can still have what the index says.
        let (known, unknown): (Vec<_>, Vec<_>) = drifted.iter().partition(|path| {
            scan.index.contains_key(path)
                || index
                    .get(path)
                    .is_none_or(|entry| scan.absence(path, entry) == Absence::Gone)
        });
        // Neither side is as in the index there, and nobody has compared them with each other.
        let (on_both, mut on_server): (Vec<_>, Vec<_>) = known
            .into_iter()
            .partition(|path| scan.index.get(path) != index.get(path));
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
