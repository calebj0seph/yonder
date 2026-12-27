//! Comparing the files of a sync with those on its servers.

use std::{collections::HashSet, path::PathBuf, sync::Arc};

use super::{
    Syncs, blocking,
    report::{report_with, with_errors},
};
use crate::{
    daemon::{
        primary::{Comparison, Primary},
        registry::{Sync, SyncState},
    },
    error::CliError,
    ipc::sync::{DifferentPaths, LocalFiles, Reports, State, UnavailableServer},
    protocol::message::{Failure, SyncKey},
    sync::{
        compare::compare,
        ignore::IgnoreFileError,
        index::{Digest, Entry, Index},
        name::SyncName,
        path::WirePath,
        scan::{Scan, ScanError},
    },
};

#[cfg(test)]
mod tests;

impl Syncs {
    pub(super) async fn status(&self, name: SyncName) -> Result<Reports, CliError> {
        // Only one request about a sync may be in progress on a server, and one scan here.
        let _turn = self.turn(&name).await;
        let config = self.config()?;
        let sync = self.sync(&name).await?;
        let (answers, scan) = tokio::join!(
            self.holdings(&config, &sync.servers),
            self.scan(&name, &sync)
        );
        let scan = scan?;
        // Without a scan, the state is that of the deletion or of the missing directory.
        let report = report_with(&name, &sync, &answers, scan.is_some());
        let mut reports = with_errors(vec![report], answers);
        let Some(Scanned {
            scan,
            digest,
            local_files,
        }) = scan
        else {
            return Ok(reports);
        };

        let report = &mut reports.syncs[0];
        let key = SyncKey {
            name: name.clone(),
            id: sync.id,
        };
        // A server has a path only if it has the sync's directory.
        let servers = report.servers.iter().filter(|server| server.path.is_some());
        let servers: Vec<_> = servers.map(|server| server.server.clone()).collect();
        let compared = self
            .ask(
                &config,
                &servers,
                async |primary: Arc<Primary>| match primary
                    .compare_index(key.clone(), digest)
                    .await?
                {
                    Comparison::Equal => Ok(DifferentPaths::default()),
                    Comparison::Different(index) => {
                        let scan = Arc::clone(&scan);
                        Ok(blocking(move || different_paths(&scan, &index)).await)
                    }
                    Comparison::Lost(reason) => Err(index_lost(&name, &reason)),
                },
            )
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
        report.local_files = Some(local_files);
        Ok(reports)
    }

    /// Scans the directory of a sync. Returns `None` when the directory is not in its place or the sync
    /// is being deleted.
    async fn scan(&self, name: &SyncName, sync: &Sync) -> Result<Option<Scanned>, CliError> {
        if sync.state == SyncState::Deleting {
            return Ok(None);
        }
        let directory = sync.directory.clone();
        let cache = self.cache(sync);
        let scan = blocking(move || {
            if !directory.is_in_place() {
                return Ok(None);
            }
            let scan = Scan::run(directory.path(), &cache);
            // A drive that went away during the scan would look like a directory without files.
            if !directory.is_in_place() {
                return Ok(None);
            }
            scan.map(|scan| Some(Scanned::from(scan)))
        });
        scan.await.map_err(|error| scan_failed(name, sync, &error))
    }

    pub(super) fn cache(&self, sync: &Sync) -> PathBuf {
        self.caches.join(format!("{}.redb", sync.id.as_str()))
    }
}

/// A scan with what every status needs of it. The time to work that out depends on the number of files.
struct Scanned {
    scan: Arc<Scan>,
    digest: Digest,
    local_files: LocalFiles,
}

impl From<Scan> for Scanned {
    fn from(scan: Scan) -> Self {
        let entries = scan.index.values();
        let files = entries.filter(|entry| **entry != Entry::Directory);
        Self {
            digest: Digest::of(&scan.index),
            local_files: LocalFiles {
                count: files.count(),
                size: scan.size,
                has_ignore_file: scan.patterns.is_some(),
                left_out: scan.left_out.clone(),
            },
            scan: Arc::new(scan),
        }
    }
}

fn different_paths(scan: &Scan, server: &Index) -> DifferentPaths {
    let differences = compare(&scan.index, server, |path, entry| scan.absence(path, entry));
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
    let texts = |paths: Vec<WirePath>, index: &Index| {
        let texts = paths.iter().map(|path| match index[path] {
            Entry::Directory => format!("{}/", path.as_str()),
            Entry::File { .. } | Entry::Symlink(_) => path.as_str().to_owned(),
        });
        texts.collect()
    };
    DifferentPaths {
        create: texts(differences.create, &scan.index),
        change: texts(differences.change, &scan.index),
        remove: texts(remove, server),
        keep: texts(keep, server),
    }
}

const INDEX_LOST: &str = "index-lost";

fn index_lost(name: &SyncName, reason: &Failure) -> CliError {
    CliError::new(
        INDEX_LOST,
        6,
        format!("{reason}. Without it, Yonder cannot tell which files there it has copied"),
        format!(
            "If someone moved the file, put it back. Otherwise the sync has to be deleted and created \
             again. That deletes its directory on every server, so first save the files that you need \
             from there. `yonder sync delete {name}` shows what it would delete."
        ),
    )
}

fn scan_failed(name: &SyncName, sync: &Sync, error: &ScanError) -> CliError {
    let directory = sync.directory.display_path();
    match error {
        ScanError::IgnoreFile(error) => CliError::new(
            "ignore-file-unusable",
            6,
            format!("could not use `.yonderignore` in `{directory}`: {error}"),
            match error {
                IgnoreFileError::Changing => "Run the command again when nothing writes to the file.",
                _ => {
                    "Correct the file. Yonder does not go on without it, because it could then copy \
                     files that you want to leave out."
                }
            }
            .to_owned(),
        ),
        ScanError::Root(error) => CliError::new(
            "local-root-unreadable",
            6,
            format!("could not read the directory `{directory}` of `{name}`: {error}"),
            "Check that you can list the directory, and run the command again.".to_owned(),
        ),
    }
}
