//! Scanning the directory of a sync for a command.

use std::{
    path::PathBuf,
    sync::{Arc, Weak},
    time::Instant,
};

use tokio_util::sync::CancellationToken;

use super::{Syncs, blocking};
use crate::{
    daemon::registry::Sync,
    error::CliError,
    ipc::sync::LocalFiles,
    sync::{
        ignore::IgnoreFileError,
        index::{Digest, Entry},
        name::SyncName,
        scan::{Reads, Scan, ScanError},
    },
};

/// A scan with what every command needs of it. The time to work that out depends on the number of files.
pub struct Scanned {
    pub scan: Scan,
    pub digest: Digest,
}

/// The last scan of a sync, as long as a command still uses it.
pub struct LastScan {
    started: Instant,
    reads: Reads,
    scanned: Weak<Scanned>,
}

impl Syncs {
    /// Scans the directory of a sync. Returns `None` when the directory is not in its place.
    ///
    /// The result has every change that was complete before the call. Two calls at the same time share a
    /// scan if it starts after both. The scan ends early when the caller goes away.
    pub(super) async fn scan(
        &self,
        name: &SyncName,
        sync: &Sync,
        reads: Reads,
    ) -> Result<Option<Arc<Scanned>>, CliError> {
        let asked = Instant::now();
        // The thread that scans takes the lock along, because it can go on for a moment without us.
        let mut last = Arc::clone(&self.turns.of(name).scan).lock_owned().await;
        if let Some(last) = &*last
            && last.started >= asked
            && (last.reads == Reads::All || reads == Reads::Changed)
            && let Some(scanned) = last.scanned.upgrade()
        {
            return Ok(Some(scanned));
        }
        let directory = sync.directory.clone();
        let cache = self.cache(sync);
        let stop = CancellationToken::new();
        let _stops_when_dropped = stop.clone().drop_guard();
        let scan = blocking(move || {
            let started = Instant::now();
            if !directory.is_in_place() {
                return Ok(None);
            }
            let scan = Scan::run(directory.path(), &cache, reads, &stop);
            // A drive that went away during the scan would look like a directory without files.
            if !directory.is_in_place() {
                return Ok(None);
            }
            let scan = scan?;
            let scanned = Arc::new(Scanned {
                digest: Digest::of(&scan.index),
                scan,
            });
            *last = Some(LastScan {
                started,
                reads,
                scanned: Arc::downgrade(&scanned),
            });
            Ok(Some(scanned))
        });
        scan.await.map_err(|error| scan_failed(name, sync, &error))
    }

    pub(super) fn cache(&self, sync: &Sync) -> PathBuf {
        self.caches.join(format!("{}.redb", sync.id.as_str()))
    }
}

impl Scanned {
    pub fn local_files(&self) -> LocalFiles {
        let entries = self.scan.index.values();
        LocalFiles {
            count: entries.filter(|entry| **entry != Entry::Directory).count(),
            size: self.scan.size,
            has_ignore_file: self.scan.patterns.is_some(),
            left_out: self.scan.left_out.clone(),
        }
    }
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
        ScanError::Stopped => unreachable!("only a caller that has gone stops a scan"),
    }
}
