//! Scanning the directory of a sync.

use std::{
    io,
    path::{Path, PathBuf},
    sync::{Arc, Weak},
    time::Instant,
};

use tokio::select;
use tokio_util::sync::CancellationToken;

use super::{Syncs, blocking, registry_unavailable};
use crate::{
    daemon::{
        local::{ACCESS_HINT, LocalDirectory, OpenDirectory},
        registry::{Registry, Sync},
    },
    error::CliError,
    ipc::sync::LocalFiles,
    protocol::message::SyncKey,
    sync::{
        git,
        ignore::{self, IGNORE_FILE, IgnoreFile, IgnoreFileError},
        index::{Digest, Entry, Index},
        name::SyncName,
        path::WirePath,
        scan::{Reads, Root, Scan, ScanError, Threads, forget_in_cache},
    },
    transport::escape_controls,
};

/// A scan with what every command needs of it. The time to work that out depends on the number of files.
pub struct Scanned {
    pub scan: Scan,
    pub digest: Digest,
    /// The number of [`Changes`](super::watch::changes::Changes) that the scan certainly found.
    pub change_count: u64,
    pub git: git::Findings,
}

/// The last scan of a sync, as long as a command still uses it.
pub struct LastScan {
    started: Instant,
    reads: Reads,
    scanned: Weak<Scanned>,
}

/// The code of the error for a flush that would copy what a missing `.yonderignore` left out.
pub const IGNORE_FILE_GONE: &str = "ignore-file-gone";

impl Syncs {
    /// Scans the directory of a sync for a command. Returns `None` when the directory is not in its place.
    ///
    /// The result has every change that was complete before the call. Two calls at the same time share a
    /// scan if it starts after both. The scan ends early when the caller goes away.
    pub(super) async fn scan(
        &self,
        name: &SyncName,
        sync: &Sync,
        reads: Reads,
    ) -> Result<Option<Arc<Scanned>>, CliError> {
        let _claim = self.turns.of(&sync.id).command_scans.claim();
        self.scan_since(Instant::now(), name, sync, reads, Threads::Many)
            .await
    }

    /// As [`scan`](Self::scan), for an automatic flush. Only one such scan runs at a time. It gives way to
    /// those of commands for the same sync, and then uses what they found.
    pub(super) async fn scan_automatically(
        &self,
        name: &SyncName,
        sync: &Sync,
    ) -> Result<Option<Arc<Scanned>>, CliError> {
        let asked = Instant::now();
        let turns = self.turns.of(&sync.id);
        loop {
            turns.command_scans.none().await;
            let scan = async {
                let permit = self.automatic_scans.acquire().await;
                let _permit = permit.expect("nothing closes the semaphore");
                self.scan_since(asked, name, sync, Reads::Changed, Threads::One)
                    .await
            };
            select! {
                () = turns.command_scans.any() => {}
                scanned = scan => return scanned,
            }
        }
    }

    /// Scans the directory, or returns a scan that started after `asked`.
    async fn scan_since(
        &self,
        asked: Instant,
        name: &SyncName,
        sync: &Sync,
        reads: Reads,
        threads: Threads,
    ) -> Result<Option<Arc<Scanned>>, CliError> {
        let turns = self.turns.of(&sync.id);
        // The thread that scans takes the lock along, because it can go on for a moment without us.
        let mut last = Arc::clone(&turns.scan).lock_owned().await;
        if let Some(last) = &*last
            && last.started >= asked
            && (last.reads == Reads::All || reads == Reads::Changed)
            && let Some(scanned) = last.scanned.upgrade()
        {
            return Ok(Some(scanned));
        }
        let own = self.own_directories.clone();
        let directory = sync.directory.clone();
        let cache = self.cache(sync);
        let seen = self.seen(name, sync);
        let stop = CancellationToken::new();
        let _stops_when_dropped = stop.clone().drop_guard();
        let scan = blocking(move || {
            let started = Instant::now();
            let changes = turns.changes.start_scan();
            let Some(root) = turns.open_root(&directory)? else {
                return Ok(None);
            };
            if let Some(own) = directory.find_overlap(&own) {
                return Err(NotScanned::Reserved(own.to_owned()));
            }
            let scan = Scan::run(
                Root {
                    handle: root.handle(),
                    path: root.path(),
                },
                &cache,
                reads,
                threads,
                &stop,
                || seen.read_ignore_file(&root),
            );
            // A drive that went away during the scan would look like a directory without files.
            if !root.is_in_place() {
                turns.changes.report_missing_root();
                return Ok(None);
            }
            let mut scan = scan?;
            let git = if cfg!(windows) {
                git::read(
                    directory.display_path().as_ref(),
                    Arc::make_mut(&mut scan.index),
                )
            } else {
                git::Findings::default()
            };
            let scanned = Arc::new(Scanned {
                digest: Digest::of(&scan.index),
                scan,
                change_count: changes.count,
                git,
            });
            turns.changes.finish_scan(&changes, &scanned.scan);
            *last = Some(LastScan {
                started,
                reads,
                scanned: Arc::downgrade(&scanned),
            });
            Ok(Some(scanned))
        });
        scan.await.map_err(|error| match error {
            NotScanned::Reserved(own) => reserved(&sync.directory, &own),
            NotScanned::Failed(error) => scan_failed(name, sync, &error),
        })
    }

    pub(super) fn seen(&self, name: &SyncName, sync: &Sync) -> Seen {
        Seen {
            registry: Arc::clone(&self.registry),
            key: sync.key(name),
        }
    }

    /// Makes the next scan read these files, because their content is not what the last one said. A program can
    /// put another content in the place of a file and keep the size and the time.
    pub(super) async fn forget_scanned(&self, sync: &Sync, files: Vec<WirePath>) {
        // A scan uses the cache too, and would write back what it has read from it.
        let scan = Arc::clone(&self.turns.of(&sync.id).scan).lock_owned().await;
        let cache = self.cache(sync);
        blocking(move || {
            forget_in_cache(&cache, &files);
            drop(scan);
        })
        .await;
    }

    pub(super) fn cache(&self, sync: &Sync) -> PathBuf {
        self.caches.join(format!("{}.redb", sync.id.as_str()))
    }
}

/// What the registry says about the `.yonderignore` of a sync.
#[derive(Clone)]
pub struct Seen {
    pub registry: Arc<tokio::sync::Mutex<Registry>>,
    pub key: SyncKey,
}

impl Seen {
    /// Notes that there is something with the name of `.yonderignore`. Whoever learns that has to call this
    /// at once, because the file can be gone before a scan comes to it.
    pub fn note(&self) -> Result<(), ScanError> {
        let noted = self.registry.blocking_lock().note_ignore_file(&self.key);
        noted.map_err(ScanError::NotNoted)
    }

    /// Looks for the `.yonderignore`, and notes it. Returns whether it is there.
    pub fn look(&self, root: &OpenDirectory) -> Result<bool, ScanError> {
        match root.handle().symlink_metadata(IGNORE_FILE) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(ScanError::Root(error)),
            Ok(_) => self.note().map(|()| true),
        }
    }

    /// Reads the `.yonderignore`. If there is something with this name, this notes it in the registry first,
    /// whoever asked for the scan and whether or not anybody still waits for it. If there has been one, a
    /// missing file is an error, which comes before anybody reads what the file left out.
    pub fn read_ignore_file(&self, root: &OpenDirectory) -> Result<Option<IgnoreFile>, ScanError> {
        let found = ignore::read(root.handle(), || {
            #[cfg(test)]
            crate::test_moments::reach(root.path(), crate::test_moments::Moment::IgnoreFileFound);
            self.note()
        })?;
        if found.is_none()
            && self
                .registry
                .blocking_lock()
                .has_seen_ignore_file(&self.key)
        {
            return Err(ScanError::IgnoreFileGone);
        }
        Ok(found)
    }
}

/// The reason that there is no scan.
enum NotScanned {
    /// Yonder keeps files of its own in this directory.
    Reserved(PathBuf),
    Failed(ScanError),
}

impl<E: Into<ScanError>> From<E> for NotScanned {
    fn from(error: E) -> Self {
        Self::Failed(error.into())
    }
}

impl Scanned {
    /// Returns the scan as it is for a server with this index. Where a problem hides an executable bit, that is
    /// the one that the server has.
    pub fn for_server(self: &Arc<Self>, server: &Index) -> Arc<Self> {
        if !self.git.has_unknown() {
            return Arc::clone(self);
        }
        let mut scan = self.scan.clone();
        let index = Arc::make_mut(&mut scan.index);
        self.git.keep_unknown(index, server);
        let digest = Digest::of(index);
        if digest == self.digest {
            // Nobody needs another index with the same content.
            return Arc::clone(self);
        }
        Arc::new(Self {
            digest,
            scan,
            change_count: self.change_count,
            git: self.git.clone(),
        })
    }

    pub fn local_files(&self) -> LocalFiles {
        let entries = self.scan.index.values();
        LocalFiles {
            count: entries.filter(|entry| **entry != Entry::Directory).count(),
            size: self.scan.size,
            has_ignore_file: self.scan.patterns.is_some(),
            left_out: self.scan.left_out.clone(),
            executable_problem: self.git.problem.clone(),
        }
    }
}

pub(super) fn scan_failed(name: &SyncName, sync: &Sync, error: &ScanError) -> CliError {
    let directory = &sync.directory;
    match error {
        ScanError::IgnoreFile(error) => CliError::new(
            "ignore-file-unusable",
            6,
            format!("could not use `.yonderignore` in `{directory}`: {error}"),
            match error {
                IgnoreFileError::Changing => "Try again when nothing writes to the file.",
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
            match error.kind() {
                io::ErrorKind::PermissionDenied => ACCESS_HINT,
                _ => "Check that you can list the directory, and try again.",
            }
            .to_owned(),
        ),
        ScanError::IgnoreFileGone => CliError::new(
            IGNORE_FILE_GONE,
            6,
            format!(
                "`.yonderignore` is gone from `{directory}`. Without it, Yonder would also copy the files \
                 that it left out, so nothing is copied for now"
            ),
            format!(
                "Put the file back. If nobody needs it any more, run `yonder flush {name} \
                 --without-ignore-file`, after which every server of the sync also gets the files that it \
                 left out."
            ),
        ),
        ScanError::NotNoted(error) => registry_unavailable(error),
        ScanError::Stopped => unreachable!("only a caller that has gone stops a scan"),
    }
}

/// Each scan changes a file of Yonder, so the next flush would send it again. The secret of the daemon and
/// the names of the servers are nothing for a server either.
pub(super) fn reserved(directory: &LocalDirectory, own: &Path) -> CliError {
    let own = escape_controls(&own.display().to_string());
    CliError::new(
        "directory-reserved",
        2,
        format!(
            "`{directory}` cannot be synced, because Yonder keeps files of its own in `{own}`, which is the \
             same directory, in it or around it"
        ),
        "Choose a directory that has nothing to do with it, such as that of one project."
            .to_owned(),
    )
}
