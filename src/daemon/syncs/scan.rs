//! Scanning the directory of a sync.

use std::{
    io,
    path::{Path, PathBuf},
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use tokio::{select, time::sleep};
use tokio_util::sync::CancellationToken;

use super::{Syncs, blocking, registry_unavailable};
use crate::{
    daemon::{
        local::{ACCESS_HINT, LocalDirectory, OpenDirectory},
        registry::{LocalKey, Registry, Sync},
    },
    error::CliError,
    ipc::sync::LocalFiles,
    sync::{
        git,
        ignore::{self, IGNORE_FILE, IgnoreFile, IgnoreFileError},
        index::{Digest, Entry, Index},
        name::SyncName,
        path::WirePath,
        scan::{Caches, Openers, Reads, Root, Scan, ScanError, Threads, forget_in_cache},
        source::is_not_found,
    },
    transport::escape_controls,
};

#[cfg(all(test, windows))]
mod tests;

/// A completed scan paired with derived data shared across commands (index digest, change count and git
/// findings), whose computation scales with the number of files.
pub struct Scanned {
    pub scan: Scan,
    pub digest: Digest,

    /// [`Changes`](super::watch::changes::Changes) count when the scan started, which the scan is guaranteed
    /// to reflect.
    pub change_count: u64,

    pub git: git::Findings,
}

/// Weak reference to the latest scan of a sync, kept while any caller still uses it.
pub struct LastScan {
    started: Instant,
    reads: Reads,
    scanned: Weak<Scanned>,
}

/// Error code when `.yonderignore` is missing after previously existing, preventing Yonder from copying
/// files it used to exclude.
pub const IGNORE_FILE_GONE: &str = "ignore-file-gone";

/// How often we close the directories of a scan's idle threads.
const CLOSE_INTERVAL: Duration = Duration::from_millis(100);

impl Syncs {
    /// Scans a sync's local directory for a command, returning `None` if the directory is no longer in place.
    ///
    /// The result includes every change completed before the call. Concurrent calls can share a scan that
    /// starts after both arrived, when its read mode satisfies both and its result is still in use. Dropping
    /// the future cancels the scan early.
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

    /// Like [`scan`](Self::scan), but for an automatic flush. Only one automatic scan runs at a time across
    /// all syncs, and it yields to command scans on the same sync before reusing their result.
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
                let _permit = self
                    .automatic_scans
                    .acquire()
                    .await
                    .expect("nothing closes the semaphore");
                self.scan_since(asked, name, sync, Reads::Changed, Threads::One)
                    .await
            };

            select! {
                () = turns.command_scans.any() => {}
                scanned = scan => return scanned,
            }
        }
    }

    /// Scans the directory, or reuses a live scan that started at or after `asked` with compatible `reads`.
    async fn scan_since(
        &self,
        asked: Instant,
        name: &SyncName,
        sync: &Sync,
        reads: Reads,
        threads: Threads,
    ) -> Result<Option<Arc<Scanned>>, CliError> {
        let turns = self.turns.of(&sync.id);
        // Move the lock into the blocking thread, because a cancelled scan can still run briefly before
        // stopping.
        let mut last = Arc::clone(&turns.scan).lock_owned().await;
        if let Some(last) = &*last
            && last.started >= asked
            && (last.reads == Reads::All || reads == Reads::Changed)
            && let Some(scanned) = last.scanned.upgrade()
        {
            return Ok(Some(scanned));
        }

        let own_directories = self.own_directories.clone();
        let directory = sync.directory.clone();
        let cache = self.cache(sync);
        let recent_lists = self.recent_lists.of(&sync.id);
        let seen = self.seen(name, sync);

        let stop = CancellationToken::new();
        let _stops_when_dropped = stop.clone().drop_guard();

        let openers = Arc::new(Openers::default());
        tokio::spawn(close_idle_until_dropped(Arc::downgrade(&openers)));

        let scanning = blocking(move || {
            let started = Instant::now();
            let changes = turns.changes.start_scan();

            let Some(root) = turns.open_root(&directory)? else {
                return Ok(None);
            };
            if let Some(own) = directory.find_overlap(&own_directories) {
                return Err(NotScanned::Reserved(own.to_owned()));
            }

            let scan_result = Scan::run(
                Root {
                    handle: root.handle(),
                    path: root.path(),
                },
                Caches {
                    files: &cache,
                    recent_lists: &recent_lists,
                },
                reads,
                threads,
                &stop,
                &openers,
                || seen.read_ignore_file(&root),
            );

            // A drive that disconnected during the scan would look like an empty directory.
            if !root.is_in_place() {
                turns.changes.report_missing_root();
                return Ok(None);
            }

            let mut scan = scan_result?;
            let git = if cfg!(windows) {
                git::read(
                    directory.display_path().as_ref(),
                    Arc::make_mut(&mut scan.index),
                    &scan.link_targets,
                )
            } else {
                git::Findings::default()
            };

            // The text of the file is the symlink's target, which is not a pattern.
            let ignore_file =
                WirePath::try_from(IGNORE_FILE.to_owned()).expect("the name is a path");
            if let Some(Entry::Symlink(_)) = scan.index.get(&ignore_file) {
                return Err(IgnoreFileError::LinkInGit.into());
            }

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

        scanning.await.map_err(|error| match error {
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

    /// Evicts `files` from the scan cache so the next scan hashes them again, because another program can
    /// replace a file's content without changing its size or modification time.
    pub(super) async fn forget_scanned(
        &self,
        sync: &Sync,
        files: Vec<WirePath>,
    ) -> Result<(), ScanError> {
        // Lock out concurrent scans so a running scan cannot overwrite the cache with stale entries.
        let last_scan = Arc::clone(&self.turns.of(&sync.id).scan).lock_owned().await;
        let cache = self.cache(sync);
        blocking(move || {
            let forgotten = forget_in_cache(&cache, &files);
            drop(last_scan);
            forgotten
        })
        .await
    }

    pub(super) fn cache(&self, sync: &Sync) -> PathBuf {
        self.caches.join(format!("{}.redb", sync.id.as_str()))
    }
}

/// Closes the directories of a scan's idle threads at every [`CLOSE_INTERVAL`] until the scan drops `openers`.
///
/// This has a task of its own, because a cancelled scan keeps running while a read waits for a network drive.
async fn close_idle_until_dropped(openers: Weak<Openers>) {
    loop {
        sleep(CLOSE_INTERVAL).await;
        let Some(openers) = openers.upgrade() else {
            return;
        };
        blocking(move || openers.close_idle()).await;
    }
}

/// Handle for recording and checking `.yonderignore` sightings for one sync in the registry.
#[derive(Clone)]
pub struct Seen {
    pub registry: Arc<tokio::sync::Mutex<Registry>>,
    pub key: LocalKey,
}

impl Seen {
    /// Records in the registry that something named `.yonderignore` exists. Call this immediately upon seeing
    /// it, because it can be removed before a scan reaches it.
    pub fn note(&self) -> Result<(), ScanError> {
        let noted = self.registry.blocking_lock().note_ignore_file(&self.key);
        noted.map_err(ScanError::NotNoted)
    }

    /// Checks whether `.yonderignore` exists in `root` and records it in the registry if so.
    pub fn look(&self, root: &OpenDirectory) -> Result<bool, ScanError> {
        match root.handle().symlink_metadata(IGNORE_FILE) {
            Err(error) if is_not_found(&error) => Ok(false),
            Err(error) => Err(ScanError::Root(error)),
            Ok(_) => self.note().map(|()| true),
        }
    }

    /// Reads `.yonderignore` from `root`. If anything with that name exists, records it in the registry
    /// first regardless of who requested the scan or whether the caller is still waiting. If the file was
    /// seen before and is now missing, returns [`ScanError::IgnoreFileGone`] before reading any excluded
    /// files.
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

/// Reason a directory could not be scanned.
enum NotScanned {
    /// The sync overlaps a directory where Yonder stores its own files.
    Reserved(PathBuf),
    Failed(ScanError),
}

impl<E: Into<ScanError>> From<E> for NotScanned {
    fn from(error: E) -> Self {
        Self::Failed(error.into())
    }
}

impl Scanned {
    /// Adapts this scan for a server with `server`'s index, keeping the server's executable bit wherever a
    /// git problem hides the local one.
    pub fn for_server(self: &Arc<Self>, server: &Index) -> Arc<Self> {
        if !self.git.has_unknown() {
            return Arc::clone(self);
        }

        let mut scan = self.scan.clone();
        let index = Arc::make_mut(&mut scan.index);
        self.git.keep_unknown(index, server, &scan.link_targets);

        let digest = Digest::of(index);
        if digest == self.digest {
            // Reuse the shared scan if keeping the server's executable bits produced the same index.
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
        ScanError::IgnoreFile(error) => CliError {
            code: "ignore-file-unusable".into(),
            message: format!("could not use `.yonderignore` in `{directory}`: {error}"),
            hint: matches!(error, IgnoreFileError::Changing).then(|| {
                "Run the command again when nothing is writing to `.yonderignore`.".to_owned()
            }),
            exit_code: 6,
        },

        ScanError::Root(error) => CliError::new(
            "local-root-unreadable",
            6,
            format!("could not read the directory `{directory}` for `{name}`: {error}"),
            match error.kind() {
                io::ErrorKind::PermissionDenied => ACCESS_HINT,
                _ => "Check that you can list the directory, then run the command again.",
            }
            .to_owned(),
        ),

        ScanError::IgnoreFileGone => CliError::new(
            IGNORE_FILE_GONE,
            6,
            format!("`.yonderignore` is missing from `{directory}`, so Yonder has stopped copying"),
            format!(
                "Restore `.yonderignore`. To continue without it, run `yonder flush {name} \
                 --without-ignore-file`, which copies the files it excluded to every server."
            ),
        ),

        ScanError::NotNoted(error) => registry_unavailable(error),
        ScanError::CacheStays(cache, error) => CliError::new(
            "state-unavailable",
            1,
            format!(
                "could not scan the directory `{directory}` for `{name}`, because Yonder can neither use nor \
                 delete its file `{}`: {error}",
                cache.display()
            ),
            "Close the program that uses this file, or delete it. Yonder creates it again."
                .to_owned(),
        ),
        ScanError::Stopped => unreachable!("only a caller that has gone stops a scan"),
    }
}

/// Returns the error when a sync overlaps one of Yonder's own directories. Scans can update Yonder's cache
/// files (which would trigger endless flushes), and the daemon secret and server list do not belong on
/// remote servers.
pub(super) fn reserved(directory: &LocalDirectory, own: &Path) -> CliError {
    let own = escape_controls(&own.display().to_string());
    CliError::new(
        "directory-reserved",
        2,
        format!(
            "`{directory}` cannot be synced because Yonder stores its own files in `{own}`, which \
             overlaps with it"
        ),
        "Choose a separate directory, such as a single project directory.".to_owned(),
    )
}
