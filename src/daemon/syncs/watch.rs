//! Watching a sync's local directory and flushing changes automatically without a command.
//!
//! A watcher only signals that something in the local directory may have changed, and a regular flush then
//! scans the directory to find out what changed. Explicit `yonder flush` commands do not rely on the watcher
//! or automatic flushes.

use std::{
    future::pending,
    sync::{Arc, Weak},
};

use tokio::{
    select,
    sync::mpsc,
    task::JoinSet,
    time::{Instant, sleep, sleep_until},
};
use tracing::{info, warn};

use super::{Syncs, blocking, local_root_missing, scan::Seen, turns::SyncTurns};
use crate::{
    advice::start_command,
    daemon::{
        local::LocalDirectory,
        registry::{LocalKey, Sync, SyncState},
        watcher::{StartWatcher, WatchError, Watcher},
    },
    error::CliError,
    ipc::sync::Watching,
    sync::{id::Id, name::SyncName},
};

use changes::{Changes, Need};

pub mod changes;
mod copying;
pub mod history;
pub mod root;
mod schedule;
#[cfg(test)]
mod tests;

#[cfg(test)]
pub use schedule::FIRST_RETRY;
pub use schedule::{CHECK_INTERVAL, LAST_RETRY, next_retry};

/// Background watch and automatic-copying tasks for one watched sync. Dropping the set aborts them.
pub type Tasks = JoinSet<()>;

impl Syncs {
    /// Starts watches for all syncs in [`SyncState::Started`], and resumes deletions that servers still owe.
    pub async fn watch_all(self: &Arc<Self>) {
        let (keys, owed) = {
            let registry = self.registry.lock().await;
            let keys: Vec<_> = registry
                .syncs()
                .iter()
                .map(|(name, sync)| sync.key(name))
                .collect();
            (keys, registry.owed_deletions().to_vec())
        };

        self.start_deletion(self.prepare_deletion(&owed));

        for key in keys {
            let _turn = self.turn(&key.id).await;
            self.update_watch(&key).await;
        }
    }

    /// Stops the watch for `sync` so [`update_watch`](Self::update_watch) starts a fresh watch with the
    /// directory and servers currently in the registry. Only the holder of the sync's
    /// [`LoneTurn`](super::turns::LoneTurn) may call this.
    pub(super) async fn end_watch(&self, sync: &Id) {
        let running = self.watches.lock().unwrap().remove(sync);
        if let Some(mut running) = running {
            // Wait for the tasks to finish so ancestor directories are released on Windows, and so an
            // in-progress startup cannot set `Watching::On` after we set `Watching::Off` below.
            running.shutdown().await;
        }

        self.turns.of(sync).watching.send_replace(Watching::Off);
    }

    /// Starts or stops the watch for `key` to match the registry, and retries a failed watch. If the sync is
    /// no longer in the registry, also forgets its turns. Only the holder of the sync's
    /// [`LoneTurn`](super::turns::LoneTurn) may call this.
    pub(super) async fn update_watch(self: &Arc<Self>, key: &LocalKey) {
        let turns = self.turns.of(&key.id);
        let registered = self.registry.lock().await.sync(key).cloned();
        let is_registered = registered.is_some();
        let started = registered.filter(|sync| sync.state == SyncState::Started);

        if started.is_some()
            && matches!(*turns.watching.borrow(), Watching::On | Watching::Starting)
        {
            return;
        }

        self.end_watch(&key.id).await;
        turns.changes.stop();
        turns.root.close();

        let Some(sync) = started else {
            turns.forget_automatic();
            if !is_registered {
                self.turns.forget(&key.id);
            } else if self.is_directory_deleted(&key.id).await {
                // The local directory was deleted just before the watch ended, and no watch task will run to
                // handle it.
                self.start_deletion_with_directory(key.clone());
            }

            return;
        };

        turns.watching.send_replace(Watching::Starting);

        let mut tasks = Tasks::new();
        for server in sync.servers.keys() {
            let copying = copying::keep_copying(Arc::downgrade(self), key.clone(), server.clone());
            tasks.spawn(copying);
        }

        tasks.spawn(keep_watching(
            Arc::downgrade(self),
            turns,
            key.name.clone(),
            sync,
        ));

        self.watches.lock().unwrap().insert(key.id.clone(), tasks);
    }

    /// Waits until the watch for `sync` is no longer starting (it has started, failed or stopped).
    pub(super) async fn watching(&self, sync: &Id) -> Watching {
        let turns = self.turns.of(sync);
        let mut watching = turns.watching.subscribe();
        watching
            .wait_for(|watching| *watching != Watching::Starting)
            .await
            .expect("the sender outlives this")
            .clone()
    }
}

/// Watches a sync's local directory, restarting the watcher when it stops unless the directory was deleted.
async fn keep_watching(syncs: Weak<Syncs>, turns: Arc<SyncTurns>, name: SyncName, sync: Sync) {
    let mut retry = None;
    let mut last_repair = None;
    loop {
        let (needs, mut needed) = mpsc::unbounded_channel();
        let Some((start_watcher, seen)) = syncs
            .upgrade()
            .map(|syncs| (Arc::clone(&syncs.start_watcher), syncs.seen(&name, &sync)))
        else {
            return;
        };

        let started = start(start_watcher, &turns, &sync.directory, needs, seen.clone()).await;
        let error = match started {
            Ok(watcher) => {
                if turns.watching.send_replace(Watching::On) != Watching::On {
                    info!("watching {name}");
                }

                retry = None;
                keep_running(
                    watcher,
                    &turns.changes,
                    &mut needed,
                    &mut last_repair,
                    &seen,
                )
                .await
            }
            Err(error) => Some(error),
        };

        let Some(mut error) = error else {
            continue;
        };

        // Windows can report a deleted or moved directory as permission denied.
        let directory = sync.directory.clone();
        if !blocking(move || directory.is_in_place()).await {
            error = WatchError::RootGone;
        }

        let Some(syncs) = syncs.upgrade() else { return };

        // Close the directory handle while not watching so the user can unmount the drive.
        turns.root.close();
        let is_deleted = syncs.is_directory_deleted(&sync.id).await;

        turns.changes.stop();
        turns.watching.send_replace(Watching::Failed {
            error: not_watched(&name, &sync, &error),
        });

        if is_deleted {
            return syncs.start_deletion_with_directory(sync.key(&name));
        }

        drop(syncs);
        warn!("not watching {name}: {error:?}");

        let wait = schedule::next_retry(retry);
        retry = Some(wait);
        sleep(wait).await;
    }
}

/// Opens and keeps a handle to `directory` until the watch ends, unless [`WatchedRoot`](root::WatchedRoot)
/// already holds a handle or a deletion.
///
/// If the user deletes the directory after [`WatchedRoot::keep`](root::WatchedRoot::keep) accepts the handle
/// and before the watcher starts, the sync is still deleted. If the deletion happens before `keep` checks the
/// new handle, the sync is not deleted, because a file system that does not track link counts reports every
/// directory as deleted on that first check.
async fn open_root(turns: &SyncTurns, directory: &LocalDirectory) -> Result<(), WatchError> {
    if turns.root.is_closed() {
        let directory = directory.clone();
        let opened = blocking(move || directory.open())
            .await
            .map_err(|error| WatchError::Failed(error.to_string()))?;

        // Call `keep` after `.await` rather than inside `blocking`, because the blocking thread continues if
        // this task is aborted and must not store an open handle after the watch has ended.
        turns.root.keep(opened.ok_or(WatchError::RootGone)?);
    }

    Ok(())
}

/// Starts watching `directory`, sending conditions the watch task must handle to `needs`.
async fn start(
    start_watcher: Arc<StartWatcher>,
    turns: &Arc<SyncTurns>,
    directory: &LocalDirectory,
    needs: mpsc::UnboundedSender<Need>,
    seen: Seen,
) -> Result<Watcher, WatchError> {
    open_root(turns, directory).await?;

    let (turns, directory) = (Arc::clone(turns), directory.clone());
    blocking(move || {
        let sightings = seen.registry.blocking_lock().sightings().clone();
        let id = seen.key.id.clone();
        let note_ignore_file = Box::new(move || sightings.add(&id));
        turns
            .changes
            .start(directory.path(), needs, note_ignore_file);

        let changes = Arc::clone(&turns.changes);
        let on_notice = Box::new(move |notice| changes.report(notice));
        let watcher = start_watcher(directory.path(), on_notice)?;

        // `start_watcher` watches by path, so another directory could have taken the path meanwhile.
        let root = directory
            .open()
            .map_err(|error| WatchError::Failed(error.to_string()))?
            .ok_or(WatchError::RootGone)?;

        // `.yonderignore` may already have existed before the watch started.
        if let Err(error) = seen.look(&root) {
            warn!("could not record whether there is a `.yonderignore`: {error}");
        }

        // The directory may have changed before the watcher started.
        turns.changes.add();
        Ok(watcher)
    })
    .await
}

/// Handles [`Need`] requests for a running watcher until it must be restarted or fails. Returns `None` when
/// the watcher should restart immediately, or `Some` with the error if watching failed. `last_repair` records
/// the last time lost watcher events triggered a restart.
async fn keep_running(
    mut watcher: Watcher,
    changes: &Changes,
    needed: &mut mpsc::UnboundedReceiver<Need>,
    last_repair: &mut Option<Instant>,
    seen: &Seen,
) -> Option<WatchError> {
    let mut start_again_at = None;
    let mut has_lost_events = false;
    loop {
        let start_now = async {
            match start_again_at {
                Some(at) => sleep_until(at).await,
                None => pending().await,
            }
        };

        let need = select! {
            need = needed.recv() => need,
            () = start_now => {
                if has_lost_events {
                    *last_repair = Some(Instant::now());
                }
                return None;
            }
        };

        let now = Instant::now();
        let wanted = match need {
            Some(Need::Ended(error)) => return Some(error),
            None => return Some(WatchError::Failed("the file watcher stopped".to_owned())),

            Some(Need::Watches) => {
                changes.take_new_watches();
                watcher = blocking(move || {
                    watcher.finish_new_watches();
                    watcher
                })
                .await;

                // Trigger a scan to pick up changes in the new directories before their watches were
                // installed.
                changes.add();
                continue;
            }

            Some(Need::IgnoreFile) => {
                let seen = seen.clone();
                let store = move || seen.registry.blocking_lock().store_sighting(&seen.key);
                if let Err(error) = blocking(store).await {
                    // The sighting stays in memory and will be written on the next registry update.
                    warn!("could not record that there is a `.yonderignore`: {error}");
                }
                continue;
            }

            // The user may grant access to the unreadable directory at any time, and only a new watcher
            // notices that.
            Some(Need::Incomplete) => now + schedule::LAST_RETRY,
            // A new directory may have been missed and left unwatched.
            Some(Need::Lost) => {
                has_lost_events = true;
                last_repair.map_or(now, |last| now.max(last + schedule::REPAIR_INTERVAL))
            }
        };

        start_again_at = Some(start_again_at.map_or(wanted, |at: Instant| at.min(wanted)));
    }
}

/// Formats a [`CliError`] explaining why `sync` is not watched and what the user can do.
pub(super) fn not_watched(name: &SyncName, sync: &Sync, error: &WatchError) -> CliError {
    let again = format!(
        "Run `{}` to retry watching immediately. Until then, run `yonder flush {name}` to copy \
         changes.",
        start_command(name, true)
    );

    let (code, message, hint) = match error {
        WatchError::RootGone => return local_root_missing(name, sync),

        WatchError::NetworkDrive => (
            "watch-unsupported",
            "the directory is on a network drive or another system, so this machine may not be \
             notified of changes"
                .to_owned(),
            format!("Run `yonder flush {name}` after editing files to copy your changes."),
        ),

        // Both come from the open file limit.
        WatchError::TooManyDirectories | WatchError::TooManyWatchers
            if cfg!(target_os = "macos") =>
        {
            (
                "watch-limit",
                "this system does not allow Yonder to watch any more directories at the same time"
                    .to_owned(),
                format!(
                    "Stop a sync you do not need right now, because the open file limit (`ulimit \
                     -n`) has been reached. {again}"
                ),
            )
        }

        WatchError::TooManyDirectories => (
            "watch-limit",
            "the system limit on watched directories has been reached (ignored directories count \
             too)"
                .to_owned(),
            format!(
                "Raise `fs.inotify.max_user_watches` (for example with `sudo sysctl \
                 fs.inotify.max_user_watches=1048576`), or stop a sync you do not need right now. \
                 {again}"
            ),
        ),

        WatchError::TooManyWatchers => (
            "watch-limit",
            "the system limit on file watchers or open files has been reached".to_owned(),
            format!(
                "Raise `fs.inotify.max_user_instances` (for example with `sudo sysctl \
                 fs.inotify.max_user_instances=1024`), or stop a sync you do not need right now. \
                 {again}"
            ),
        ),

        WatchError::Failed(reason) => ("watch-failed", reason.clone(), again),
    };

    let directory = &sync.directory;
    let message = format!("could not watch `{directory}`: {message}");
    CliError::new(code, 6, message, hint)
}
