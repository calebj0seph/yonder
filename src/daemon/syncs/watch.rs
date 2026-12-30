//! Copying the changes of a sync without a command.
//!
//! A watcher only says that something may have changed. An ordinary flush then finds out what. `yonder flush`
//! relies on neither of the two.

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

/// What the daemon does for a watched sync. Dropping this ends it.
pub type Tasks = JoinSet<()>;

impl Syncs {
    /// Watches every sync that is started, and goes on with the deletions that servers still owe.
    pub async fn watch_all(self: &Arc<Self>) {
        let (keys, owed): (Vec<_>, _) = {
            let registry = self.registry.lock().await;
            let syncs = registry.syncs().iter();
            let keys = syncs.map(|(name, sync)| sync.key(name)).collect();
            (keys, registry.owed_deletions().to_vec())
        };
        self.start_deletion(self.prepare_deletion(&owed));
        for key in keys {
            let _turn = self.turn(&key.id).await;
            self.update_watch(&key).await;
        }
    }

    /// Ends the watch of a sync, so that [`update_watch`](Self::update_watch) starts another one with the directory
    /// and the servers that the registry has now. Only the holder of the sync's
    /// [`LoneTurn`](super::turns::LoneTurn) may call this.
    pub(super) async fn end_watch(&self, sync: &Id) {
        let running = self.watches.lock().unwrap().remove(sync);
        if let Some(mut running) = running {
            // Until this has ended, the directories above are in use on Windows. A start that is under way could also
            // set `Watching::On` after the next line.
            running.shutdown().await;
        }
        self.turns.of(sync).watching.send_replace(Watching::Off);
    }

    /// Starts or ends the watch of a sync, as the registry says, and tries one that failed again. If the sync is
    /// gone, this also forgets its turns. Only the holder of the sync's [`LoneTurn`](super::turns::LoneTurn) may
    /// call this.
    pub(super) async fn update_watch(self: &Arc<Self>, key: &LocalKey) {
        let turns = self.turns.of(&key.id);
        let sync = self.registry.lock().await.sync(key).cloned();
        let exists = sync.is_some();
        let sync = sync.filter(|sync| sync.state == SyncState::Started);
        if sync.is_some() && matches!(*turns.watching.borrow(), Watching::On | Watching::Starting) {
            return;
        }
        self.end_watch(&key.id).await;
        turns.changes.stop();
        turns.root.close();
        let Some(sync) = sync else {
            turns.forget_automatic();
            if !exists {
                self.turns.forget(&key.id);
            } else if self.is_directory_deleted(&key.id).await {
                // The directory went right before the watch ended, which nobody else will notice.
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

    /// Waits until the watch of a sync has started or failed.
    pub(super) async fn watching(&self, sync: &Id) -> Watching {
        let turns = self.turns.of(sync);
        let mut watching = turns.watching.subscribe();
        let decided = watching.wait_for(|watching| *watching != Watching::Starting);
        decided.await.expect("the sender outlives this").clone()
    }
}

/// Watches the directory of a sync, and starts again when that ends.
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
        let started = start(start_watcher, &turns, &sync.directory, needs, seen.clone());
        let error = match started.await {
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
        if let Some(mut error) = error {
            // Windows can report the end of the directory as a missing right.
            let directory = sync.directory.clone();
            if !blocking(move || directory.is_in_place()).await {
                error = WatchError::RootGone;
            }
            let Some(syncs) = syncs.upgrade() else { return };
            // The user can want to unmount the drive.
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
}

/// Keeps the directory open until the watch ends, unless it is open since the last start.
///
/// If the user deletes the directory between this and the start of the watcher, the sync is still deleted. If
/// that happens before the first look at the open directory, nothing is, because the file system could be one
/// that counts no links.
async fn open_root(turns: &SyncTurns, directory: &LocalDirectory) -> Result<(), WatchError> {
    if turns.root.is_closed() {
        let directory = directory.clone();
        let opened = blocking(move || directory.open()).await;
        let opened = opened.map_err(|error| WatchError::Failed(error.to_string()))?;
        // The thread above goes on when this task is aborted, and must not keep anything open then.
        turns.root.keep(opened.ok_or(WatchError::RootGone)?);
    }
    Ok(())
}

/// Starts to watch a directory. What the watch needs later goes to `needs`.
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
        // The watch can be one of another directory.
        let root = directory.open();
        let root = root.map_err(|error| WatchError::Failed(error.to_string()))?;
        let root = root.ok_or(WatchError::RootGone)?;
        // The file can be older than the watch.
        if let Err(error) = seen.look(&root) {
            warn!("could not note whether there is a `.yonderignore`: {error}");
        }
        // Everything can have changed before the watch.
        turns.changes.add();
        Ok(watcher)
    })
    .await
}

/// Does what a watch needs until it has to start again. Returns the reason if it does not work any more.
/// `last_repair` is the last time that lost reports were the reason to start again.
async fn keep_running(
    mut watcher: Watcher,
    changes: &Changes,
    needed: &mut mpsc::UnboundedReceiver<Need>,
    last_repair: &mut Option<Instant>,
    seen: &Seen,
) -> Option<WatchError> {
    let mut start_again = None;
    let mut has_lost = false;
    loop {
        let start_now = async {
            match start_again {
                Some(at) => sleep_until(at).await,
                None => pending().await,
            }
        };
        let need = select! {
            need = needed.recv() => need,
            () = start_now => {
                if has_lost {
                    *last_repair = Some(Instant::now());
                }
                return None;
            }
        };
        let now = Instant::now();
        let wanted = match need {
            Some(Need::Ended(error)) => return Some(error),
            None => return Some(WatchError::Failed("the watcher has ended".to_owned())),
            Some(Need::Watches) => {
                changes.take_new_watches();
                watcher = blocking(move || {
                    watcher.finish_new_watches();
                    watcher
                })
                .await;
                // Another scan finds what the watcher missed until now.
                changes.add();
                continue;
            }
            Some(Need::IgnoreFile) => {
                let seen = seen.clone();
                let store = move || seen.registry.blocking_lock().store_sighting(&seen.key);
                if let Err(error) = blocking(store).await {
                    // It stays in memory, and the next change of the registry stores it.
                    warn!("could not store that there is a `.yonderignore`: {error}");
                }
                continue;
            }
            // The user may allow access to the directory at any time, and only a new watch notices that.
            Some(Need::Incomplete) => now + schedule::LAST_RETRY,
            // A new directory may be missing in the watch.
            Some(Need::Lost) => {
                has_lost = true;
                last_repair.map_or(now, |last| now.max(last + schedule::REPAIR_INTERVAL))
            }
        };
        start_again = Some(start_again.map_or(wanted, |at: Instant| at.min(wanted)));
    }
}

/// Says why a sync is not watched, and what to do.
pub(super) fn not_watched(name: &SyncName, sync: &Sync, error: &WatchError) -> CliError {
    let again = format!(
        "`{}` tries again at once, and until then `yonder flush {name}` copies the changes.",
        start_command(name, true)
    );
    let (code, message, hint) = match error {
        WatchError::RootGone => return local_root_missing(name, sync),
        WatchError::NetworkDrive => (
            "watch-unsupported",
            "it is on a network drive or in another system, whose changes this system may not report"
                .to_owned(),
            format!("Run `yonder flush {name}` after your changes, which copies them."),
        ),
        // Both come from the limit of open files.
        WatchError::TooManyDirectories | WatchError::TooManyWatchers
            if cfg!(target_os = "macos") =>
        {
            (
                "watch-limit",
                "this system does not let Yonder watch more directories at the same time"
                    .to_owned(),
                format!(
                    "Stop a sync that nobody needs now, because the limit of open files (`ulimit \
                     -n`) allows no more. {again}"
                ),
            )
        }
        WatchError::TooManyDirectories => (
            "watch-limit",
            "this system does not let you watch more directories, and ignored ones count too"
                .to_owned(),
            format!(
                "Raise the limit `fs.inotify.max_user_watches`, for example with `sudo sysctl \
                 fs.inotify.max_user_watches=1048576`, or stop a sync that nobody needs now. \
                 {again}"
            ),
        ),
        WatchError::TooManyWatchers => (
            "watch-limit",
            "this system does not let you have more watchers or more open files".to_owned(),
            format!(
                "Raise the limit `fs.inotify.max_user_instances`, for example with `sudo \
                 sysctl fs.inotify.max_user_instances=1024`, or stop a sync that nobody needs \
                 now. {again}"
            ),
        ),
        WatchError::Failed(reason) => (
            "watch-failed",
            reason.clone(),
            again,
        ),
    };
    let directory = &sync.directory;
    let message = format!("could not watch `{directory}`: {message}");
    CliError::new(code, 6, message, hint)
}
