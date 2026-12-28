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
    daemon::{
        local::LocalDirectory,
        registry::{Sync, SyncState},
        watcher::{WatchError, Watcher},
    },
    error::CliError,
    ipc::sync::Watching,
    protocol::message::SyncKey,
    sync::{id::Id, name::SyncName},
};

use changes::{Changes, Need};

pub mod changes;
mod copying;
pub mod history;
mod schedule;
#[cfg(test)]
mod tests;

pub use schedule::{CHECK_INTERVAL, next_retry};
#[cfg(test)]
pub use schedule::{FIRST_RETRY, LAST_RETRY};

/// What the daemon does for a watched sync. Dropping this ends it.
pub type Tasks = JoinSet<()>;

impl Syncs {
    /// Watches every sync that is started.
    pub async fn watch_all(self: &Arc<Self>) {
        let keys: Vec<_> = {
            let registry = self.registry.lock().await;
            let syncs = registry.syncs().iter();
            syncs.map(|(name, sync)| sync.key(name)).collect()
        };
        for key in keys {
            let _turn = self.turn(&key.id).await;
            self.update_watch(&key).await;
        }
    }

    /// Starts or ends the watch of a sync, as the registry says, and tries one that failed again. If the sync is
    /// gone, this also forgets its turns. Only the holder of the sync's [`LoneTurn`](super::turns::LoneTurn) may
    /// call this.
    pub(super) async fn update_watch(self: &Arc<Self>, key: &SyncKey) {
        let turns = self.turns.of(&key.id);
        let sync = self.registry.lock().await.sync(key).cloned();
        let exists = sync.is_some();
        let sync = sync.filter(|sync| sync.state == SyncState::Started);
        if sync.is_some() && matches!(*turns.watching.borrow(), Watching::On | Watching::Starting) {
            return;
        }
        let running = self.watches.lock().unwrap().remove(&key.id);
        if let Some(mut running) = running {
            // Until this has ended, the directories above are in use on Windows.
            running.shutdown().await;
        }
        turns.changes.stop();
        let Some(sync) = sync else {
            turns.watching.send_replace(Watching::Off);
            turns.forget_automatic();
            if !exists {
                self.turns.forget(&key.id);
            }
            return;
        };
        turns.watching.send_replace(Watching::Starting);
        let mut tasks = Tasks::new();
        for server in &sync.servers {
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
        let Some(syncs) = syncs.upgrade() else { return };
        let seen = syncs.seen(&name, &sync);
        let started = start(&syncs, &turns, sync.directory.clone(), needs, seen.clone());
        drop(syncs);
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
            warn!("not watching {name}: {error:?}");
            turns.changes.stop();
            turns.watching.send_replace(Watching::Failed {
                error: not_watched(&name, &sync, &error),
            });
            let wait = schedule::next_retry(retry);
            retry = Some(wait);
            sleep(wait).await;
        }
    }
}

/// Starts to watch a directory. What the watch needs later goes to `needs`.
fn start(
    syncs: &Syncs,
    turns: &Arc<SyncTurns>,
    directory: LocalDirectory,
    needs: mpsc::UnboundedSender<Need>,
    seen: Seen,
) -> impl Future<Output = Result<Watcher, WatchError>> + use<> {
    let (start_watcher, turns) = (Arc::clone(&syncs.start_watcher), Arc::clone(turns));
    blocking(move || {
        if !directory.is_in_place() {
            return Err(WatchError::RootGone);
        }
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
        "Yonder tries again within {} minutes, or at once after `yonder sync start {name}`.",
        schedule::LAST_RETRY.as_secs() / 60
    );
    let (code, message, hint) = match error {
        WatchError::RootGone => return local_root_missing(name, sync),
        WatchError::NetworkDrive => (
            "watch-unsupported",
            "it is on a network drive or in another system, whose changes this system may not report"
                .to_owned(),
            format!("Run `yonder flush {name}` after your changes, which copies them."),
        ),
        WatchError::TooManyDirectories => (
            "watch-limit",
            "this system does not let you watch more directories, and ignored ones count too"
                .to_owned(),
            format!(
                "Raise the limit `fs.inotify.max_user_watches`, for example with `sudo sysctl \
                 fs.inotify.max_user_watches=1048576`, or stop a sync that nobody needs now. {again} \
                 Until then, `yonder flush {name}` copies the changes."
            ),
        ),
        WatchError::TooManyWatchers => (
            "watch-limit",
            "this system does not let you have more watchers or more open files".to_owned(),
            format!(
                "Raise the limit `fs.inotify.max_user_instances`, for example with `sudo sysctl \
                 fs.inotify.max_user_instances=1024`, or stop a sync that nobody needs now. {again} \
                 Until then, `yonder flush {name}` copies the changes."
            ),
        ),
        WatchError::Failed(reason) => (
            "watch-failed",
            reason.clone(),
            format!("{again} Until then, `yonder flush {name}` copies the changes."),
        ),
    };
    let directory = &sync.directory;
    let message = format!("could not watch `{directory}`: {message}");
    CliError::new(code, 6, message, hint)
}
