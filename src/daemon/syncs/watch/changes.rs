//! Tracking watcher reports for a sync as a change count.
//!
//! Individual paths are not queued. A scan records the count when it starts, and a server copy that matches
//! that scan only needs another flush once the count increases.

use std::{
    path::{Component, Path, PathBuf},
    sync::{Arc, Mutex},
};

use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};

use super::schedule::PAUSE;
use crate::{
    daemon::watcher::{Change, ChangeKind, Notice, WatchError},
    sync::{
        ignore::{IGNORE_FILE, Patterns},
        scan::Scan,
    },
};

#[cfg(test)]
mod tests;

#[derive(Default)]
pub struct Changes {
    count: watch::Sender<u64>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    watched: Option<Watched>,

    /// Ignore patterns from the last scan, or `None` before a scan finishes or when the patterns may have
    /// changed.
    patterns: Option<Arc<Patterns>>,

    /// Incremented whenever the ignore patterns may have changed, so a scan started earlier does not install
    /// stale patterns.
    patterns_version: u64,

    /// When something was last reported as removed, including ignored paths.
    last_removal: Option<Instant>,
}

/// Active watch state for a sync's local directory.
struct Watched {
    root: PathBuf,
    needs: mpsc::UnboundedSender<Need>,
    /// Whether a [`Need::Watches`] message is already queued for the watch task.
    needs_watches: bool,
    /// Callback that records in memory that `.yonderignore` has been seen.
    note_ignore_file: NoteIgnoreFile,
}

pub type NoteIgnoreFile = Box<dyn Fn() + Send>;

/// Action the watch task must take in response to watcher notices.
#[derive(Debug)]
pub enum Need {
    /// The watcher may still have to add watches for new directories, so changes inside them can be missed.
    Watches,
    /// Watcher events were lost, possibly including the creation of a new directory.
    Lost,
    /// A directory cannot be watched.
    Incomplete,
    /// `.yonderignore` exists, or just existed, and the sighting must be persisted to the registry.
    IgnoreFile,
    /// The watcher stopped working.
    Ended(WatchError),
}

/// Snapshot of [`Changes`] taken when a scan begins.
pub struct ScanStart {
    /// Change count at scan start, which the scan is guaranteed to reflect.
    pub count: u64,
    patterns_version: u64,
}

impl Changes {
    /// Subscribes to the change count, waking the receiver whenever it increases.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.count.subscribe()
    }

    /// Starts accepting watcher reports for `root`, sending follow-up [`Need`] actions to `needs`.
    pub fn start(
        &self,
        root: &Path,
        needs: mpsc::UnboundedSender<Need>,
        note_ignore_file: NoteIgnoreFile,
    ) {
        let mut state = self.state.lock().unwrap();
        state.forget_patterns();
        state.watched = Some(Watched {
            root: root.to_owned(),
            needs,
            needs_watches: false,
            note_ignore_file,
        });
    }

    /// Clears the active watch so [`Need`] actions are no longer sent and `.yonderignore` sightings are not
    /// noted. Subsequent `Change` and `Lost` notices still increment the change count.
    pub fn stop(&self) {
        self.state.lock().unwrap().watched = None;
    }

    /// Handles a notice from the watcher.
    pub fn report(&self, notice: Notice) {
        let need = match notice {
            Notice::Change(change) => return self.report_change(&change),
            Notice::Lost => {
                let mut state = self.state.lock().unwrap();
                state.forget_patterns();
                // Deleting a large directory can cause more reports than the system keeps.
                state.last_removal = Some(Instant::now());
                self.add();
                Need::Lost
            }
            Notice::Incomplete => Need::Incomplete,
            Notice::Ended(error) => Need::Ended(error),
        };

        self.state.lock().unwrap().need(need);
    }

    /// Counts a reported change unless it can be ruled out as irrelevant to the servers.
    fn report_change(&self, change: &Change) {
        let mut state = self.state.lock().unwrap();
        if change.kind == ChangeKind::Removed {
            state.last_removal = Some(Instant::now());
        }

        // The old ignore patterns may have filtered out a recent `NewDirectory` report, leaving its watch
        // pending.
        let can_add_watches =
            change.kind == ChangeKind::NewDirectory || can_be_ignore_file(&change.path);

        if can_be_ignore_file(&change.path) {
            state.forget_patterns();

            // `.yonderignore` may already be deleted, so the change report itself counts as a sighting. A
            // removal report does not, because it can arrive after the user ran `--without-ignore-file`.
            if change.kind != ChangeKind::Removed
                && is_ignore_file(&change.path)
                && let Some(watched) = &state.watched
            {
                (watched.note_ignore_file)();
                state.need(Need::IgnoreFile);
            }
        } else if let Some(watched) = &state.watched {
            let (root, patterns) = (watched.root.clone(), state.patterns.clone());

            // Release the lock before checking the disk so an incoming scan is not blocked.
            drop(state);
            if !matters(&root, patterns.as_deref(), change) {
                return;
            }

            state = self.state.lock().unwrap();
        }

        // Hold `state` while incrementing `count` so no scan can start between updating `state`, counting
        // the change, and queueing `Need::Watches`.
        self.add();

        if can_add_watches
            && let Some(watched) = &mut state.watched
            && !std::mem::replace(&mut watched.needs_watches, true)
        {
            state.need(Need::Watches);
        }
    }

    /// Clears the pending [`Need::Watches`] flag before `finish_new_watches` so the next relevant directory
    /// report can queue another check.
    pub fn take_new_watches(&self) {
        if let Some(watched) = &mut self.state.lock().unwrap().watched {
            watched.needs_watches = false;
        }
    }

    /// Reports to the watch task that the local directory is no longer in place. The watcher may have missed
    /// this, and does not watch changes at that path since then.
    pub fn report_missing_root(&self) {
        self.state
            .lock()
            .unwrap()
            .need(Need::Ended(WatchError::RootGone));
    }

    /// Returns when the [`PAUSE`] after the last removal ends, or `None` if it has ended. Until then, the user
    /// may be deleting the whole local directory, one file after the other.
    pub fn removals_settle_at(&self) -> Option<Instant> {
        let settled = self.state.lock().unwrap().last_removal? + PAUSE;
        (settled > Instant::now()).then_some(settled)
    }

    /// Increments the change count for an unspecified change.
    pub fn add(&self) {
        self.count.send_modify(|count| *count += 1);
    }

    pub fn start_scan(&self) -> ScanStart {
        let state = self.state.lock().unwrap();
        ScanStart {
            count: *self.count.borrow(),
            patterns_version: state.patterns_version,
        }
    }

    /// Stores the ignore patterns from `scan` for filtering later changes, unless the patterns may have
    /// changed since `start`.
    pub fn finish_scan(&self, start: &ScanStart, scan: &Scan) {
        let mut state = self.state.lock().unwrap();
        if state.patterns_version == start.patterns_version {
            state.patterns = Some(scan.patterns.clone().unwrap_or_default());
        }
    }
}

impl State {
    fn need(&self, need: Need) {
        if let Some(watched) = &self.watched {
            // The receiver is dropped when the watch task ends.
            let _ = watched.needs.send(need);
        }
    }

    fn forget_patterns(&mut self) {
        self.patterns = None;
        self.patterns_version += 1;
    }
}

/// Returns whether `path` names `.yonderignore` at the root. Windows and macOS match case-insensitively.
fn is_ignore_file(path: &Path) -> bool {
    let name = path.as_os_str();
    let ignores_case = cfg!(any(windows, target_os = "macos"));
    name == IGNORE_FILE || ignores_case && name.eq_ignore_ascii_case(IGNORE_FILE)
}

/// Returns whether a root-level `path` could refer to `.yonderignore`. Matches case-insensitively on all
/// platforms because Linux also has case-insensitive file systems, and a false positive only costs a scan.
fn can_be_ignore_file(path: &Path) -> bool {
    let mut names = path.components();
    names.next().is_some_and(|name| {
        names.next().is_none()
            && (name.as_os_str().eq_ignore_ascii_case(IGNORE_FILE) || can_be_short(name))
    })
}

/// Returns whether `name` could be a Windows 8.3 short name, such as `PROGRA~1`. Windows can report short
/// names in watcher events, and ignore patterns do not match them.
fn can_be_short(name: Component) -> bool {
    let name = name.as_os_str().as_encoded_bytes();
    let mut pairs = name.windows(2);
    cfg!(windows) && pairs.any(|pair| pair[0] == b'~' && pair[1].is_ascii_digit())
}

/// Returns whether `change` could matter to a server. When `patterns` is `None`, no path can be ruled out by
/// ignore rules.
fn matters(root: &Path, patterns: Option<&Patterns>, change: &Change) -> bool {
    let path = &*change.path;
    let is_directory_now = || {
        root.join(path)
            .symlink_metadata()
            .ok()
            .map(|found| found.is_dir())
    };

    if let Some(patterns) = patterns {
        let mut part = PathBuf::new();
        let mut names = path.components().peekable();
        while let Some(name) = names.next() {
            if can_be_short(name) {
                return true;
            }

            part.push(name);
            let as_directory = patterns.leaves_out_entry(&part, true);
            let is_left_out = if names.peek().is_some() {
                as_directory
            } else {
                let as_file = patterns.leaves_out_entry(&part, false);
                match change.kind {
                    _ if as_file == as_directory => as_file,
                    ChangeKind::NewDirectory => as_directory,
                    // The removed entry may have been the kind (directory or non-directory) that is not
                    // ignored.
                    ChangeKind::Removed => false,
                    ChangeKind::Modified | ChangeKind::Appeared => match is_directory_now() {
                        Some(true) => as_directory,
                        Some(false) => as_file,
                        // Cannot tell whether the entry was a directory, so assume it is not ignored.
                        None => false,
                    },
                }
            };
            if is_left_out {
                return false;
            }
        }
    }

    // Windows also reports a directory as modified whenever anything inside it changes, and servers do not
    // track directory attributes.
    change.kind != ChangeKind::Modified || is_directory_now() != Some(true)
}
