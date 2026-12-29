//! What a watcher has reported about a sync since its files were copied.
//!
//! The reports are only counted. A scan remembers the count at its start, and a copy that is equal to that
//! scan needs another one only after the count has grown.

use std::{
    path::{Component, Path, PathBuf},
    sync::{Arc, Mutex},
};

use tokio::sync::{mpsc, watch};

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
    /// The patterns of the last scan. They are `None` while there can be other ones.
    patterns: Option<Arc<Patterns>>,
    /// The number of times that the patterns can have changed.
    patterns_version: u64,
}

/// The directory, while something watches it.
struct Watched {
    root: PathBuf,
    needs: mpsc::UnboundedSender<Need>,
    /// Whether the watch task still has a [`Need::Watches`].
    needs_watches: bool,
    /// Notes in memory that there is a `.yonderignore`.
    note_ignore_file: NoteIgnoreFile,
}

pub type NoteIgnoreFile = Box<dyn Fn() + Send>;

/// Something that the watch itself needs.
#[derive(Debug)]
pub enum Need {
    /// The watcher may still have to watch new directories, so what appears in them can be missing.
    Watches,
    /// Reports were lost, and with them perhaps a new directory.
    Lost,
    /// A directory cannot be watched.
    Incomplete,
    /// There is a `.yonderignore`, or there was one a moment ago. Somebody has to store that.
    IgnoreFile,
    /// The watch does not work any more.
    Ended(WatchError),
}

/// The moment at which a scan starts.
pub struct ScanStart {
    /// The changes that the scan certainly finds.
    pub count: u64,
    patterns_version: u64,
}

impl Changes {
    /// Returns the count, which wakes the receiver when it grows.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.count.subscribe()
    }

    /// Takes reports about `root` from now on. What the watch needs goes to `needs`.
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

    /// Ignores all reports.
    pub fn stop(&self) {
        self.state.lock().unwrap().watched = None;
    }

    /// Takes a report of the watcher.
    pub fn report(&self, notice: Notice) {
        let need = match notice {
            Notice::Change(change) => return self.report_change(&change),
            Notice::Lost => {
                let mut state = self.state.lock().unwrap();
                state.forget_patterns();
                self.add();
                Need::Lost
            }
            Notice::Incomplete => Need::Incomplete,
            Notice::Ended(error) => Need::Ended(error),
        };
        self.state.lock().unwrap().need(need);
    }

    /// Counts a change, unless it cannot matter to the servers.
    fn report_change(&self, change: &Change) {
        let mut state = self.state.lock().unwrap();
        // The old patterns can have hidden the report of a new directory.
        let can_add_watches =
            change.kind == ChangeKind::NewDirectory || can_be_ignore_file(&change.path);
        if can_be_ignore_file(&change.path) {
            state.forget_patterns();
            // The file can be gone already, so the report itself counts. A report that it has gone does not,
            // because that can arrive after the user has used `--without-ignore-file`.
            if change.kind != ChangeKind::Removed
                && is_ignore_file(&change.path)
                && let Some(watched) = &state.watched
            {
                (watched.note_ignore_file)();
                state.need(Need::IgnoreFile);
            }
        } else if let Some(watched) = &state.watched {
            let (root, patterns) = (watched.root.clone(), state.patterns.clone());
            // A look at the disk must not hold up a scan that starts.
            drop(state);
            if !matters(&root, patterns.as_deref(), change) {
                return;
            }
            state = self.state.lock().unwrap();
        }
        // Under the lock, so that no scan starts in between.
        self.add();
        if can_add_watches
            && let Some(watched) = &mut state.watched
            && !std::mem::replace(&mut watched.needs_watches, true)
        {
            state.need(Need::Watches);
        }
    }

    /// Notes that the watch task waits for the watches of all directories that were reported until now.
    pub fn take_new_watches(&self) {
        if let Some(watched) = &mut self.state.lock().unwrap().watched {
            watched.needs_watches = false;
        }
    }

    /// Notes that a scan did not find the directory in its place. The watcher can have missed that, and does
    /// not watch what has changed there since then.
    pub fn report_missing_root(&self) {
        self.state
            .lock()
            .unwrap()
            .need(Need::Ended(WatchError::RootGone));
    }

    /// Counts a change of which nothing is known.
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

    /// Judges the next changes by a scan, unless the patterns can have changed since it started.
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
            // The other end has gone when the watch ends anyway.
            let _ = watched.needs.send(need);
        }
    }

    fn forget_patterns(&mut self) {
        self.patterns = None;
        self.patterns_version += 1;
    }
}

/// Whether a path is that of `.yonderignore`. Windows and macOS ignore the capitalisation.
fn is_ignore_file(path: &Path) -> bool {
    let name = path.as_os_str();
    let ignores_case = cfg!(any(windows, target_os = "macos"));
    name == IGNORE_FILE || ignores_case && name.eq_ignore_ascii_case(IGNORE_FILE)
}

/// Whether a path at the root can lead to `.yonderignore`. Linux has file systems too that ignore the
/// capitalisation, and a wrong yes only costs a scan.
fn can_be_ignore_file(path: &Path) -> bool {
    let mut names = path.components();
    names.next().is_some_and(|name| {
        names.next().is_none()
            && (name.as_os_str().eq_ignore_ascii_case(IGNORE_FILE) || can_be_short(name))
    })
}

/// Whether a name can be a short one, such as `PROGRA~1`. Windows can report these, and no pattern is
/// about them.
fn can_be_short(name: Component) -> bool {
    let name = name.as_os_str().as_encoded_bytes();
    let mut pairs = name.windows(2);
    cfg!(windows) && pairs.any(|pair| pair[0] == b'~' && pair[1].is_ascii_digit())
}

/// Whether a change can matter to a server. Without patterns, nobody knows what they leave out.
fn matters(root: &Path, patterns: Option<&Patterns>, change: &Change) -> bool {
    let path = &*change.path;
    let is_directory_now = || {
        let found = root.join(path).symlink_metadata();
        found.ok().map(|found| found.is_dir())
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
                    // It can have been the kind of thing that the server has.
                    ChangeKind::Removed => false,
                    ChangeKind::Modified | ChangeKind::Appeared => match is_directory_now() {
                        Some(true) => as_directory,
                        Some(false) => as_file,
                        // Nobody knows what it was.
                        None => false,
                    },
                }
            };
            if is_left_out {
                return false;
            }
        }
    }
    // Windows reports every change in a directory as one of the directory too, and no server gets the
    // attributes of a directory.
    change.kind != ChangeKind::Modified || is_directory_now() != Some(true)
}
