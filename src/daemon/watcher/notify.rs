//! Watching with the `notify` crate, which uses what the operating system offers.

use std::{
    io,
    path::{Path, PathBuf},
};

use notify::{
    Config, ErrorKind, Event, EventKind, EventKindMask, RecommendedWatcher, RecursiveMode,
    Watcher as _,
    event::{CreateKind, ModifyKind, RenameMode},
};

use super::{Change, ChangeKind, Notice, OnNotice, StartWatcher, Watch, WatchError, Watcher};

#[cfg(test)]
mod tests;

/// Returns the function that watches a real directory.
pub fn watch_with_notify() -> StartWatcher {
    Box::new(|root, on_notice| {
        if is_on_network(root) {
            return Err(WatchError::NetworkDrive);
        }
        start(root, on_notice)
    })
}

/// The default also has that a directory was opened, which each scan does. Linux reports a write through a
/// memory mapping only as the end of an access that could write.
const EVENT_KINDS: EventKindMask = if cfg!(target_os = "linux") {
    EventKindMask::CORE.union(EventKindMask::ACCESS_CLOSE)
} else {
    EventKindMask::CORE
};

fn start(root: &Path, on_notice: OnNotice) -> Result<Watcher, WatchError> {
    let config = Config::default()
        .with_event_kinds(EVENT_KINDS)
        // A link can lead to a large directory outside.
        .with_follow_symlinks(false);
    let on_event = {
        let root = root.to_owned();
        move |event| {
            for notice in notices(&root, event, cfg!(target_os = "macos")) {
                on_notice(notice);
            }
        }
    };
    let mut watcher = RecommendedWatcher::new(on_event, config).map_err(|error| {
        if is_out_of_files(&error) {
            WatchError::TooManyWatchers
        } else {
            WatchError::Failed(error.to_string())
        }
    })?;
    watcher
        .watch(root, RecursiveMode::Recursive)
        .map_err(|error| describe(&error))?;
    Ok(Box::new(Watching {
        watcher,
        root: root.to_owned(),
    }))
}

struct Watching {
    watcher: RecommendedWatcher,
    root: PathBuf,
}

impl Watch for Watching {
    fn finish_new_watches(&mut self) {
        if cfg!(target_os = "linux") {
            // The thread of the watcher takes one call after another, and adds the watches for all the
            // reports that it has passed on before the next one. This path is never watched, so the call
            // does nothing and fails.
            let _ = self.watcher.unwatch(Path::new("/dev/null/unwatched"));
        }
    }
}

impl Drop for Watching {
    fn drop(&mut self) {
        // Unlike the end of the watcher, this waits until Windows can rename the directories above.
        if cfg!(windows) {
            // The watcher has already done it when the root is gone.
            let _ = self.watcher.unwatch(&self.root);
        }
    }
}

/// Translates what `notify` reports about the directory `root`.
///
/// `are_combined` says whether the system combines several changes of a path into one report without their
/// order, as macOS does. `notify` then makes an event of each of them, so a file that is gone can still seem to
/// have appeared. We therefore look whether something is at the path.
fn notices(root: &Path, event: notify::Result<Event>, are_combined: bool) -> Vec<Notice> {
    let event = match event {
        Ok(event) => event,
        Err(error) => {
            let is_below_root = error.paths.iter().any(|path| path != root);
            let is_denied = matches!(&error.kind, ErrorKind::Io(error) if error.kind() == io::ErrorKind::PermissionDenied);
            return if is_below_root && is_denied {
                vec![Notice::Incomplete]
            } else {
                vec![Notice::Ended(describe(&error))]
            };
        }
    };
    if event.need_rescan() {
        return vec![Notice::Lost];
    }
    let kind = event.kind;
    let paths = event.paths.iter().enumerate();
    let notices = paths.filter_map(|(index, place)| {
        let Ok(path) = place.strip_prefix(root) else {
            return Some(Notice::Lost);
        };
        if path.as_os_str().is_empty() {
            let is_gone = matches!(
                kind,
                EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(_))
            );
            return is_gone.then_some(Notice::Ended(WatchError::RootGone));
        }
        let kind = match kind {
            _ if are_combined && is_missing(place) => ChangeKind::Removed,
            EventKind::Create(CreateKind::Folder) => ChangeKind::NewDirectory,
            EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(RenameMode::From)) => {
                ChangeKind::Removed
            }
            // The old name comes first.
            EventKind::Modify(ModifyKind::Name(RenameMode::Both)) if index == 0 => {
                ChangeKind::Removed
            }
            // Only on Linux, a new directory is not watched at once.
            EventKind::Modify(ModifyKind::Name(_)) if cfg!(unix) && is_directory(place) => {
                ChangeKind::NewDirectory
            }
            EventKind::Modify(ModifyKind::Name(_)) => ChangeKind::Appeared,
            EventKind::Modify(_) | EventKind::Access(_) => ChangeKind::Modified,
            _ => ChangeKind::Appeared,
        };
        let path = path.to_owned();
        Some(Notice::Change(Change { path, kind }))
    });
    notices.collect()
}

fn is_missing(place: &Path) -> bool {
    let found = place.symlink_metadata();
    found.is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
}

fn is_directory(place: &Path) -> bool {
    place.symlink_metadata().is_ok_and(|found| found.is_dir())
}

fn describe(error: &notify::Error) -> WatchError {
    match &error.kind {
        ErrorKind::MaxFilesWatch => WatchError::TooManyDirectories,
        ErrorKind::PathNotFound => WatchError::RootGone,
        // This text repeats no path, unlike that of the whole error.
        ErrorKind::Io(error) => WatchError::Failed(error.to_string()),
        _ => WatchError::Failed(error.to_string()),
    }
}

#[cfg(unix)]
fn is_out_of_files(error: &notify::Error) -> bool {
    let code = rustix::io::Errno::MFILE.raw_os_error();
    matches!(&error.kind, ErrorKind::Io(error) if error.raw_os_error() == Some(code))
}

/// Windows has no limit on the number of watchers.
#[cfg(not(unix))]
fn is_out_of_files(_error: &notify::Error) -> bool {
    false
}

/// Whether a directory is on a network drive or belongs to another system, such as `\\wsl$`. `root` has no
/// links, so a drive letter of a network drive does not appear in it.
#[cfg(windows)]
pub(super) fn is_on_network(root: &Path) -> bool {
    use std::path::{Component, Prefix};

    let Some(Component::Prefix(prefix)) = root.components().next() else {
        return false;
    };
    matches!(prefix.kind(), Prefix::UNC(..) | Prefix::VerbatimUNC(..))
}

/// Whether a directory is on a file system that another machine or another system can change.
#[cfg(target_os = "linux")]
pub(super) fn is_on_network(root: &Path) -> bool {
    /// The numbers of these file systems, from `statfs(2)`.
    const SHARED: [u32; 8] = [
        0x6969,      // NFS
        0x517b,      // SMB 1, through `smbfs`
        0xff53_4d42, // SMB 1, through `cifs`
        0xfe53_4d42, // SMB 2 and later
        0x0102_1997, // 9P, as for the drives of Windows in a Linux of its own
        0x00c3_6400, // Ceph
        0x5346_414f, // AFS
        0x6573_5546, // FUSE, as for `sshfs`
    ];
    // The type is a signed number of 32 bits on some systems, and one of 64 bits on others.
    rustix::fs::statfs(root).is_ok_and(|found| SHARED.contains(&(found.f_type as u32)))
}

/// Whether a directory is on a volume that is not on a disk of this machine.
#[cfg(target_os = "macos")]
pub(super) fn is_on_network(root: &Path) -> bool {
    /// `MNT_LOCAL` from `statfs(2)`.
    const LOCAL: u32 = 0x1000;
    rustix::fs::statfs(root).is_ok_and(|found| found.f_flags & LOCAL == 0)
}

#[cfg(not(any(windows, target_os = "linux", target_os = "macos")))]
pub(super) fn is_on_network(_root: &Path) -> bool {
    false
}
