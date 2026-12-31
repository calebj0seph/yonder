//! Directory watching backed by the `notify` crate and the operating system's native watcher API.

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
use crate::sync::source::is_not_found;

#[cfg(test)]
mod tests;

/// Returns a [`StartWatcher`] that watches real directories with `notify`.
pub fn watch_with_notify() -> StartWatcher {
    Box::new(|root, on_notice| {
        if is_on_network(root) {
            return Err(WatchError::NetworkDrive);
        }

        start(root, on_notice)
    })
}

/// Event kinds requested from `notify`. The crate's default mask includes directory-open events, which every
/// scan triggers. On Linux, `ACCESS_CLOSE` is added because writes through a memory mapping are reported
/// only when a file opened for writing is closed.
const EVENT_KINDS: EventKindMask = if cfg!(target_os = "linux") {
    EventKindMask::CORE.union(EventKindMask::ACCESS_CLOSE)
} else {
    EventKindMask::CORE
};

fn start(root: &Path, on_notice: OnNotice) -> Result<Watcher, WatchError> {
    let config = Config::default()
        .with_event_kinds(EVENT_KINDS)
        // Do not follow symlinks, which can point to large directories outside the sync.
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
            // The watcher thread handles commands sequentially after installing watches for all events it
            // has already forwarded. Calling `unwatch` on an unwatched path acts as a barrier that does
            // nothing and returns an error once those watches are in place.
            let _ = self.watcher.unwatch(Path::new("/dev/null/unwatched"));
        }
    }
}

impl Drop for Watching {
    fn drop(&mut self) {
        // Unlike dropping the watcher directly, calling `unwatch` waits until Windows releases the handle so
        // ancestor directories can be renamed.
        if cfg!(windows) {
            // Ignore errors because the watcher has already unwatched the root if it disappeared.
            let _ = self.watcher.unwatch(&self.root);
        }
    }
}

/// Translates a `notify` event for `root` into Yonder [`Notice`] values.
///
/// `are_combined` indicates whether the operating system coalesces multiple changes to one path into a
/// single report without preserving their order, as macOS does. `notify` splits such a report into separate
/// events, so a deleted entry can still arrive as an appearance. We therefore check whether anything still
/// exists at the path.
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

    let notice = |(index, place): (usize, &PathBuf)| {
        let Ok(path) = place.strip_prefix(root) else {
            return Some(Notice::Lost);
        };

        if path.as_os_str().is_empty() {
            let is_gone = matches!(
                event.kind,
                EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(_))
            );
            return is_gone.then_some(Notice::Ended(WatchError::RootGone));
        }

        let kind = change_kind(event.kind, place, index == 0, are_combined);
        let path = path.to_owned();
        Some(Notice::Change(Change { path, kind }))
    };

    event.paths.iter().enumerate().filter_map(notice).collect()
}

/// Returns the kind of change that an event reports for `place`, one of the event's paths. `are_combined` has
/// the same meaning as in [`notices`].
fn change_kind(
    event_kind: EventKind,
    place: &Path,
    is_first_path: bool,
    are_combined: bool,
) -> ChangeKind {
    match event_kind {
        _ if are_combined && is_missing(place) => ChangeKind::Removed,
        // Windows also reports a link to a directory as a new folder.
        EventKind::Create(CreateKind::Folder) if cfg!(unix) || is_directory(place) => {
            ChangeKind::NewDirectory
        }
        EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(RenameMode::From)) => {
            ChangeKind::Removed
        }
        // The old name comes first.
        EventKind::Modify(ModifyKind::Name(RenameMode::Both)) if is_first_path => {
            ChangeKind::Removed
        }
        // Only on Linux is a new directory not watched immediately.
        EventKind::Modify(ModifyKind::Name(_)) if cfg!(unix) && is_directory(place) => {
            ChangeKind::NewDirectory
        }
        EventKind::Modify(ModifyKind::Name(_)) => ChangeKind::Appeared,
        EventKind::Modify(_) | EventKind::Access(_) => ChangeKind::Modified,
        _ => ChangeKind::Appeared,
    }
}

fn is_missing(place: &Path) -> bool {
    place
        .symlink_metadata()
        .is_err_and(|error| is_not_found(&error))
}

fn is_directory(place: &Path) -> bool {
    place.symlink_metadata().is_ok_and(|found| found.is_dir())
}

fn describe(error: &notify::Error) -> WatchError {
    match &error.kind {
        ErrorKind::MaxFilesWatch => WatchError::TooManyDirectories,
        ErrorKind::PathNotFound => WatchError::RootGone,
        // Format the inner `io::Error` directly so the message does not repeat the path.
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

/// Returns whether `root` is on a network drive or another system, such as `\\wsl$`. Because `root` is
/// canonicalised without symlinks, a mapped network drive appears as a UNC path rather than a drive letter.
#[cfg(windows)]
pub(super) fn is_on_network(root: &Path) -> bool {
    use std::path::{Component, Prefix};

    let Some(Component::Prefix(prefix)) = root.components().next() else {
        return false;
    };
    matches!(prefix.kind(), Prefix::UNC(..) | Prefix::VerbatimUNC(..))
}

/// Returns whether `root` is on a network or shared file system that another machine or system can change.
#[cfg(target_os = "linux")]
pub(super) fn is_on_network(root: &Path) -> bool {
    /// File system magic numbers from `statfs(2)`.
    const SHARED: [u32; 8] = [
        0x6969,      // NFS
        0x517b,      // SMB 1, through `smbfs`
        0xff53_4d42, // SMB 1, through `cifs`
        0xfe53_4d42, // SMB 2 and later
        0x0102_1997, // 9P, such as Windows drives mounted in a separate Linux environment
        0x00c3_6400, // Ceph
        0x5346_414f, // AFS
        0x6573_5546, // FUSE, such as `sshfs`
    ];

    // `f_type` is signed 32-bit on some Linux targets and 64-bit on others.
    rustix::fs::statfs(root).is_ok_and(|found| SHARED.contains(&(found.f_type as u32)))
}

/// Returns whether `root` is on a non-local volume.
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
