//! Applying changes to a sync's files and its index.
//!
//! A path in the index belongs to Yonder, so Yonder replaces or deletes the file, link or directory there.
//! Any path not in the index belongs to someone else. The steps below run in this order so that this
//! ownership rule stays true even if an error or an interruption stops the work halfway:
//!
//! 1. The new files are already complete in the staging directory before [`apply`] starts.
//! 2. We check whether each change is allowed.
//! 3. We delete the files and directories that have to be removed, and wait until the deletions are on
//!    disk. The index on disk still holds those paths at this point, so an interruption never leaves one
//!    of Yonder's files without its record. We also create new directories and change the modes of files
//!    that keep their content.
//! 4. We write all changes to the index, including which staged files are waiting to be moved, and wait
//!    until the index update is on disk.
//! 5. We move each staged file to its destination. If a move fails, the index already has the new record
//!    for that path, so the caller has to correct the index with [`Applied::corrections`]. If an
//!    interruption stops this step, the files that are still in the staging directory never reached their
//!    destinations, and `Records::open_sync` corrects the records of their paths.

use std::{
    collections::HashSet,
    io::{self, ErrorKind},
};

use cap_std::fs::Dir;

use super::{
    directory::{Obstacle, ObstacleKind, Place, Position, SyncDirectory},
    index::{Entries, IndexError, Record, Seen, ServerIndex, Unplaced},
    staging::{Staged, Staging},
    system::{self, Kind, Status, flush_directory, is_disk_full, with_executable},
};
use crate::{
    protocol::{
        change::{FailedPath, FailureReason, Put, Removal},
        message::Failure,
    },
    sync::{
        index::{Entry, Executable},
        path::WirePath,
    },
};

#[cfg(test)]
use crate::test_moments::{self, Moment};
#[cfg(test)]
use std::path::Path;

#[cfg(test)]
pub mod tests;

/// Yonder may have created the blocking file itself, because macOS treats `file` and `File` as the same name.
const FILE_IN_THE_WAY: &str = "something else is already at this path";

const CHANGED_IN_THE_WAY: &str =
    "this path was modified on the server while `.yonderignore` excluded it";

const DIRECTORY_IN_THE_WAY: &str =
    "a directory that Yonder did not create, or that still contains something else";

const MOUNT_IN_THE_WAY: &str = "something is mounted at this path";

/// A file, link or directory that the client wants at a path.
#[derive(Debug)]
pub struct New {
    pub path: WirePath,
    pub entry: Entry,
    /// `None` for a directory, or for a file whose content is already at the path.
    pub staged: Option<Staged>,
}

impl New {
    pub fn of(put: &Put, staged: Option<Staged>) -> Self {
        Self {
            path: put.path.clone(),
            entry: put.entry,
            staged,
        }
    }
}

#[derive(Default)]
pub struct Applied {
    pub failed: Vec<FailedPath>,

    /// Paths where we undid an edit made outside Yonder.
    pub overwritten: Vec<WirePath>,

    /// Index corrections for paths where moving the staged file failed. Until the index has these
    /// corrections, it marks those paths as Yonder's even when someone else's file is there.
    pub corrections: Vec<Correction>,

    /// Staged files for the paths in `corrections`. Their presence in the staging directory tells recovery
    /// that the moves failed, so these files must stay until the index has the corrections.
    pub unused: Vec<Staged>,

    /// Records with `seen` metadata for files that are in place. They only speed up future checks, so the
    /// change is complete without them.
    pub confirmed: Vec<Correction>,
}

/// A path paired with the index record to restore, or `None` to remove the path's record.
pub type Correction = (WirePath, Option<Record>);

/// An approved entry together with how to place it after recording it in the index.
struct Planned {
    new: New,
    decision: Decision,
}

impl Planned {
    /// Returns the pending move the index must store until the staged file is in place, or `None` when no
    /// staged file is moved.
    fn unplaced(&self) -> Option<Unplaced> {
        let Decision {
            placement,
            previous,
            ..
        } = self.decision;
        if let Placement::Keep { .. } | Placement::Adopt = placement {
            return None;
        }

        Some(Unplaced {
            staged: self.new.staged.as_ref()?.name.clone(),
            path: self.new.path.clone(),
            previous,
        })
    }
}

struct Decision {
    placement: Placement,
    /// The index record to go back to if placement fails, or `None` to have no record then.
    previous: Option<Record>,
    /// Whether applying this change undoes an edit made outside Yonder.
    is_undoing: bool,
}

#[derive(Clone, Copy)]
enum Placement {
    /// Whatever is at the destination stays. Usually it already has the content we want, and keeping the
    /// file preserves its timestamps, so a build does not mistake it for a new one. When the client only
    /// changes the executable bit, other edits on the server stay as well.
    Keep {
        /// New mode to set on the file, if its permissions need to change.
        mode: Option<u32>,
        /// Metadata from an earlier verified read of the file, if we have it.
        seen: Option<Seen>,
    },

    /// The destination already has a file with the expected content, so Yonder adopts that file. Setting
    /// its executable bit requires replacing the file, so the new record leaves the executable bit
    /// unspecified.
    Adopt,

    /// Nothing exists at the destination yet, and the path is not Yonder's until our entry is in place.
    Create,

    /// The path already belongs to Yonder, or we have a forgotten record of what is there. When both the
    /// existing entry and its replacement are files, the replacement starts from the existing file's mode.
    Replace {
        mode: Option<u32>,
        /// Metadata of a forgotten file or link when we compared its content with the record.
        forgotten: Option<Seen>,
    },
}

/// Applies `removals` (in descending path order) and `new` (in ascending path order) to the sync directory
/// and index.
///
/// An error means that the index is unusable or that the disk failed. The index then contains either all
/// of the changes or none.
pub fn apply(
    directory: &SyncDirectory,
    index: &ServerIndex,
    staging: &Staging,
    removals: &[Removal],
    new: Vec<New>,
) -> Result<Applied, IndexError> {
    let mut failures = Failures::default();
    let mut overwritten = Vec::new();

    let to_move = index.change(|entries| {
        let mut deleted = Vec::new();
        // Each `Position` keeps the directories along its path open, so drop it before starting the next.
        let mut position = directory.position();
        for removal in removals {
            match remove(&mut position, entries, removal, &mut overwritten)? {
                Ok(true) => deleted.push(removal.path().clone()),
                Ok(false) => {}
                Err(failure) => failures.add(failure),
            }
        }
        drop(position);

        let mut to_move: Vec<Planned> = Vec::new();
        let mut unplaced = Vec::new();
        let mut position = directory.position();
        for new in new {
            #[cfg(test)]
            reach(directory, Moment::Uncommitted);

            if failures.cover(&new.path) {
                discard(staging, new.staged.as_ref());
                continue;
            }

            let decided = plan(
                &mut position,
                entries,
                &new,
                staging,
                &mut deleted,
                &mut overwritten,
            )?;
            let decision = match decided {
                Ok(decision) => decision,
                Err(failure) => {
                    discard(staging, new.staged.as_ref());
                    failures.add(failure);
                    continue;
                }
            };

            let record = match (decision.placement, new.entry) {
                (Placement::Keep { seen, .. }, entry) => Record { entry, seen },
                (Placement::Adopt, Entry::File { content, .. }) => {
                    Record::unread(Entry::file(content))
                }
                (_, entry) => Record::unread(entry),
            };
            entries.set(&new.path, Some(&record))?;

            let one = Planned { new, decision };
            if let Some(note) = one.unplaced() {
                unplaced.push(note);
                to_move.push(one);
                continue;
            }

            // Without a staged file, nothing would show after an index commit that this directory creation
            // or mode change did not happen. Applying it before the commit means an interruption leaves
            // only the directory or mode without its record, which the client then asks for again.
            match place(&mut position, staging, &one) {
                Ok(()) => finish(one, &mut failures, &mut overwritten),
                Err(failure) => {
                    entries.correct(&one.new.path, one.decision.previous.as_ref())?;
                    failures.add(failure);
                }
            }
        }
        drop(position);

        flush_deletions(directory, &deleted)?;
        if !unplaced.is_empty() {
            entries.set_unplaced(&unplaced)?;
        }

        #[cfg(test)]
        reach(directory, Moment::Uncommitted);
        Ok(to_move)
    })?;

    let mut corrections = Vec::new();
    let mut unused = Vec::new();
    let mut position = directory.position();
    for one in to_move {
        #[cfg(test)]
        reach(directory, Moment::Between);

        match place(&mut position, staging, &one) {
            Ok(()) => finish(one, &mut failures, &mut overwritten),
            Err(failure) => {
                failures.add(failure);
                corrections.push((one.new.path, one.decision.previous));
                unused.extend(one.new.staged);
            }
        }
    }

    #[cfg(test)]
    reach(directory, Moment::Between);

    Ok(Applied {
        failed: failures.failed,
        overwritten,
        corrections,
        unused,
        confirmed: Vec::new(),
    })
}

#[cfg(test)]
pub fn reach(directory: &SyncDirectory, moment: Moment) {
    test_moments::reach(Path::new(directory.name.as_str()), moment);
}

/// Records the side effects of a completed change: a follow-up failure when an adopted file still needs a
/// replacement for its executable bit, and the path in `overwritten` when we undid an external edit.
fn finish(one: Planned, failures: &mut Failures, overwritten: &mut Vec<WirePath>) {
    if let Placement::Adopt = one.decision.placement {
        failures.add(needs_new_file(&one.new.path));
    }

    if one.decision.is_undoing {
        overwritten.push(one.new.path);
    }
}

#[derive(Default)]
struct Failures {
    failed: Vec<FailedPath>,
    paths: HashSet<String>,
}

impl Failures {
    fn add(&mut self, failure: FailedPath) {
        if self.paths.insert(failure.path.as_str().to_owned()) {
            self.failed.push(failure);
        }
    }

    /// Returns whether `path` or any of its parent directories has already failed.
    fn cover(&self, path: &WirePath) -> bool {
        !self.paths.is_empty() && path.with_parents().any(|part| self.paths.contains(part))
    }
}

fn discard(staging: &Staging, staged: Option<&Staged>) {
    if let Some(staged) = staged {
        staging.discard(staged);
    }
}

/// Deletes the file, link or empty directory at `removal`'s path unless the path is only being forgotten,
/// then removes the path's record from the index. Returns `true` if anything was deleted from disk.
fn remove(
    position: &mut Position<'_>,
    entries: &mut Entries<'_>,
    removal: &Removal,
    overwritten: &mut Vec<WirePath>,
) -> Result<Result<bool, FailedPath>, IndexError> {
    let path = removal.path();
    let Some(record) = entries.get(path)? else {
        // Without a record, any file at this path belongs to someone else.
        return Ok(Ok(false));
    };

    if entries.has_any_in(path)? {
        let reason = "the directory still contains synced entries";
        return Ok(Err(failed(path, reason.to_owned())));
    }

    let deleted = match removal {
        Removal::Remove(_) => delete(position, path, &record, overwritten),
        Removal::Forget(_) => Ok(false),
    };
    if deleted.is_ok() {
        let is_kept = matches!(removal, Removal::Forget(_));
        entries.set_forgotten(path, is_kept.then_some(&record))?;
        entries.set(path, None)?;
    }

    Ok(deleted)
}

/// Deletes the file, link or directory at a path Yonder owns, leaving a directory in place if it is not
/// empty or is a mount point. Returns `true` if a file, link or directory was removed from disk.
fn delete(
    position: &mut Position<'_>,
    path: &WirePath,
    record: &Record,
    overwritten: &mut Vec<WirePath>,
) -> Result<bool, FailedPath> {
    let place = match position.find(path) {
        Ok(place) => place,
        // If an ancestor directory is missing or was replaced, our target inside it is already gone.
        Err(Obstacle {
            kind: ObstacleKind::Missing | ObstacleKind::NotADirectory,
            ..
        }) => return Ok(false),
        Err(obstacle) => return Err(obstacle.into()),
    };

    match place.found {
        None => Ok(false),
        Some(found) if found.kind == Kind::Directory => {
            let is_deleted = !place.is_mount_point && delete_empty(place.parent, path)?;
            if is_deleted && record.entry != Entry::Directory {
                overwritten.push(path.clone());
            }
            Ok(is_deleted)
        }
        Some(_) if place.is_mount_point => Err(blocked(path, MOUNT_IN_THE_WAY)),
        Some(found) => {
            let is_changed = has_changed(&place, path, &found, record)
                || found.kind == Kind::File && !found.is_executable_as(record.entry.executable());
            delete_file(place.parent, path)?;
            if is_changed {
                overwritten.push(path.clone());
            }
            Ok(true)
        }
    }
}

fn delete_file(parent: &Dir, path: &WirePath) -> Result<(), FailedPath> {
    match parent.remove_file(path.name()) {
        Err(error) if error.kind() != ErrorKind::NotFound => {
            Err(failed(path, format!("could not delete the entry: {error}")))
        }
        _ => Ok(()),
    }
}

fn delete_empty(parent: &Dir, path: &WirePath) -> Result<bool, FailedPath> {
    match parent.remove_dir(path.name()) {
        Ok(()) => Ok(true),
        Err(error) => match error.kind() {
            ErrorKind::DirectoryNotEmpty | ErrorKind::ResourceBusy => Ok(false),
            _ => Err(failed(
                path,
                format!("could not delete the directory: {error}"),
            )),
        },
    }
}

/// Flushes the parent directories of deleted paths to disk so the deletions survive a power cut. Otherwise
/// a deleted file could reappear after its record has been removed from the index.
fn flush_deletions(directory: &SyncDirectory, deleted: &[WirePath]) -> io::Result<()> {
    let mut flushed = HashSet::new();
    let mut position = directory.position();

    for path in deleted {
        if !flushed.insert(path.parent()) {
            continue;
        }

        match position.find(path) {
            Ok(place) => flush_directory(place.parent)?,
            Err(Obstacle {
                kind: ObstacleKind::Error(error),
                ..
            }) => return Err(error),
            // The parent directory was deleted too, so it is also in `deleted`.
            Err(_) => {}
        }
    }

    Ok(())
}

/// Checks whether `new` can be placed at its path, clearing an existing file or empty directory when
/// `place` cannot replace it directly. Returns the placement decision and the record to restore on failure.
fn plan(
    position: &mut Position<'_>,
    entries: &mut Entries<'_>,
    new: &New,
    staging: &Staging,
    deleted: &mut Vec<WirePath>,
    overwritten: &mut Vec<WirePath>,
) -> Result<Result<Decision, FailedPath>, IndexError> {
    let New { path, entry, .. } = new;

    if let Some(parent) = path.parent()
        && entries.get(&parent)?.map(|record| record.entry) != Some(Entry::Directory)
    {
        let reason = "the directory is not part of the sync";
        return Ok(Err(failed(&parent, reason.to_owned())));
    }

    let previous = entries.get(path)?;
    let was_directory = previous.is_some_and(|record| record.entry == Entry::Directory);
    if was_directory && *entry != Entry::Directory {
        let reason = "the client did not remove the directory first";
        return Ok(Err(failed(path, reason.to_owned())));
    }

    if new.staged.is_none() && *entry != Entry::Directory {
        return Ok(plan_mode(position, new, previous));
    }

    let is_ours = previous.is_some();
    let nothing_there = Decision {
        placement: if is_ours {
            Placement::Replace {
                mode: None,
                forgotten: None,
            }
        } else {
            Placement::Create
        },
        previous,
        is_undoing: is_ours,
    };

    let place = match position.find(path) {
        Ok(place) => place,
        Err(Obstacle {
            kind: ObstacleKind::Missing,
            ..
        }) => return Ok(Ok(nothing_there)),
        Err(obstacle) => return Ok(Err(obstacle.into())),
    };
    let Some(found) = place.found else {
        return Ok(Ok(nothing_there));
    };

    let is_directory = found.kind == Kind::Directory;
    if is_directory && *entry == Entry::Directory {
        return Ok(Ok(Decision {
            placement: Placement::Keep {
                mode: None,
                seen: None,
            },
            previous,
            is_undoing: false,
        }));
    }

    if place.is_mount_point {
        return Ok(Err(blocked(path, MOUNT_IN_THE_WAY)));
    }

    let Some(record) = previous else {
        return plan_unowned(&place, &found, new, entries, staging, deleted);
    };

    let executable = entry.executable();
    let changed_mode = found.changed_mode(executable);
    let can_keep = changed_mode.is_none() || found.has_own_mode;

    let has_wanted_content = record.entry.has_content_of(entry);
    let known = if has_wanted_content && !can_keep {
        // We are replacing the file only to change its mode, so force a content check to report any edit
        // that preserved the file's size and modification time.
        Record::unread(record.entry)
    } else {
        record
    };

    let is_changed_on_disk = has_changed(&place, path, &found, &known);
    let is_undoing_mode = undoes_mode(&found, &record, executable);
    let are_files = found.kind == Kind::File && matches!(entry, Entry::File { .. });
    if are_files && can_keep && !is_changed_on_disk && has_wanted_content {
        discard(staging, new.staged.as_ref());
        return Ok(Ok(Decision {
            placement: Placement::Keep {
                mode: changed_mode,
                seen: record.seen,
            },
            // If the mode cannot be changed, we have to check the content again before the next attempt.
            previous: Some(Record::unread(record.entry)),
            is_undoing: is_undoing_mode,
        }));
    }

    let is_undoing = is_changed_on_disk || is_undoing_mode;
    if !is_directory && *entry != Entry::Directory {
        return Ok(Ok(Decision {
            placement: Placement::Replace {
                mode: replacement_mode(&found, entry),
                forgotten: None,
            },
            previous,
            is_undoing,
        }));
    }

    if let Err(failure) = clear(place.parent, path, is_directory) {
        return Ok(Err(failure));
    }
    deleted.push(path.clone());
    if is_undoing {
        overwritten.push(path.clone());
    }

    // The old entry is gone, so there is no previous record to restore if creation fails.
    Ok(Ok(Decision {
        placement: Placement::Create,
        previous: None,
        is_undoing: false,
    }))
}

/// Plans how to place `new` where something exists that Yonder does not own. Only an entry that still
/// matches its forgotten record is replaced or deleted.
fn plan_unowned(
    place: &Place<'_>,
    found: &Status,
    new: &New,
    entries: &mut Entries<'_>,
    staging: &Staging,
    deleted: &mut Vec<WirePath>,
) -> Result<Result<Decision, FailedPath>, IndexError> {
    let New { path, entry, .. } = new;
    let is_directory = found.kind == Kind::Directory;

    // Someone else's empty directory can now sit at the path of a forgotten file.
    let forgotten = entries.get_forgotten(path)?.filter(|record| {
        let was_directory = record.entry == Entry::Directory;
        was_directory == is_directory
    });

    let can_have_same_content =
        |staged: &Staged| found.kind != Kind::File || staged.size == found.size;
    let is_worth_reading =
        forgotten.is_some() || new.staged.as_ref().is_some_and(can_have_same_content);
    let existing_entry = if is_worth_reading {
        match read_unowned(place, path, found, forgotten.as_ref()) {
            Ok(read) => read,
            Err(failure) => return Ok(Err(failure)),
        }
    } else {
        None
    };

    let executable = entry.executable();
    let is_undoing = forgotten.is_some_and(|record| undoes_mode(found, &record, executable));

    if existing_entry.is_some_and(|there| there.has_content_of(entry)) {
        discard(staging, new.staged.as_ref());

        let changed_mode = found.changed_mode(executable);
        let can_keep = changed_mode.is_none() || found.has_own_mode;
        let placement = if can_keep {
            Placement::Keep {
                mode: changed_mode,
                seen: None,
            }
        } else {
            Placement::Adopt
        };

        return Ok(Ok(Decision {
            placement,
            previous: None,
            // With `Adopt`, the mode only changes when a later attempt replaces the file.
            is_undoing: is_undoing && can_keep,
        }));
    }

    let Some(record) = forgotten else {
        let reason = if is_directory {
            DIRECTORY_IN_THE_WAY
        } else {
            FILE_IN_THE_WAY
        };
        return Ok(Err(blocked(path, reason)));
    };

    let has_forgotten_content =
        existing_entry.is_some_and(|there| there.has_content_of(&record.entry));
    if !is_directory && !has_forgotten_content {
        return Ok(Err(blocked(path, CHANGED_IN_THE_WAY)));
    }

    if !is_directory && *entry != Entry::Directory {
        return Ok(Ok(Decision {
            placement: Placement::Replace {
                mode: replacement_mode(found, entry),
                forgotten: Some(found.into()),
            },
            previous: None,
            is_undoing,
        }));
    }

    if let Err(failure) = clear(place.parent, path, is_directory) {
        return Ok(Err(failure));
    }
    deleted.push(path.clone());
    entries.set_forgotten(path, None)?;

    Ok(Ok(Decision {
        placement: Placement::Create,
        previous: None,
        is_undoing,
    }))
}

/// Returns the mode for a file that replaces the file `found`, or `None` when either of them is not a file
/// or the platform has no Unix permissions.
fn replacement_mode(found: &Status, entry: &Entry) -> Option<u32> {
    if found.kind != Kind::File || !matches!(entry, Entry::File { .. }) {
        return None;
    }

    // Yonder needs read permission later to detect external changes to the file.
    found
        .mode
        .map(|mode| with_executable(mode | 0o400, entry.executable()))
}

/// Deletes a file or empty directory that Yonder owns or has a forgotten record of, because a rename cannot
/// replace a file with a directory or a directory with a file.
fn clear(parent: &Dir, path: &WirePath, is_directory: bool) -> Result<(), FailedPath> {
    if !is_directory {
        return delete_file(parent, path);
    }

    if delete_empty(parent, path)? {
        Ok(())
    } else {
        Err(blocked(path, DIRECTORY_IN_THE_WAY))
    }
}

/// Plans an in-place change to a file's executable bit when the client sends no new content.
///
/// Any other edits on the server stay untouched, because the client only asked to change executability. The
/// record keeps the file's earlier `Seen` metadata so the next check still detects those edits.
fn plan_mode(
    position: &mut Position<'_>,
    new: &New,
    previous: Option<Record>,
) -> Result<Decision, FailedPath> {
    let New { path, entry, .. } = new;

    let record = previous.filter(|record| record.entry.has_content_of(entry));
    let Some(record) = record else {
        let reason = "the server does not have the file's content";
        return Err(failed(path, reason.to_owned()));
    };

    let place = match position.find(path) {
        Ok(place) => Some(place).filter(|place| !place.is_mount_point),
        Err(Obstacle {
            kind: ObstacleKind::Missing | ObstacleKind::NotADirectory,
            ..
        }) => None,
        Err(obstacle) => return Err(obstacle.into()),
    };
    let found = place
        .and_then(|place| place.found)
        .filter(|found| found.kind == Kind::File);

    let mode = found.and_then(|found| found.changed_mode(entry.executable()));
    if mode.is_some() && found.is_some_and(|found| !found.has_own_mode) {
        return Err(needs_new_file(path));
    }

    Ok(Decision {
        placement: Placement::Keep {
            mode,
            seen: record.seen,
        },
        // If the mode cannot be changed, we have to check the content again before the next attempt.
        previous: Some(Record::unread(record.entry)),
        is_undoing: found.is_some_and(|found| undoes_mode(&found, &record, entry.executable())),
    })
}

/// Returns whether applying the client's executable setting would undo an external change to the file's
/// executable bit.
fn undoes_mode(found: &Status, record: &Record, wanted: Executable) -> bool {
    // When the client does not specify executability, Yonder creates the file without the executable bit. A
    // file copied from another sync keeps the mode of the original instead, which the record does not show.
    let expected = match record.entry.executable() {
        Executable::NotSpecified => Executable::No,
        known => known,
    };

    found.kind == Kind::File
        && found.changed_mode(wanted).is_some()
        && !found.is_executable_as(expected)
}

/// Returns whether the file, link or directory at an owned path appears to have changed outside Yonder.
/// Reads a file only when the record has no metadata from an earlier check, or when its size, modification
/// time or inode differs from that.
fn has_changed(place: &Place<'_>, path: &WirePath, found: &Status, record: &Record) -> bool {
    let is_kind = match record.entry {
        Entry::File { .. } => found.kind == Kind::File,
        Entry::Symlink(_) => found.kind == Kind::Symlink,
        Entry::Directory => return found.kind != Kind::Directory,
    };
    if is_kind && record.seen == Some(found.into()) {
        return false;
    }

    let has_same_content = place
        .read(path.name(), found.kind)
        .is_ok_and(|read| read.is_some_and(|(entry, _)| entry.has_content_of(&record.entry)));
    !has_same_content
}

/// Reads the file or link at a path Yonder does not own, optionally given its `forgotten` record. Size and
/// modification time alone cannot prove a forgotten file is unchanged, because another program can preserve
/// both when editing it.
fn read_unowned(
    place: &Place<'_>,
    path: &WirePath,
    found: &Status,
    forgotten: Option<&Record>,
) -> Result<Option<Entry>, FailedPath> {
    match place.read(path.name(), found.kind) {
        Ok(read) => Ok(read.map(|(entry, _)| entry)),
        // If we cannot read the file, trust the forgotten record only when its recorded metadata matches.
        Err(error) if error.kind() == ErrorKind::PermissionDenied => Ok(forgotten
            .filter(|record| record.seen == Some(found.into()))
            .map(|record| record.entry)),
        Err(error) => Err(failed(
            path,
            format!("could not read the existing entry: {error}"),
        )),
    }
}

/// Applies a planned placement on disk by creating a directory, updating a kept file's mode, or moving a
/// staged file into place.
fn place(
    position: &mut Position<'_>,
    staging: &Staging,
    planned: &Planned,
) -> Result<(), FailedPath> {
    let Planned {
        new,
        decision: Decision { placement, .. },
    } = planned;
    let New { path, staged, .. } = new;

    if let Placement::Keep { mode: None, .. } | Placement::Adopt = placement {
        return Ok(());
    }

    let Place { parent, found, .. } = position.find(path)?;
    let name = path.name();

    // Another program can have edited the file while the index was written to disk.
    if let Placement::Replace {
        forgotten: Some(seen),
        ..
    } = placement
        && found.is_some_and(|found| Seen::from(&found) != *seen)
    {
        return Err(blocked(path, CHANGED_IN_THE_WAY));
    }

    if let Placement::Keep {
        mode: Some(mode), ..
    } = placement
    {
        let changed = system::set_mode(parent, name, *mode);
        return changed.map_err(|error| {
            disk_full(path, &error).unwrap_or_else(|| {
                failed(path, format!("could not change the file's mode: {error}"))
            })
        });
    }

    let placed = match staged {
        None => match parent.create_dir(name) {
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                // Another program, such as a build, may have created the directory in the meantime.
                system::open_directory(parent, name).map(drop)
            }
            created => created,
        },

        Some(staged) => {
            let old_mode = match placement {
                Placement::Replace { mode, .. } => *mode,
                Placement::Adopt | Placement::Create | Placement::Keep { .. } => None,
            };

            let (from, staged) = (&staging.directory, &staged.name);
            set_staged_mode(from, staged, old_mode, new.entry.executable()).and_then(|()| {
                match placement {
                    Placement::Replace { .. } => from.rename(staged, parent, name),
                    _ => system::rename_new(from, staged, parent, name),
                }
            })
        }
    };

    placed.map_err(|error| match error.kind() {
        ErrorKind::AlreadyExists | ErrorKind::NotADirectory => blocked(path, FILE_IN_THE_WAY),
        ErrorKind::IsADirectory => blocked(path, DIRECTORY_IN_THE_WAY),
        ErrorKind::CrossesDevices | ErrorKind::ResourceBusy => blocked(path, MOUNT_IN_THE_WAY),
        _ => disk_full(path, &error)
            .unwrap_or_else(|| failed(path, format!("could not put the entry in place: {error}"))),
    })
}

/// Sets the permissions of a staged file. When `mode` is `None`, the file starts from the permissions it has, which
/// come from the user's umask, or from the original if the server copied the file.
fn set_staged_mode(
    staging: &Dir,
    name: &str,
    mode: Option<u32>,
    executable: Executable,
) -> io::Result<()> {
    let mode = match mode {
        None if executable == Executable::Yes => system::status(staging, name)?
            .and_then(|status| status.mode)
            .map(|mode| with_executable(mode, executable)),
        mode => mode,
    };

    mode.map_or(Ok(()), |mode| system::set_mode(staging, name, mode))
}

/// Checks before a large file arrives whether an existing file, directory or mount point blocks its path.
/// Someone else's file of the same size does not block the transfer, because it can have the same content.
pub fn find_blocked(
    directory: &SyncDirectory,
    index: &ServerIndex,
    path: &WirePath,
    size: u64,
) -> Result<Option<FailedPath>, IndexError> {
    let is_ours = index.get(path)?.is_some();
    let forgotten = index.get_forgotten(path)?;

    let has_entries = |parent| {
        let directory = system::open_directory(parent, path.name());
        let names = directory.and_then(|directory| directory.entries());
        names.is_ok_and(|mut names| matches!(names.next(), Some(Ok(_))))
    };

    Ok(match directory.position().find(path) {
        Ok(Place {
            is_mount_point: true,
            ..
        }) => Some(blocked(path, MOUNT_IN_THE_WAY)),

        Ok(Place {
            found: Some(found),
            parent,
            ..
        }) if found.kind == Kind::Directory => {
            // An empty directory gives way if the path is ours, even as a file, or if we have a forgotten
            // record of a directory there. If we cannot list the directory, removing it later shows whether it
            // is empty.
            let can_replace_empty =
                is_ours || forgotten.is_some_and(|record| record.entry == Entry::Directory);
            (!can_replace_empty || has_entries(parent)).then(|| blocked(path, DIRECTORY_IN_THE_WAY))
        }

        Ok(
            place @ Place {
                found: Some(found), ..
            },
        ) if !is_ours && (found.kind != Kind::File || found.size != size) => match forgotten {
            Some(record) => match read_unowned(&place, path, &found, Some(&record)) {
                Ok(Some(there)) if there.has_content_of(&record.entry) => None,
                Ok(_) => Some(blocked(path, CHANGED_IN_THE_WAY)),
                Err(failure) => Some(failure),
            },
            None => Some(blocked(path, FILE_IN_THE_WAY)),
        },

        Ok(_) => None,
        Err(obstacle) => Some(obstacle.into()),
    })
}

fn needs_new_file(path: &WirePath) -> FailedPath {
    FailedPath {
        path: path.clone(),
        reason: FailureReason::NeedsNewFile,
    }
}

fn blocked(path: &WirePath, reason: &str) -> FailedPath {
    FailedPath {
        path: path.clone(),
        reason: FailureReason::Blocked(Failure(reason.to_owned())),
    }
}

/// Returns a per-file failure when `error` reports that the disk has no space for `path`. The disk can
/// still have enough room for smaller files, so only this file fails.
pub fn disk_full(path: &WirePath, error: &io::Error) -> Option<FailedPath> {
    is_disk_full(error).then(|| FailedPath {
        path: path.clone(),
        reason: FailureReason::DiskFull(Failure(format!("could not write the entry: {error}"))),
    })
}

pub fn failed(path: &WirePath, reason: String) -> FailedPath {
    FailedPath {
        path: path.clone(),
        reason: FailureReason::Failed(Failure(reason)),
    }
}

impl From<Obstacle> for FailedPath {
    fn from(Obstacle { path, kind }: Obstacle) -> Self {
        match kind {
            ObstacleKind::Missing => failed(&path, "the directory is missing".to_owned()),
            ObstacleKind::NotADirectory => {
                let reason = "expected a directory, but found something else";
                failed(&path, reason.to_owned())
            }
            ObstacleKind::MountPoint => blocked(&path, MOUNT_IN_THE_WAY),
            ObstacleKind::Error(error) => {
                failed(&path, format!("could not inspect the path: {error}"))
            }
        }
    }
}
