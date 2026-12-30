//! Changing the files of a sync and its index together.
//!
//! A path in the index is Yonder's, and Yonder replaces or deletes what is there. Anything at another
//! path belongs to someone else. An interruption or an error at any moment must keep that true, which
//! the order of the steps does.
//!
//! 1. The new files are complete in the staging directory before [`apply`] starts.
//! 2. We check whether each change is allowed.
//! 3. We delete what has to go, and wait until that is on the disk. The index still has the paths
//!    then, so an interruption never leaves one of our files without its record. We also create the new
//!    directories, and change the modes of files that keep their content.
//! 4. We write all changes to the index and wait until they are on the disk.
//! 5. We move the new files into their places. When a file cannot be moved, its record has to go back to
//!    what it was, which the caller does with [`Applied::corrections`]. After an interruption, the files that are
//!    still in the staging directory have no place, and `Records::open_sync` takes back their records.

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

/// Yonder can have put it there itself, because macOS takes `file` and `File` for one name.
const FILE_IN_THE_WAY: &str = "something else is in the way. Move it away on the server, or delete it \
                               there if nobody needs it";
const CHANGED_IN_THE_WAY: &str = "a file that a pattern in `.yonderignore` left out for a while has come \
                                  back, and something has changed it on the server meanwhile. Move it away \
                                  there, or delete it if nobody needs it";
const DIRECTORY_IN_THE_WAY: &str = "a directory that Yonder did not make, or that holds something \
                                    else, is in the way. Move it away on the server, or delete it \
                                    there if nobody needs what is in it";
const MOUNT_IN_THE_WAY: &str = "something is mounted there, and Yonder never changes what is \
                                mounted. Unmount it on the server, or leave the path out with \
                                `.yonderignore`";

/// A file, a link or a directory that the client wants to have at a path.
#[derive(Debug)]
pub struct New {
    pub path: WirePath,
    pub entry: Entry,
    /// `None` for a directory, and for a file whose content is at the path already.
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
    /// What the index must say about the paths where the last step failed. Until it does, it says that
    /// someone else's file is ours.
    pub corrections: Vec<Correction>,
    /// The staged files of these paths. They show that the paths need the corrections, so nobody may delete
    /// them before the index has those.
    pub unused: Vec<Staged>,
}

/// A path with the record that it must have, or `None` when it must have none.
pub type Correction = (WirePath, Option<Record>);

/// A new entry that is allowed, and what to do with it after the index has it.
struct Planned {
    new: New,
    decision: Decision,
}

impl Planned {
    /// What the index has to note until the staged file has its place, or `None` when nothing moves there.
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
    /// The record to go back to if the placement fails.
    previous: Option<Record>,
    /// Whether the placement undoes what something else than Yonder did there.
    is_undoing: bool,
}

#[derive(Clone, Copy)]
enum Placement {
    /// The path has the directory or the content already. The file keeps its times, so a build does not
    /// take it for a new one.
    Keep {
        /// The mode that the file gets, if it needs another one.
        mode: Option<u32>,
        /// How the file looks, if we know that it has the content.
        seen: Option<Seen>,
    },
    /// The path has a file with the content, which becomes ours. Only a new file could have the executable bit,
    /// so the record leaves that open.
    Adopt,
    /// Nothing has the path, and it is not ours until our file is there.
    Create,
    /// The path is ours. When both are files, the new one starts from the mode of the old one.
    Replace { mode: Option<u32> },
}

/// Makes the changes. `removals` come in descending order of the paths, and `new` in ascending order.
///
/// `overwritten` gets the paths at which this undid what something else than Yonder did, also before an
/// error or a failure at another path.
///
/// An error means that the index cannot be used or that the disk fails. The index then has either all
/// of the changes or none.
pub fn apply(
    directory: &SyncDirectory,
    index: &ServerIndex,
    staging: &Staging,
    removals: &[Removal],
    new: Vec<New>,
    overwritten: &mut Vec<WirePath>,
) -> Result<Applied, IndexError> {
    let mut failures = Failures::default();
    let planned = index.change(|entries| {
        let mut deleted = Vec::new();
        // A position keeps the directories on its way open, so each one ends before the next starts.
        let mut position = directory.position();
        for removal in removals {
            match remove(&mut position, entries, removal, overwritten)? {
                Ok(true) => deleted.push(removal.path().clone()),
                Ok(false) => {}
                Err(failure) => failures.add(failure),
            }
        }

        drop(position);

        let mut planned: Vec<Planned> = Vec::new();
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
                overwritten,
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
                planned.push(one);
                continue;
            }
            // An interruption after this leaves a directory or a mode without its record, which the client then
            // asks for again. Without a staged file, nothing would show that it did not happen.
            match place(&mut position, staging, &one) {
                Ok(()) => finish(one, &mut failures, overwritten),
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
        Ok(planned)
    })?;

    let mut corrections = Vec::new();
    let mut unused = Vec::new();
    let mut position = directory.position();
    for one in planned {
        #[cfg(test)]
        reach(directory, Moment::Between);
        match place(&mut position, staging, &one) {
            Ok(()) => finish(one, &mut failures, overwritten),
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
        corrections,
        unused,
    })
}

#[cfg(test)]
pub fn reach(directory: &SyncDirectory, moment: Moment) {
    test_moments::reach(Path::new(directory.name.as_str()), moment);
}

/// Notes what else there is to say about a change that is in place.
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

    /// Whether the path or a directory that holds it has failed.
    fn cover(&self, path: &WirePath) -> bool {
        !self.paths.is_empty() && path.with_parents().any(|part| self.paths.contains(part))
    }
}

fn discard(staging: &Staging, staged: Option<&Staged>) {
    if let Some(staged) = staged {
        staging.discard(staged);
    }
}

/// Deletes what is at a path, unless it only has to be forgotten, and then its record. Returns whether
/// this deleted something.
fn remove(
    position: &mut Position<'_>,
    entries: &mut Entries<'_>,
    removal: &Removal,
    overwritten: &mut Vec<WirePath>,
) -> Result<Result<bool, FailedPath>, IndexError> {
    let path = removal.path();
    let Some(record) = entries.get(path)? else {
        // What is there, if anything, is not ours.
        return Ok(Ok(false));
    };
    if entries.has_any_in(path)? {
        let reason = "the directory still holds files of the sync";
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

/// Deletes what is at one of our paths. A directory stays when something is in it or mounted on it.
/// Returns whether this deleted something.
fn delete(
    position: &mut Position<'_>,
    path: &WirePath,
    record: &Record,
    overwritten: &mut Vec<WirePath>,
) -> Result<bool, FailedPath> {
    let place = match position.find(path) {
        Ok(place) => place,
        // Whoever replaced the directory of the path has also taken away what was in it.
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
            Err(failed(path, format!("could not delete it: {error}")))
        }
        _ => Ok(()),
    }
}

/// Deletes a directory if nothing is in it, and returns whether it did.
fn delete_empty(parent: &Dir, path: &WirePath) -> Result<bool, FailedPath> {
    match parent.remove_dir(path.name()) {
        Ok(()) => Ok(true),
        Err(error) => match error.kind() {
            ErrorKind::DirectoryNotEmpty | ErrorKind::ResourceBusy => Ok(false),
            _ => Err(failed(path, format!("could not delete it: {error}"))),
        },
    }
}

/// Writes to the disk that files were deleted. After a power cut, a file could otherwise come back that
/// the index does not have any more.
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
            // The directory was deleted too, and is in the list.
            Err(_) => {}
        }
    }
    Ok(())
}

/// Checks whether a path can get a new entry, and deletes what the last step could not replace.
/// Returns what the last step has to do, and the record to go back to if it fails.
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
    if previous.is_some_and(|record| record.entry == Entry::Directory) && *entry != Entry::Directory
    {
        let reason = "the client did not remove the directory first";
        return Ok(Err(failed(path, reason.to_owned())));
    }

    if new.staged.is_none() && *entry != Entry::Directory {
        return Ok(plan_mode(position, new, previous));
    }

    let is_ours = previous.is_some();
    let nothing_there = Decision {
        placement: if is_ours {
            Placement::Replace { mode: None }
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
    let parent = place.parent;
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
    let executable = entry.executable();
    let are_files = found.kind == Kind::File && matches!(entry, Entry::File { .. });
    // Yonder has to read the file later, to see whether something changed it.
    let mode = found
        .mode
        .filter(|_| are_files)
        .map(|mode| with_executable(mode | 0o400, executable));
    let changed_mode = found.changed_mode(executable);
    let can_keep = changed_mode.is_none() || found.has_own_mode;
    let Some(record) = previous else {
        // An empty directory of someone else can be in the place of a file that was forgotten.
        let forgotten = entries
            .get_forgotten(path)?
            .filter(|record| (record.entry == Entry::Directory) == is_directory);
        let is_same_size = |staged: &Staged| found.kind != Kind::File || staged.size == found.size;
        let there = if forgotten.is_some() || new.staged.as_ref().is_some_and(is_same_size) {
            read_unowned(&place, path, &found, forgotten.as_ref())
        } else {
            Ok(None)
        };
        let has_content = |there: Option<Entry>, entry: &Entry| {
            there.is_some_and(|there| there.has_content_of(entry))
        };
        let is_undoing = forgotten.is_some_and(|record| undoes_mode(&found, &record, executable));
        return Ok(match there {
            Ok(there) if has_content(there, entry) => {
                discard(staging, new.staged.as_ref());
                let placement = if can_keep {
                    Placement::Keep {
                        mode: changed_mode,
                        seen: None,
                    }
                } else {
                    Placement::Adopt
                };
                Ok(Decision {
                    placement,
                    previous: None,
                    // Otherwise only the next attempt sets the mode, with a new file.
                    is_undoing: is_undoing && can_keep,
                })
            }
            Ok(_) if is_directory && forgotten.is_none() => {
                Err(blocked(path, DIRECTORY_IN_THE_WAY))
            }
            Ok(there) => match forgotten {
                Some(record) if is_directory || has_content(there, &record.entry) => {
                    let placement = if is_directory || *entry == Entry::Directory {
                        if let Err(failure) = clear(parent, path, is_directory) {
                            return Ok(Err(failure));
                        }
                        deleted.push(path.clone());
                        entries.set_forgotten(path, None)?;
                        Placement::Create
                    } else {
                        Placement::Replace { mode }
                    };
                    Ok(Decision {
                        placement,
                        previous: None,
                        is_undoing,
                    })
                }
                Some(_) => Err(blocked(path, CHANGED_IN_THE_WAY)),
                None => Err(blocked(path, FILE_IN_THE_WAY)),
            },
            Err(failure) => Err(failure),
        });
    };
    let has_content = record.entry.has_content_of(entry);
    let known = if has_content && !can_keep {
        // This replaces the file only for its mode, and has to name an edit that kept the size and the time.
        Record::unread(record.entry)
    } else {
        record
    };
    let has_other_content = has_changed(&place, path, &found, &known);
    let is_undoing_mode = undoes_mode(&found, &record, executable);
    if are_files && can_keep && !has_other_content && has_content {
        discard(staging, new.staged.as_ref());
        return Ok(Ok(Decision {
            placement: Placement::Keep {
                mode: changed_mode,
                seen: record.seen,
            },
            // If the mode cannot be changed, we have to look at the content again before the next attempt.
            previous: Some(Record::unread(record.entry)),
            is_undoing: is_undoing_mode,
        }));
    }
    let is_undoing = has_other_content || is_undoing_mode;
    if !is_directory && *entry != Entry::Directory {
        return Ok(Ok(Decision {
            placement: Placement::Replace { mode },
            previous,
            is_undoing,
        }));
    }

    Ok(clear(parent, path, is_directory).map(|()| {
        deleted.push(path.clone());
        if is_undoing {
            overwritten.push(path.clone());
        }
        // Nothing of ours is there any more.
        Decision {
            placement: Placement::Create,
            previous: None,
            is_undoing: false,
        }
    }))
}

/// Deletes a file or an empty directory of ours. A rename cannot put a file in the place of a directory, or a
/// directory in the place of a file.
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

/// Finds out how a file gets only another executable bit.
///
/// Whatever else someone did at the path stays, because nothing on the client asks for more. The record keeps
/// how the file looked, so the next check still finds that.
fn plan_mode(
    position: &mut Position<'_>,
    new: &New,
    previous: Option<Record>,
) -> Result<Decision, FailedPath> {
    let New { path, entry, .. } = new;
    let record = previous.filter(|record| record.entry.has_content_of(entry));
    let record =
        record.ok_or_else(|| failed(path, "the server does not have the content".to_owned()))?;
    let place = match position.find(path) {
        Ok(place) => Some(place).filter(|place| !place.is_mount_point),
        Err(Obstacle {
            kind: ObstacleKind::Missing | ObstacleKind::NotADirectory,
            ..
        }) => None,
        Err(obstacle) => return Err(obstacle.into()),
    };
    let found = place.and_then(|place| place.found);
    let found = found.filter(|found| found.kind == Kind::File);
    let mode = found.and_then(|found| found.changed_mode(entry.executable()));
    if mode.is_some() && found.is_some_and(|found| !found.has_own_mode) {
        return Err(needs_new_file(path));
    }
    Ok(Decision {
        placement: Placement::Keep {
            mode,
            seen: record.seen,
        },
        // If the mode cannot be changed, we have to look at the content again before the next attempt.
        previous: Some(Record::unread(record.entry)),
        is_undoing: found.is_some_and(|found| undoes_mode(&found, &record, entry.executable())),
    })
}

/// Whether a file loses an executable bit that something else than Yonder has set, or gets one back, when it
/// becomes as the client wants it.
fn undoes_mode(found: &Status, record: &Record, wanted: Executable) -> bool {
    // Yonder makes a file without the bit when the client cannot tell, unless it copies one from another sync.
    let expected = match record.entry.executable() {
        Executable::NotSpecified => Executable::No,
        known => known,
    };
    found.kind == Kind::File
        && found.changed_mode(wanted).is_some()
        && !found.is_executable_as(expected)
}

/// Whether something else than Yonder has changed what is at one of our paths, as far as we can tell. This
/// reads a file only when its size, time or inode is not the one that the last check saw.
fn has_changed(place: &Place<'_>, path: &WirePath, found: &Status, record: &Record) -> bool {
    let is_kind = match record.entry {
        Entry::File { .. } => found.kind == Kind::File,
        Entry::Symlink(_) => found.kind == Kind::Symlink,
        Entry::Directory => return found.kind != Kind::Directory,
    };
    if is_kind && record.seen == Some(found.into()) {
        return false;
    }
    let read = place.read(path.name(), found.kind);
    !read.is_ok_and(|read| read.is_some_and(|(entry, _)| entry.has_content_of(&record.entry)))
}

/// Reads what is at a path that is not ours, or that we have `forgotten`. The size and the time cannot show
/// that a forgotten file is still the same, because a program can keep both when it changes a file.
fn read_unowned(
    place: &Place<'_>,
    path: &WirePath,
    found: &Status,
    forgotten: Option<&Record>,
) -> Result<Option<Entry>, FailedPath> {
    match place.read(path.name(), found.kind) {
        Ok(read) => Ok(read.map(|(entry, _)| entry)),
        // Without reading it, only our record of it can tell what it is.
        Err(error) if error.kind() == ErrorKind::PermissionDenied => Ok(forgotten
            .filter(|record| record.seen == Some(found.into()))
            .map(|record| record.entry)),
        Err(error) => Err(failed(path, format!("could not read it: {error}"))),
    }
}

/// Puts a new entry into its place.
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
    let Place { parent, .. } = position.find(path)?;
    let name = path.name();
    if let Placement::Keep {
        mode: Some(mode), ..
    } = placement
    {
        let changed = system::set_mode(parent, name, *mode);
        return changed.map_err(|error| {
            disk_full(path, &error)
                .unwrap_or_else(|| failed(path, format!("could not change its mode: {error}")))
        });
    }
    let placed = match (staged, placement) {
        (None, _) => match parent.create_dir(name) {
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                // Another program can have made it, for example a build.
                system::open_directory(parent, name).map(drop)
            }
            created => created,
        },
        (Some(staged), _) => {
            let old_mode = match placement {
                Placement::Replace { mode } => *mode,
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
            .unwrap_or_else(|| failed(path, format!("could not create it: {error}"))),
    })
}

/// Gives a new file its mode. Without a `mode`, it starts from the one that the user's umask gave it.
fn set_staged_mode(
    staging: &Dir,
    name: &str,
    mode: Option<u32>,
    executable: Executable,
) -> io::Result<()> {
    let mode = match mode {
        None if executable == Executable::Yes => {
            let created = system::status(staging, name)?.and_then(|status| status.mode);
            created.map(|mode| with_executable(mode, executable))
        }
        mode => mode,
    };
    mode.map_or(Ok(()), |mode| system::set_mode(staging, name, mode))
}

/// Finds out before a large file arrives whether something is in its way. Someone else's file of the
/// same size is not, because it can have the same content.
pub fn find_blocked(
    directory: &SyncDirectory,
    index: &ServerIndex,
    path: &WirePath,
    size: u64,
) -> Result<Option<FailedPath>, IndexError> {
    let is_ours = index.get(path)?.is_some();
    let forgotten = index.get_forgotten(path)?;
    let is_empty = |parent| {
        let directory = system::open_directory(parent, path.name());
        let names = directory.and_then(|directory| directory.entries());
        names.is_ok_and(|mut names| names.next().is_none())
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
        }) if !is_ours && found.kind == Kind::Directory => {
            let was_ours = forgotten.is_some_and(|record| record.entry == Entry::Directory);
            (!was_ours || !is_empty(parent)).then(|| blocked(path, DIRECTORY_IN_THE_WAY))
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

/// Returns the failure of one file if the error says that the disk has no space for it. Smaller files can
/// still have a place.
pub fn disk_full(path: &WirePath, error: &io::Error) -> Option<FailedPath> {
    is_disk_full(error).then(|| FailedPath {
        path: path.clone(),
        reason: FailureReason::DiskFull(Failure(format!("could not write it: {error}"))),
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
                let reason = "something else has taken the place of the directory";
                failed(&path, reason.to_owned())
            }
            ObstacleKind::MountPoint => blocked(&path, MOUNT_IN_THE_WAY),
            ObstacleKind::Error(error) => failed(&path, format!("could not look at it: {error}")),
        }
    }
}
