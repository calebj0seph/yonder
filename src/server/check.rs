//! Checking whether a sync's files on disk still match its index.

use std::{
    io::{self, ErrorKind},
    time::{Duration, SystemTime},
};

use super::{
    apply::Correction,
    directory::{Obstacle, ObstacleKind, Position, SyncDirectory},
    index::{IndexError, PART_SIZE, Record, Seen, ServerIndex},
    system::Kind,
};
use crate::{
    protocol::message::Reply,
    sync::{
        index::{Digest, Digester, Entry, Executable},
        path::WirePath,
        source::nanoseconds,
    },
};

#[cfg(test)]
mod tests;

/// Twice the coarsest modification-time step of the file systems we expect (`ext4` with small inodes).
const TIME_RESOLUTION: Duration = Duration::from_secs(2);

/// Index record updates discovered during a check, without modifying the index.
#[derive(Default)]
pub struct Learned {
    /// Records for files and symlinks whose content matches the index and whose `seen` metadata changed.
    pub confirmed: Vec<Correction>,

    /// Records for paths that have drifted, with their `seen` metadata cleared. Otherwise a later check could
    /// trust the path, because another program can restore a file's old modification time.
    pub disproved: Vec<Correction>,
}

/// Result of comparing what is on disk at a path against its index record.
enum Found {
    /// Matches the record, with its observed `Seen` metadata (`None` for a directory, which has nothing that
    /// could show a change).
    Same(Option<Seen>),

    /// A file that differs only in its executable bit. Detecting this requires reading the file, so only a
    /// check with `reads_all` returns it.
    OtherMode,

    Other,
}

/// Compares every path in `index` against what is on disk, reporting mismatches in frame-sized batches as
/// [`Reply::Drifted`] or [`Reply::OtherModes`], and stopping early if `send` returns `false`.
///
/// Reads a file or symlink only when `reads_all` is true or its size, modification time or inode differs from
/// its recorded `Seen` metadata (or none is recorded). Returns the index digest. `learned` remains valid even
/// if the check fails.
pub fn check(
    directory: &SyncDirectory,
    index: &ServerIndex,
    reads_all: bool,
    learned: &mut Learned,
    mut send: impl FnMut(Reply) -> bool,
) -> Result<Digest, IndexError> {
    let settled = settled_time();
    let mut digester = Digester::default();

    let mut drifted = Vec::new();
    let mut other_modes = Vec::new();
    let mut size = 0;
    let mut send = |drifted: &mut Vec<_>, other_modes: &mut Vec<_>| {
        (drifted.is_empty() || send(Reply::Drifted(std::mem::take(drifted))))
            && (other_modes.is_empty() || send(Reply::OtherModes(std::mem::take(other_modes))))
    };

    let mut position = directory.position();
    index.for_each(|path, record| {
        digester.add(&path, &record.entry);

        let found = look(&mut position, &path, &record, reads_all)?;
        match found {
            Found::Same(seen) => {
                let seen = seen.filter(|seen| seen.modified < settled);
                if seen != record.seen {
                    learned
                        .confirmed
                        .push((path, Some(Record { seen, ..record })));
                }
            }

            Found::OtherMode | Found::Other => {
                if record.seen.is_some() {
                    let unread = Record::unread(record.entry);
                    learned.disproved.push((path.clone(), Some(unread)));
                }

                size += path.as_str().len() + size_of::<WirePath>();
                match found {
                    Found::OtherMode => other_modes.push(path),
                    _ => drifted.push(path),
                }

                if size >= PART_SIZE {
                    size = 0;
                    return Ok(send(&mut drifted, &mut other_modes));
                }
            }
        }

        Ok(true)
    })?;

    send(&mut drifted, &mut other_modes);
    Ok(digester.finish())
}

/// Populates each file's executable bit from disk where the index does not specify one.
pub fn show_modes(position: &mut Position<'_>, entries: &mut [(WirePath, Entry)]) {
    for (path, entry) in entries {
        if let Entry::File { executable, .. } = entry
            && *executable == Executable::NotSpecified
            && let Ok(place) = position.find(path)
            && let Some(found) = place.found.filter(|found| found.kind == Kind::File)
        {
            *executable = match found.is_executable {
                Some(true) => Executable::Yes,
                Some(false) => Executable::No,
                None => Executable::NotSpecified,
            };
        }
    }
}

/// Returns the cutoff time before which a file's modification time must fall before we trust it. Otherwise a
/// subsequent change within the same file-system clock tick could keep the same modification time and go
/// unnoticed.
fn settled_time() -> i128 {
    nanoseconds(SystemTime::now() - TIME_RESOLUTION)
}

/// Compares what is on disk at `path` against `record`.
fn look(
    position: &mut Position<'_>,
    path: &WirePath,
    record: &Record,
    reads_all: bool,
) -> io::Result<Found> {
    let error = |error: io::Error| {
        let message = format!("could not check `{}`: {error}", path.as_str());
        io::Error::new(error.kind(), message)
    };

    let place = match position.find(path) {
        Ok(place) => place,
        Err(Obstacle { kind, .. }) => match kind {
            ObstacleKind::Error(source) if source.kind() != ErrorKind::PermissionDenied => {
                return Err(error(source));
            }
            // Report as drifted so the client sends the path again and learns what is wrong.
            _ => return Ok(Found::Other),
        },
    };

    let expected = match record.entry {
        Entry::File { .. } => Kind::File,
        Entry::Symlink(_) => Kind::Symlink,
        Entry::Directory => Kind::Directory,
    };
    let Some(found) = place.found.filter(|found| found.kind == expected) else {
        return Ok(Found::Other);
    };

    if expected == Kind::Directory {
        return Ok(Found::Same(None));
    }
    if place.is_mount_point {
        return Ok(Found::Other);
    }

    let has_other_mode =
        expected == Kind::File && !found.is_executable_as(record.entry.executable());
    if !reads_all && has_other_mode {
        return Ok(Found::Other);
    }
    if !reads_all && record.seen == Some((&found).into()) {
        return Ok(Found::Same(record.seen));
    }

    match place.read(path.name(), expected) {
        Ok(Some((entry, before))) if entry.has_content_of(&record.entry) => Ok(if has_other_mode {
            Found::OtherMode
        } else {
            Found::Same(Some((&before).into()))
        }),
        Ok(_) => Ok(Found::Other),
        Err(source) => match source.kind() {
            // Calling `readlink` on a path that is no longer a symlink returns `InvalidInput`.
            ErrorKind::NotFound | ErrorKind::PermissionDenied | ErrorKind::InvalidInput => {
                Ok(Found::Other)
            }
            _ => Err(error(source)),
        },
    }
}
