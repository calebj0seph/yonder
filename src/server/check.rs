//! Finding out whether the files of a sync are still what its index says.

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
    },
};

#[cfg(test)]
mod tests;

/// The largest step between two modification times in the file systems that we expect, which is that
/// of `ext4` with small inodes, doubled.
const TIME_RESOLUTION: Duration = Duration::from_secs(2);

/// What a check learned about the records, which it does not change.
#[derive(Default)]
pub struct Learned {
    /// The records of files that have the right content and a new size, time or inode.
    pub confirmed: Vec<Correction>,
    /// The records of paths that have drifted, without what the path looked like. That could otherwise
    /// make a later check trust the path, because a program can give a file its old time again.
    pub disproved: Vec<Correction>,
}

/// What is at a path, compared with the record of it.
enum Found {
    /// With how it looks now, except for a directory, which has nothing that could show a change.
    Same(Option<Seen>),
    /// A file that differs only in its executable bit. This takes reading it, so only a check that reads all
    /// files finds it.
    OtherMode,
    Other,
}

/// Compares every path in the index with what is there, and passes on the paths with something else in
/// parts that fit into a frame, as [`Reply::Drifted`] or [`Reply::OtherModes`]. It stops when `send` returns
/// false.
///
/// It reads a file only when its size, time or inode has changed, or always with `reads_all`. Returns
/// the digest of the index. `learned` is right even when the check fails.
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

/// Fills in the executable bit that a file has where the index does not specify one.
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

/// Returns the time before which a file must have changed last, so that another change gives it another
/// time. A file could otherwise change again within one step of its file system's clock, and nothing
/// would show it.
fn settled_time() -> i128 {
    let settled = SystemTime::now() - TIME_RESOLUTION;
    let since_1970 = settled.duration_since(SystemTime::UNIX_EPOCH);
    since_1970.map_or(0, |time| time.as_nanos().cast_signed())
}

/// Compares what is at a path with the record of it.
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
            // When the client sends the path again, it learns what is wrong.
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
            // Reading a link that is a file now gives an invalid input.
            ErrorKind::NotFound | ErrorKind::PermissionDenied | ErrorKind::InvalidInput => {
                Ok(Found::Other)
            }
            _ => Err(error(source)),
        },
    }
}
