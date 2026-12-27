//! Finding out whether the files of a sync are still what its index says.

use std::{
    io::{self, ErrorKind},
    time::{Duration, SystemTime},
};

use super::{
    apply::Correction,
    directory::{self, Obstacle, ObstacleKind, Place, Position, SyncDirectory},
    index::{IndexError, PART_SIZE, Record, Seen, ServerIndex},
    system::{Kind, Status},
};
use crate::sync::{
    index::{Digest, Digester, Entry},
    path::WirePath,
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

/// Compares every path in the index with what is there, and passes on the paths with something else in
/// parts that fit into a frame. It stops when `send` returns false.
///
/// It reads a file only when its size, time or inode has changed, or always with `reads_all`. Returns
/// the digest of the index. `learned` is right even when the check fails.
pub fn check(
    directory: &SyncDirectory,
    index: &ServerIndex,
    reads_all: bool,
    learned: &mut Learned,
    mut send: impl FnMut(Vec<WirePath>) -> bool,
) -> Result<Digest, IndexError> {
    let settled = settled_time();
    let mut digester = Digester::default();
    let mut drifted = Vec::new();
    let mut size = 0;
    let mut position = directory.position();
    index.for_each(|path, record| {
        digester.add(&path, &record.entry);
        match look(&mut position, &path, &record, reads_all)? {
            Some(found) => {
                let seen = found.filter(|seen| seen.modified < settled);
                if seen != record.seen {
                    learned
                        .confirmed
                        .push((path, Some(Record { seen, ..record })));
                }
            }
            None => {
                if record.seen.is_some() {
                    let unread = Record::unread(record.entry);
                    learned.disproved.push((path.clone(), Some(unread)));
                }
                size += path.as_str().len() + size_of::<WirePath>();
                drifted.push(path);
                if size >= PART_SIZE {
                    size = 0;
                    return Ok(send(std::mem::take(&mut drifted)));
                }
            }
        }
        Ok(true)
    })?;
    if !drifted.is_empty() {
        send(drifted);
    }
    Ok(digester.finish())
}

/// Returns the time before which a file must have changed last, so that another change gives it another
/// time. A file could otherwise change again within one step of its file system's clock, and nothing
/// would show it.
fn settled_time() -> i128 {
    let settled = SystemTime::now() - TIME_RESOLUTION;
    let since_1970 = settled.duration_since(SystemTime::UNIX_EPOCH);
    since_1970.map_or(0, |time| time.as_nanos().cast_signed())
}

/// Returns `None` when something else than the record says is at the path, and otherwise how it looks
/// now. A directory has nothing that could show a change.
fn look(
    position: &mut Position<'_>,
    path: &WirePath,
    record: &Record,
    reads_all: bool,
) -> io::Result<Option<Option<Seen>>> {
    let error = |error: io::Error| {
        let message = format!("could not check `{}`: {error}", path.as_str());
        io::Error::new(error.kind(), message)
    };
    let Place {
        parent,
        found,
        is_mount_point,
    } = match position.find(path) {
        Ok(place) => place,
        Err(Obstacle { kind, .. }) => match kind {
            ObstacleKind::Error(source) if source.kind() != ErrorKind::PermissionDenied => {
                return Err(error(source));
            }
            // When the client sends the path again, it learns what is wrong.
            _ => return Ok(None),
        },
    };
    let expected = match record.entry {
        Entry::File { .. } => Kind::File,
        Entry::Symlink(_) => Kind::Symlink,
        Entry::Directory => Kind::Directory,
    };
    let Some(found) = found.filter(|found| found.kind == expected) else {
        return Ok(None);
    };
    if expected == Kind::Directory {
        return Ok(Some(None));
    }
    if is_mount_point {
        return Ok(None);
    }
    if !reads_all && record.seen == Some(seen(&found)) {
        return Ok(Some(record.seen));
    }
    match directory::read(parent, path.name(), expected) {
        Ok(Some((entry, before))) if entry.has_content_of(&record.entry) => {
            Ok(Some(Some(seen(&before))))
        }
        Ok(_) => Ok(None),
        Err(source) => match source.kind() {
            // Reading a link that is a file now gives an invalid input.
            ErrorKind::NotFound | ErrorKind::PermissionDenied | ErrorKind::InvalidInput => Ok(None),
            _ => Err(error(source)),
        },
    }
}

fn seen(status: &Status) -> Seen {
    Seen {
        size: status.size,
        modified: status.modified,
        inode: status.inode,
    }
}
