//! Checking whether a sync's files on disk still match its index.

use std::{
    io::{self, ErrorKind},
    time::{Duration, SystemTime},
};

use super::{
    apply::Correction,
    directory::{Obstacle, ObstacleKind, Position, SyncDirectory},
    index::{BATCH_LENGTH, Batch, IndexError, PART_SIZE, Record, Seen, ServerIndex},
    system::Kind,
};
use crate::{
    protocol::message::Reply,
    sync::{
        index::{Digest, Digester, Entry, Executable, encode},
        path::WirePath,
        source::nanoseconds,
    },
    threads::{ThreadTurn, map_all},
};

#[cfg(test)]
mod tests;

/// Number of batches that are in memory at the same time, because a large index has too many.
const MAX_BATCHES: usize = 64;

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
    send: impl FnMut(Reply) -> bool,
) -> Result<Digest, IndexError> {
    let settled_before = settled_time();
    let mut digester = Digester::default();
    let mut report = Report {
        learned,
        send,
        drifted: Vec::new(),
        other_modes: Vec::new(),
        size: 0,
    };

    // Starting threads would take longer than looking at a few entries.
    let turn = if index.length()? > BATCH_LENGTH {
        ThreadTurn::take()
    } else {
        None
    };
    let pool = turn.as_ref().map(|turn| &turn.pool);

    let mut batches = index.batches()?;
    loop {
        let next: Result<Vec<_>, _> = batches.by_ref().take(MAX_BATCHES).collect();
        let next = next?;
        if next.is_empty() {
            report.send_mismatches();
            return Ok(digester.finish());
        }

        let checked: Vec<_> = map_all(pool, next, |batch, _| {
            check_batch(directory, batch, reads_all, settled_before)
        });
        for batch in checked {
            digester.add_encoded(&batch.encoded);
            for (path, record, found) in batch.notable {
                if !report.add(path, record, found) {
                    return Ok(digester.finish());
                }
            }
            batch.end?;
        }
    }
}

/// Passes on what a check finds, to the client and to [`Learned`].
struct Report<'a, S> {
    learned: &'a mut Learned,
    send: S,
    /// Paths that the client has not been told about yet.
    drifted: Vec<WirePath>,
    other_modes: Vec<WirePath>,
    /// Total size of these paths.
    size: usize,
}

impl<S: FnMut(Reply) -> bool> Report<'_, S> {
    /// Returns false if the client has gone.
    fn add(&mut self, path: WirePath, record: Record, found: Found) -> bool {
        let mismatches = match found {
            Found::Same(seen) => {
                let confirmed = Record { seen, ..record };
                self.learned.confirmed.push((path, Some(confirmed)));
                return true;
            }
            Found::OtherMode => &mut self.other_modes,
            Found::Other => &mut self.drifted,
        };

        if record.seen.is_some() {
            let unread = Record::unread(record.entry);
            self.learned.disproved.push((path.clone(), Some(unread)));
        }

        self.size += path.as_str().len() + size_of::<WirePath>();
        mismatches.push(path);
        self.size < PART_SIZE || self.send_mismatches()
    }

    fn send_mismatches(&mut self) -> bool {
        self.size = 0;
        let [drifted, other_modes] = [&mut self.drifted, &mut self.other_modes].map(std::mem::take);
        (drifted.is_empty() || (self.send)(Reply::Drifted(drifted)))
            && (other_modes.is_empty() || (self.send)(Reply::OtherModes(other_modes)))
    }
}

/// What [`check_batch`] finds out about a batch.
struct Checked {
    /// The entries as a [`Digester`] hashes them.
    encoded: Vec<u8>,
    /// Entries that do not match their record, or whose `seen` metadata changed.
    notable: Vec<(WirePath, Record, Found)>,
    /// Why the check could not go on after the entries above, if it failed.
    end: Result<(), IndexError>,
}

fn check_batch(
    directory: &SyncDirectory,
    batch: Batch,
    reads_all: bool,
    settled_before: i128,
) -> Checked {
    let mut encoded = Vec::new();
    let mut notable = Vec::new();

    let mut position = directory.position();
    let end = batch.into_iter().try_for_each(|(path, record)| {
        encode(&path, &record.entry, &mut encoded);

        let mut found = look(&mut position, &path, &record, reads_all)?;
        if let Found::Same(seen) = &mut found {
            // Metadata that is already trusted stays trusted, even if the file was modified after
            // `settled_before`.
            *seen =
                seen.filter(|seen| Some(*seen) == record.seen || seen.modified < settled_before);
            if *seen == record.seen {
                return Ok(());
            }
        }

        notable.push((path, record, found));
        Ok(())
    });

    Checked {
        encoded,
        notable,
        end,
    }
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
///
/// A file that we have just moved into place cannot be that old, so there we use `Status::is_settled`.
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
    let explain = |error: io::Error| {
        let message = format!("could not check `{}`: {error}", path.as_str());
        io::Error::new(error.kind(), message)
    };

    // In many tests, a client in the same process looks at files with the same paths.
    #[cfg(test)]
    crate::test_moments::fail_if_requested(&format!("server:{}", path.as_str()))
        .map_err(explain)?;

    let place = match position.find(path) {
        Ok(place) => place,
        Err(Obstacle {
            kind: ObstacleKind::Error(source),
            ..
        }) if source.kind() != ErrorKind::PermissionDenied => return Err(explain(source)),
        // Report as drifted so the client sends the path again and learns what is wrong.
        Err(_) => return Ok(Found::Other),
    };

    let expected_kind = match record.entry {
        Entry::File { .. } => Kind::File,
        Entry::Symlink(_) => Kind::Symlink,
        Entry::Directory => Kind::Directory,
    };
    let Some(found) = place.found.filter(|found| found.kind == expected_kind) else {
        return Ok(Found::Other);
    };

    if expected_kind == Kind::Directory {
        return Ok(Found::Same(None));
    }
    if place.is_mount_point {
        return Ok(Found::Other);
    }

    let has_other_mode =
        expected_kind == Kind::File && !found.is_executable_as(record.entry.executable());
    if !reads_all && has_other_mode {
        return Ok(Found::Other);
    }
    if !reads_all && record.seen == Some((&found).into()) {
        return Ok(Found::Same(record.seen));
    }

    let (entry, before) = match place.read(path.name(), expected_kind) {
        Ok(Some(read)) => read,
        Ok(None) => return Ok(Found::Other),
        Err(source) => match source.kind() {
            // Calling `readlink` on a path that is no longer a symlink returns `InvalidInput`.
            ErrorKind::NotFound | ErrorKind::PermissionDenied | ErrorKind::InvalidInput => {
                return Ok(Found::Other);
            }
            _ => return Err(explain(source)),
        },
    };

    if !entry.has_content_of(&record.entry) {
        return Ok(Found::Other);
    }
    if has_other_mode {
        return Ok(Found::OtherMode);
    }
    Ok(Found::Same(Some((&before).into())))
}
