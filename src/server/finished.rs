//! Finished large files, which wait in the staging directory until they get into their places together.
//!
//! The server flushes its index to disk before and after it moves files, so moving each file on its own would
//! take much longer.

use std::io;

use rayon::ThreadPool;

use super::{
    apply::{Applied, Correction, New, apply, disk_full},
    directory::SyncDirectory,
    index::{IndexError, Record, Seen, ServerIndex},
    staging::{Staged, Staging},
    system::{self, Status},
};
use crate::{
    protocol::message::MAX_FINISHED_FILES,
    sync::{index::Entry, path::WirePath},
    threads::map_all,
};

#[cfg(test)]
mod tests;

#[derive(Default)]
pub struct FinishedFiles(Vec<FinishedFile>);

pub struct FinishedFile {
    /// Sequence number that the client assigned.
    pub number: u64,
    pub path: WirePath,
    pub entry: Entry,
    pub staged: Staged,
    /// The staged file's status if it has to be flushed to disk. A power cut can take the content of any
    /// other file even after it is in place, so a later comparison has to read that one.
    pub unflushed: Option<Status>,
}

impl FinishedFiles {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Adds a file, unless the client has not asked to place the others for too long.
    pub fn add(&mut self, file: FinishedFile) -> io::Result<()> {
        if self.0.len() == MAX_FINISHED_FILES {
            let message = "the client finished too many files without putting them into place";
            return Err(io::Error::other(message));
        }

        self.0.push(file);
        Ok(())
    }

    /// Discards the files whose numbers match `is_discarded`.
    pub fn discard(&mut self, staging: &Staging, is_discarded: impl Fn(u64) -> bool) {
        for file in self.0.extract_if(.., |file| is_discarded(file.number)) {
            staging.discard(&file.staged);
        }
    }

    /// Flushes all files to disk and moves them into place. The threads of `pool` flush several at once.
    pub fn place(
        &mut self,
        directory: &SyncDirectory,
        index: &ServerIndex,
        staging: &Staging,
        pool: Option<&ThreadPool>,
    ) -> Result<Applied, IndexError> {
        let mut files = std::mem::take(&mut self.0);
        files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        if !files.is_sorted_by(|a, b| a.path < b.path) {
            return Err(io::Error::other("the client sent a file twice").into());
        }

        let flushed: Vec<_> = map_all(pool, files.iter().collect(), |file, _| {
            let flushed = flush(file, staging);
            directory.steps.add();
            flushed
        });

        let mut refused = Vec::new();
        let mut new = Vec::new();
        let mut flushed_files = Vec::new();
        for (file, flushed) in files.into_iter().zip(flushed) {
            if let Err(error) = flushed {
                staging.discard(&file.staged);
                refused.push(disk_full(&file.path, &error).ok_or(error)?);
                continue;
            }

            if let Some(status) = file.unflushed {
                flushed_files.push((file.path.clone(), file.entry, status));
            }
            new.push(New {
                path: file.path,
                entry: file.entry,
                staged: Some(file.staged),
            });
        }

        let mut applied = apply(directory, index, staging, &[], new)?;
        applied.failed.append(&mut refused);
        applied.confirmed = confirm(directory, flushed_files);
        Ok(applied)
    }
}

fn flush(file: &FinishedFile, staging: &Staging) -> io::Result<()> {
    if file.unflushed.is_none() {
        return Ok(());
    }

    #[cfg(test)]
    crate::test_moments::fail_if_requested(file.path.as_str())?;

    // Otherwise, a power cut could leave the file with its full size but without some parts in the middle,
    // which only `yonder verify` would find.
    system::flush_file(&staging.directory, &file.staged.name)
}

/// Returns records with trusted metadata for `files`, which have just been moved to their paths. Each comes
/// with its entry and the status that it had in the staging directory. Leaves out a file that another program
/// has changed or replaced, or whose metadata has not settled, so that the next comparison reads it.
fn confirm(directory: &SyncDirectory, files: Vec<(WirePath, Entry, Status)>) -> Vec<Correction> {
    let mut position = directory.position();
    let mut flushed_parent = None;
    let mut confirmed = Vec::new();
    for (path, entry, staged) in files {
        let Ok(place) = position.find(&path) else {
            continue;
        };
        let Some(found) = place.found.filter(Status::is_settled) else {
            continue;
        };
        let seen = Seen::from(&found);
        if seen != (&staged).into() {
            continue;
        }

        // Saving the new records deletes the index's `Unplaced` entries for these moves. If a power cut then
        // undid a move, the old file would look like an edit made on the server, so the moves have to be on
        // disk first.
        let parent = Some(path.parent());
        if parent != flushed_parent {
            if system::flush_directory(place.parent).is_err() {
                // Saving the other records would delete the entry of this move as well.
                return Vec::new();
            }
            flushed_parent = parent;
        }

        let record = Record {
            entry,
            seen: Some(seen),
        };
        confirmed.push((path, Some(record)));
    }
    confirmed
}
