//! Open state for a sync receiving changes and large files from a client.

use std::{
    io::{self, Read},
    sync::Arc,
};

use tokio::sync::Semaphore;

use super::{
    apply::{Applied, Correction, New, apply, disk_full, failed, find_blocked},
    assembly::{Assembly, Recipe},
    directory::{Position, SyncDirectory},
    incoming::{Announced, Incoming, NotStarted},
    index::{IndexError, Record, Seen, ServerIndex},
    staging::{OTHER_CONTENT, Staged, Staging},
    system::{self, Status, is_disk_full},
};
use crate::{
    protocol::{
        change::{Changes, ContentSource, FailedPath, FailureReason, Put},
        content::Compressed,
        message::{SyncKey, Transfer},
        recipe::{Chunk, ChunkSet, MAX_CHUNKS},
    },
    sync::{
        blocks::MIN_COMPARED,
        index::{ContentId, Entry, Executable},
        path::WirePath,
    },
};

pub struct OpenSync {
    pub key: SyncKey,
    pub index: ServerIndex,
    pub staging: Staging,
    pub incoming: LargeFile,
    /// Sequence number the client assigned to the latest large file.
    pub file_number: u64,

    /// Records from the last request that the index does not have yet. They only make later checks faster.
    pub confirmed: Vec<Correction>,
}

/// State of any large file transfer currently in progress.
pub enum LargeFile {
    None,

    /// Refused because something is in the way or there is no room for the recipe or content. The client may
    /// already have sent further parts before learning of the refusal.
    Refused,

    /// The client is sending the blocks that the server cannot copy.
    Incoming(Box<Incoming>),

    /// The client is still sending the recipe.
    Recipe(Box<Recipe>),

    /// The client is sending the chunks missing on the server.
    Assembly(Box<Assembly>),
}

impl OpenSync {
    /// Applies the changes from one or several consecutive `Apply` requests in one step, copying
    /// [`ContentSource::Base`] files from `base`. Stages one request after the other, so that only the
    /// content of one is in memory.
    pub fn apply(
        &mut self,
        directory: &SyncDirectory,
        base: Option<&SyncDirectory>,
        requests: &[Changes],
    ) -> Result<Applied, IndexError> {
        // Strict ordering prevents duplicate paths within each list and ensures parent directories are
        // created before their children and removed after them.
        let removals: Vec<_> = requests
            .iter()
            .flat_map(|changes| changes.removals.iter().cloned())
            .collect();
        let puts = requests.iter().flat_map(|changes| &changes.puts);
        if !removals.is_sorted_by(|a, b| a.path() > b.path())
            || !puts.is_sorted_by(|a, b| a.path < b.path)
        {
            return Err(io::Error::other("the changes are in the wrong order").into());
        }

        let mut new = Vec::new();
        let mut refused = Vec::new();
        for changes in requests {
            let contents = changes.contents.decompress().map_err(io::Error::other)?;
            let (staged, failed) = self.stage(directory, base, changes, &contents)?;
            new.extend(staged);
            refused.extend(failed);
        }

        let mut applied = apply(directory, &self.index, &self.staging, &removals, new)?;
        applied.failed.append(&mut refused);
        Ok(applied)
    }

    /// Stages entries from `changes`, returning the [`New`] entries to apply and any per-path failures.
    /// Entries whose content could not be copied from `base` (except when the disk is full) or from another
    /// path are omitted from both lists.
    fn stage(
        &mut self,
        directory: &SyncDirectory,
        base: Option<&SyncDirectory>,
        changes: &Changes,
        contents: &[u8],
    ) -> Result<(Vec<New>, Vec<FailedPath>), IndexError> {
        let mut new = Vec::new();
        let mut refused = Vec::new();
        let mut rest = contents;
        let mut base = base.map(SyncDirectory::position);
        let mut target = directory.position();

        for put in &changes.puts {
            let length = match &put.source {
                ContentSource::Sent(length) => *length,
                ContentSource::InPlace => {
                    new.push(New::of(put, None));
                    continue;
                }

                ContentSource::Base(size) => {
                    let Some(base) = &mut base else { continue };

                    // Preserve the base file's modification time only for new files, so a build
                    // tool notices when an existing file is replaced.
                    let is_replaced = target
                        .find(&put.path)
                        .is_ok_and(|place| place.found.is_some());

                    match copy_file(&mut self.staging, base, &put.path, put, *size, !is_replaced) {
                        Ok(None) => {}
                        Ok(Some(staged)) => new.push(New::of(put, Some(staged))),
                        Err(error) => refused.push(disk_full(&put.path, &error).ok_or(error)?),
                    }
                    continue;
                }

                ContentSource::Copy { from, size } => {
                    let copied = copy_file(&mut self.staging, &mut target, from, put, *size, false);
                    // Ignore disk-full errors here because this message's removals may free enough
                    // space afterwards.
                    let is_full = copied.as_ref().is_err_and(is_disk_full);
                    if !is_full && let Some(staged) = copied? {
                        new.push(New::of(put, Some(staged)));
                    }
                    continue;
                }
            };

            let Some(content) = rest.split_off(..length as usize) else {
                return Err(
                    io::Error::other("the message content is shorter than declared").into(),
                );
            };

            match self.stage_sent(put, content)? {
                Ok(staged) => new.push(New::of(put, staged)),
                Err(failure) => refused.push(failure),
            }
        }

        if !rest.is_empty() {
            return Err(io::Error::other("the message content is longer than declared").into());
        }

        Ok((new, refused))
    }

    /// Stages the content the client sent for `put`, returning `None` for a directory, or the failure when
    /// only this path is affected.
    fn stage_sent(
        &mut self,
        put: &Put,
        content: &[u8],
    ) -> io::Result<Result<Option<Staged>, FailedPath>> {
        match put.entry {
            Entry::Directory => return Ok(Ok(None)),
            Entry::File { content: id, .. } | Entry::Symlink(id)
                if id != ContentId::of(content) =>
            {
                return Ok(Err(failed(&put.path, OTHER_CONTENT.to_owned())));
            }
            _ => {}
        }

        let error = match self.staging.add(&put.entry, content) {
            Ok(staged) => return Ok(Ok(Some(staged))),
            Err(error) => error,
        };

        if let Some(failure) = disk_full(&put.path, &error) {
            return Ok(Err(failure));
        }

        // Linux rejects some byte sequences as symlink targets, so report a per-path failure instead of
        // aborting the message.
        if let Entry::Symlink(_) = put.entry {
            let reason = format!("could not create the symlink: {error}");
            return Ok(Err(failed(&put.path, reason)));
        }

        Err(error)
    }

    /// Starts receiving a large file unless something blocks its path or there is no room for its recipe or
    /// content. `recipe_room` is the chunk permit pool shared by all active recipes across syncs.
    pub fn start_file(
        &mut self,
        directory: &SyncDirectory,
        path: WirePath,
        size: u64,
        transfer: Transfer,
        recipe_room: &Arc<Semaphore>,
    ) -> Result<Applied, IndexError> {
        self.give_up_file();
        let mut refusal = find_blocked(directory, &self.index, &path, size)?;

        self.incoming = match transfer {
            _ if refusal.is_some() => LargeFile::Refused,
            Transfer::Blocks {
                block_length,
                copies,
            } => {
                let announced = Announced {
                    path: path.clone(),
                    size,
                    block_length,
                    copies,
                };
                match self.start_incoming(directory, announced)? {
                    Ok(incoming) => LargeFile::Incoming(Box::new(incoming)),
                    Err(failure) => {
                        refusal = Some(failure);
                        LargeFile::Refused
                    }
                }
            }

            Transfer::Missing { chunk_count } => {
                if chunk_count as usize > MAX_CHUNKS {
                    return Err(io::Error::other("the client announced too many chunks").into());
                }

                match Arc::clone(recipe_room).try_acquire_many_owned(chunk_count) {
                    Ok(room) => LargeFile::Recipe(Box::new(Recipe::new(path, size, room))),
                    Err(_) => {
                        refusal = Some(FailedPath {
                            path,
                            reason: FailureReason::NoRoom,
                        });
                        LargeFile::Refused
                    }
                }
            }
        };

        Ok(Applied {
            failed: refusal.into_iter().collect(),
            ..Applied::default()
        })
    }

    /// Starts a file whose copied blocks come from the file at the same path. Returns the failure when only
    /// this file is affected.
    fn start_incoming(
        &mut self,
        directory: &SyncDirectory,
        announced: Announced,
    ) -> Result<Result<Incoming, FailedPath>, IndexError> {
        let path = announced.path.clone();
        // Whether the hash of the new file matches reveals the content of the existing file, so only copy
        // from a file Yonder owns.
        let record = self.index.get(&path)?;
        let is_ours = record.is_some_and(|record| matches!(record.entry, Entry::File { .. }));

        let mut position = directory.position();
        let place = position.find(&path);
        let old_file = place
            .as_ref()
            .ok()
            .filter(|_| is_ours)
            .and_then(|place| place.open_file(path.name()).ok()?);

        // A new file, or one that is quick to send again, is only read by the next comparison instead.
        let needs_flush = is_ours && announced.size >= MIN_COMPARED;
        let old = old_file.as_ref().map(|(old, _)| &old.file);
        let started = Incoming::start(
            announced,
            needs_flush,
            old,
            &mut self.staging,
            &directory.steps,
        );
        match started {
            Ok(incoming) => Ok(Ok(incoming)),
            Err(NotStarted::OtherVersion) => {
                let reason = "the server's version of the file has changed";
                Ok(Err(failed(&path, reason.to_owned())))
            }
            Err(NotStarted::Failed(error)) => Ok(Err(disk_full(&path, &error).ok_or(error)?)),
        }
    }

    /// Appends `chunks` to the active large file's recipe. Once the recipe is complete, reuses matching
    /// chunks from any existing Yonder-owned file at that path and returns the chunks still missing.
    pub fn add_to_recipe(
        &mut self,
        directory: &SyncDirectory,
        chunks: &[Chunk],
    ) -> Result<(ChunkSet, Applied), IndexError> {
        let mut recipe = match self.take_incoming() {
            LargeFile::Recipe(recipe) => recipe,
            LargeFile::Refused => {
                self.incoming = LargeFile::Refused;
                return Ok(Default::default());
            }
            _ => return Err(unexpected().into()),
        };

        recipe.add(chunks)?;
        if !recipe.is_complete() {
            self.incoming = LargeFile::Recipe(recipe);
            return Ok(Default::default());
        }

        let path = recipe.path.clone();
        // Reporting missing chunks reveals the existing file's content, so only reuse a file Yonder owns.
        let record = self.index.get(&path)?;
        let is_ours = record.is_some_and(|record| matches!(record.entry, Entry::File { .. }));

        let mut position = directory.position();
        let place = position.find(&path);
        // If no readable Yonder-owned file exists at this path, every chunk is missing.
        let old_file = place
            .as_ref()
            .ok()
            .filter(|_| is_ours)
            .and_then(|place| place.open_file(path.name()).ok()?);

        // Cap reads at the initial size because another program could append faster than we read.
        let old_content = old_file.map(|(file, status)| file.take(status.size));

        match Assembly::start(*recipe, old_content, &mut self.staging, &directory.steps) {
            Ok((assembly, missing)) => {
                self.incoming = LargeFile::Assembly(Box::new(assembly));
                Ok((missing, Applied::default()))
            }
            Err(error) => Ok((ChunkSet::default(), self.refuse(&path, error)?)),
        }
    }

    pub fn add_to_file(
        &mut self,
        directory: &SyncDirectory,
        content: &Compressed,
    ) -> Result<Applied, IndexError> {
        let part = content.decompress().map_err(io::Error::other)?;

        let (path, added) = match &mut self.incoming {
            LargeFile::None | LargeFile::Recipe(_) => return Err(unexpected().into()),
            LargeFile::Refused => return Ok(Applied::default()),
            LargeFile::Incoming(incoming) => (
                incoming.path.clone(),
                incoming.add(&part, &self.staging, &directory.steps),
            ),
            LargeFile::Assembly(assembly) => (
                assembly.path.clone(),
                assembly.add(&part, &self.staging, &directory.steps),
            ),
        };

        match added {
            Ok(()) => Ok(Applied::default()),
            Err(error) => self.refuse(&path, error),
        }
    }

    /// Abandons the active large file on a disk-full error, discarding its staged file to free space and
    /// marking it refused so parts already sent by the client are ignored. Propagates any other error.
    fn refuse(&mut self, path: &WirePath, error: io::Error) -> Result<Applied, IndexError> {
        let failure = disk_full(path, &error).ok_or(error)?;

        self.give_up_file();
        self.incoming = LargeFile::Refused;

        Ok(Applied {
            failed: vec![failure],
            ..Applied::default()
        })
    }

    /// Moves the staged large file into place if it has the announced size and its content matches `entry`.
    pub fn end_file(
        &mut self,
        directory: &SyncDirectory,
        entry: Entry,
    ) -> Result<Applied, IndexError> {
        let (checked, (path, staged)) = match self.take_incoming() {
            LargeFile::None | LargeFile::Recipe(_) => return Err(unexpected().into()),
            LargeFile::Refused => return Ok(Applied::default()),
            // A power cut can still take the content of a file that was not flushed to disk, so a later
            // comparison has to read that file.
            LargeFile::Incoming(incoming) => (incoming.check(&entry)?, incoming.into_staged()),
            LargeFile::Assembly(assembly) => (
                assembly
                    .check(&entry, &self.staging, &directory.steps)?
                    .map(Some),
                assembly.into_staged(),
            ),
        };

        let flushed_status = match checked {
            Ok(status) => status,
            Err(reason) => {
                self.staging.discard(&staged);
                return Ok(Applied {
                    failed: vec![failed(&path, reason.to_owned())],
                    ..Applied::default()
                });
            }
        };

        let new = New {
            path: path.clone(),
            entry,
            staged: Some(staged),
        };
        let mut applied = apply(directory, &self.index, &self.staging, &[], vec![new])?;

        let seen = flushed_status.and_then(|status| seen_after_move(directory, &path, &status));
        if seen.is_some() {
            let record = Record { entry, seen };
            applied.confirmed.push((path, Some(record)));
        }

        Ok(applied)
    }

    /// Discards any in-flight large file transfer (or refusal) and removes its staged file if one exists.
    pub fn give_up_file(&mut self) {
        let (_, staged) = match self.take_incoming() {
            LargeFile::None | LargeFile::Refused | LargeFile::Recipe(_) => return,
            LargeFile::Incoming(incoming) => incoming.into_staged(),
            LargeFile::Assembly(assembly) => assembly.into_staged(),
        };

        self.staging.discard(&staged);
    }

    /// Returns whether a large file transfer is active, including a refused one. Closing the sync would
    /// lose the staged file or forget the refusal.
    pub fn is_receiving(&self) -> bool {
        !matches!(self.incoming, LargeFile::None)
    }

    fn take_incoming(&mut self) -> LargeFile {
        std::mem::replace(&mut self.incoming, LargeFile::None)
    }
}

/// Returns the metadata to trust for the file just moved to `path`, or `None` if the next comparison has to
/// read it. That is the case if another program has changed or replaced the file, or if its metadata has not
/// settled.
fn seen_after_move(directory: &SyncDirectory, path: &WirePath, staged: &Status) -> Option<Seen> {
    let mut position = directory.position();
    let place = position.find(path).ok()?;
    let found = place.found.filter(Status::is_settled)?;
    let seen = Seen::from(&found);
    if seen != staged.into() {
        return None;
    }

    // Saving the new record deletes the index's `Unplaced` entry for this move. If a power cut then undid the
    // move, the old file would look like an edit made on the server, so the move has to be on disk first.
    system::flush_directory(place.parent).ok()?;
    Some(seen)
}

/// Copies the file at `from` into staging if its copied bytes match the content requested in `put`.
/// Another program can modify the file concurrently, so only the hash of the copied bytes counts. A
/// client that knows a file's content can use this to check whether the server holds that file at `from`.
fn copy_file(
    staging: &mut Staging,
    source: &mut Position<'_>,
    from: &WirePath,
    put: &Put,
    size: u64,
    keeps_time: bool,
) -> io::Result<Option<Staged>> {
    let Ok(place) = source.find(from) else {
        return Ok(None);
    };
    if place.is_mount_point {
        return Ok(None);
    }

    let Ok(Some((file, status))) = place.open_file(from.name()) else {
        return Ok(None);
    };
    if status.size != size {
        return Ok(None);
    }

    // Use the client's executable bit when specified. Otherwise preserve the source mode only for a base
    // copy at the same path, because a file copied from another path only happens to share content. Keep
    // owner read permission so Yonder can read the file later.
    let is_executable_unspecified = put.entry.executable() == Executable::NotSpecified;
    let keeps_mode = is_executable_unspecified && matches!(put.source, ContentSource::Base(_));
    let mode = status.mode.filter(|_| keeps_mode).map(|mode| mode | 0o400);
    staging.copy(file, &status, &put.entry, mode, keeps_time)
}

fn unexpected() -> io::Error {
    io::Error::other("the client sent a file part out of sequence")
}
