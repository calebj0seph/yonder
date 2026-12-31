//! Open state for a sync receiving changes and large files from a client.

use std::io;

use super::{
    apply::{Applied, Correction, New, apply, disk_full, failed, find_blocked},
    directory::{Counted, Place, Position, SyncDirectory},
    finished::{FinishedFile, FinishedFiles},
    incoming::{Announced, Incoming, NotStarted},
    index::{IndexError, ServerIndex},
    staging::{OTHER_CONTENT, Staged, Staging},
    system::{Status, is_disk_full},
};
use crate::{
    protocol::{
        change::{Changes, ContentSource, FailedPath, Put},
        content::Compressed,
        message::SyncKey,
    },
    sync::{
        blocks::{BlockList, MIN_COMPARED, block_length, turn_for},
        index::{ContentId, Entry, Executable},
        path::WirePath,
    },
    threads::ThreadTurn,
};

pub struct OpenSync {
    pub key: SyncKey,
    pub index: ServerIndex,
    pub staging: Staging,
    pub incoming: LargeFile,
    /// Sequence number the client assigned to the latest large file.
    pub file_number: u64,

    /// Files that wait for [`place_files`](Self::place_files).
    pub finished: FinishedFiles,

    /// The turn for the current group of large files, because starting threads for each file takes longer.
    pub turn: Option<ThreadTurn>,

    /// Records from the last request that the index does not have yet. They only make later checks faster.
    pub confirmed: Vec<Correction>,
}

/// State of any large file transfer currently in progress.
pub enum LargeFile {
    None,

    /// Refused because something is in the way or there is no room for the content. The client may
    /// already have sent further parts before learning of the refusal.
    Refused,

    /// The client is sending the blocks that the server cannot copy.
    Incoming(Box<Incoming>),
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

    /// Returns the blocks of the file at `path`, to be compared with a version of `size` bytes. Returns
    /// `None` if Yonder does not own a file there or cannot read it.
    pub fn list_blocks(
        &self,
        directory: &SyncDirectory,
        path: &WirePath,
        size: u64,
    ) -> Result<Option<BlockList>, IndexError> {
        let mut position = directory.position();
        let place = position.find(path).ok();
        let Some((old, status)) = self.open_ours(place.as_ref(), path)? else {
            return Ok(None);
        };

        let turn = turn_for(status.size);
        let pool = turn.as_ref().map(|turn| &turn.pool);
        let count_step = || {
            directory.steps.add();
            Ok(())
        };
        // Both versions need blocks of the same length.
        let block_length = block_length(size.max(status.size));
        let read = BlockList::read(&old.file, status.size, block_length, pool, count_step);
        Ok(read.ok().map(|(_, list)| list))
    }

    /// Opens the file at `path` if it can be read and Yonder owns it. The client may not learn anything about
    /// the content of other files, even whether a block has a certain hash.
    fn open_ours<'a>(
        &self,
        place: Option<&'a Place<'_>>,
        path: &WirePath,
    ) -> Result<Option<(Counted<'a>, Status)>, IndexError> {
        let record = self.index.get(path)?;
        let is_ours = record.is_some_and(|record| matches!(record.entry, Entry::File { .. }));
        let place = place.filter(|place| is_ours && !place.is_mount_point);
        Ok(place.and_then(|place| place.open_file(path.name()).ok()?))
    }

    /// Starts receiving a large file unless something blocks its path or there is no room for its content.
    pub fn start_file(
        &mut self,
        directory: &SyncDirectory,
        announced: Announced,
    ) -> Result<Applied, IndexError> {
        self.give_up_file();
        if announced.size >= MIN_COMPARED && !announced.copies.is_empty() {
            self.turn = self.turn.take().or_else(ThreadTurn::take);
        }

        let path = announced.path.clone();
        let refusal = match find_blocked(directory, &self.index, &path, announced.size)? {
            Some(failure) => Some(failure),
            None => match self.start_incoming(directory, announced)? {
                Ok(incoming) => {
                    self.incoming = LargeFile::Incoming(Box::new(incoming));
                    return Ok(Applied::default());
                }
                Err(failure) => Some(failure),
            },
        };

        self.incoming = LargeFile::Refused;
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
        let mut position = directory.position();
        let place = position.find(&path).ok();
        let old = self.open_ours(place.as_ref(), &path)?;
        let old = old.as_ref().map(|(old, _)| &old.file);

        // A new file, or one that is quick to send again, is only read by the next comparison instead.
        let needs_flush = old.is_some() && announced.size >= MIN_COMPARED;
        let started = Incoming::start(
            announced,
            needs_flush,
            old,
            &mut self.staging,
            &directory.steps,
            self.turn.as_ref().map(|turn| &turn.pool),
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

    pub fn add_to_file(
        &mut self,
        directory: &SyncDirectory,
        content: &Compressed,
    ) -> Result<Applied, IndexError> {
        let part = content.decompress().map_err(io::Error::other)?;

        let (path, added) = match &mut self.incoming {
            LargeFile::None => return Err(unexpected().into()),
            LargeFile::Refused => return Ok(Applied::default()),
            LargeFile::Incoming(incoming) => (
                incoming.path.clone(),
                incoming.add(&part, &self.staging, &directory.steps),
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

    /// Finishes the large file if it has the announced size and its content matches `entry`. It waits in the
    /// staging directory for [`place_files`](Self::place_files).
    pub fn end_file(&mut self, entry: Entry) -> Result<Applied, IndexError> {
        let (checked, (path, staged)) = match self.take_incoming() {
            LargeFile::None => return Err(unexpected().into()),
            LargeFile::Refused => return Ok(Applied::default()),
            LargeFile::Incoming(incoming) => (incoming.check(&entry)?, incoming.into_staged()),
        };

        let unflushed = match checked {
            Ok(status) => status,
            Err(reason) => {
                self.staging.discard(&staged);
                return Ok(Applied {
                    failed: vec![failed(&path, reason.to_owned())],
                    ..Applied::default()
                });
            }
        };

        self.finished.add(FinishedFile {
            number: self.file_number,
            path,
            entry,
            staged,
            unflushed,
        })?;
        Ok(Applied::default())
    }

    /// Moves the finished files into place. Discards files numbered below `first`.
    pub fn place_files(
        &mut self,
        directory: &SyncDirectory,
        first: u64,
    ) -> Result<Applied, IndexError> {
        let turn = self.turn.take().or_else(ThreadTurn::take);
        let pool = turn.as_ref().map(|turn| &turn.pool);
        self.finished
            .discard(&self.staging, |number| number < first);
        self.finished
            .place(directory, &self.index, &self.staging, pool)
    }

    /// Discards the large files up to `number` that are not in place yet.
    pub fn give_up_files(&mut self, number: u64) {
        self.turn = None;
        if self.file_number <= number {
            self.give_up_file();
        }
        self.finished
            .discard(&self.staging, |finished| finished <= number);
    }

    /// Discards any in-flight large file transfer (or refusal) and removes its staged file if one exists.
    pub fn give_up_file(&mut self) {
        let (_, staged) = match self.take_incoming() {
            LargeFile::None | LargeFile::Refused => return,
            LargeFile::Incoming(incoming) => incoming.into_staged(),
        };

        self.staging.discard(&staged);
    }

    /// Returns whether a large file transfer is active, including a refused one, or files wait for their
    /// place. Closing the sync would lose the staged files or forget the refusal.
    pub fn is_receiving(&self) -> bool {
        !matches!(self.incoming, LargeFile::None) || !self.finished.is_empty()
    }

    fn take_incoming(&mut self) -> LargeFile {
        std::mem::replace(&mut self.incoming, LargeFile::None)
    }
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
