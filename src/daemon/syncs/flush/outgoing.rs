//! Reading the files that a flush sends, and packing them into messages.
//!
//! This runs on a thread of its own. The queue to the connection is short, so only a few messages and the
//! recipe of one file are in memory, however large the files are.

use std::{
    fs,
    io::{self, Read, Seek},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use tokio::sync::mpsc;

use super::plan::{Plan, PlannedPut};
use crate::{
    daemon::local::LocalDirectory,
    protocol::{
        change::{Changes, MAX_CHANGES, MAX_PATHS_LENGTH, Put, Removal},
        content::{Compressed, MAX_CONTENT_LENGTH},
        message::{Request, SyncKey, Transfer},
        recipe::ChunkSet,
    },
    sync::{
        index::{ContentId, Entry},
        path::WirePath,
        source::{Opened, Opener, Stat, is_gone},
    },
};

use parts::{Reading, Recipe};

mod parts;
#[cfg(test)]
pub mod tests;

/// The size above which a file is sent on its own.
const MAX_SMALL_FILE: u64 = 64 * 1024;

/// The size from which we ask the server which chunks of a changed file it has. That takes a round trip, in
/// which a smaller file has often arrived already.
const MIN_COMPARED_FILE: u64 = if cfg!(test) { 96 * 1024 } else { 1024 * 1024 };

/// How often we read a file that changes while we read it.
const MAX_ATTEMPTS: usize = 3;

pub struct Outgoing {
    pub request: Request,
    pub step: Step,
}

/// What a request does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// Changes something in the server's copy, if nothing fails.
    Change,
    /// Starts the large file with this number.
    StartFile(u64),
    FilePart,
    /// Puts the large file with this number into its place, if nothing fails.
    EndFile(u64),
    /// Completes the recipe of a large file. The [`Sender`] waits for the chunks that the server then needs.
    EndRecipe,
}

/// How the files that were sent differ from the plan.
#[derive(Debug, Default)]
pub struct Sent {
    /// The entries that were sent and are not those of the plan, because a file changed after the scan.
    pub newer: Vec<(WirePath, Entry)>,
    /// Paths where the client has nothing any more.
    pub gone: Vec<WirePath>,
    pub unread: Vec<(WirePath, Unread)>,
}

/// The reason that the content of a file is not known.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unread {
    Unreadable(String),
    Changing,
}

/// The reason that not everything was read.
#[derive(Debug, PartialEq, Eq)]
pub enum Interrupted {
    /// The other end of the queue has gone.
    Closed,
    /// The synced directory is not in its place any more, so a file that is missing means nothing.
    RootMissing,
}

pub struct Sender {
    directory: LocalDirectory,
    opener: Opener,
    key: SyncKey,
    queue: mpsc::Sender<Outgoing>,
    batch: Batch,
    /// The number of the last large file on the connection, which other flushes share.
    last_file: Arc<AtomicU64>,
    /// The number of the last large file that the server refused, which needs no more parts.
    refused: Arc<AtomicU64>,
    /// Gets the chunks that the server needs, once for each recipe.
    missing: mpsc::Receiver<ChunkSet>,
    sent: Sent,
}

impl Sender {
    pub fn new(
        directory: LocalDirectory,
        key: SyncKey,
        queue: mpsc::Sender<Outgoing>,
        last_file: Arc<AtomicU64>,
        refused: Arc<AtomicU64>,
        missing: mpsc::Receiver<ChunkSet>,
    ) -> Self {
        Self {
            opener: Opener::new(directory.path()),
            directory,
            key,
            queue,
            batch: Batch::default(),
            last_file,
            refused,
            missing,
            sent: Sent::default(),
        }
    }

    /// Reads and sends everything in the plan.
    pub fn send(mut self, plan: Plan) -> Result<Sent, Interrupted> {
        for removal in plan.removals {
            self.remove(removal)?;
        }
        // The server writes the new files of a message before it deletes anything. On a full disk, the
        // removals must not wait for space that only they can free.
        self.send_batch()?;
        let mut gone = Vec::new();
        for put in plan.puts {
            let is_there = match put.entry {
                Entry::Directory => self.send_directory(&put)?,
                Entry::Symlink(_) => self.send_link(&put)?,
                Entry::File { .. } => self.send_file(&put)?,
            };
            if !is_there {
                gone.push(put);
            }
        }
        if !gone.is_empty() && !self.directory.is_in_place() {
            return Err(Interrupted::RootMissing);
        }
        self.send_batch()?;
        for put in gone.into_iter().rev() {
            if put.replaces_file {
                self.remove(Removal::Remove(put.path.clone()))?;
            }
            self.sent.gone.push(put.path);
        }
        self.send_batch()?;
        Ok(self.sent)
    }

    fn remove(&mut self, removal: Removal) -> Result<(), Interrupted> {
        if !self.batch.has_room(removal.path(), 0) {
            self.send_batch()?;
        }
        self.batch.paths_length += removal.path().as_str().len();
        self.batch.removals.push(removal);
        Ok(())
    }

    fn put(&mut self, path: WirePath, entry: Entry, content: &[u8]) -> Result<(), Interrupted> {
        if !self.batch.has_room(&path, content.len()) {
            self.send_batch()?;
        }
        self.batch.paths_length += path.as_str().len();
        self.batch.contents.extend_from_slice(content);
        self.batch.puts.push(Put {
            path,
            entry,
            length: content.len() as u32,
        });
        Ok(())
    }

    /// Returns whether there is still something at the path.
    fn send_directory(&mut self, put: &PlannedPut) -> Result<bool, Interrupted> {
        // The scan lists directories by their path, so it can have followed a link that took the place of
        // one, and have found names outside of the synced directory.
        match self.opener.is_directory(&put.path) {
            Ok(true) => self.put(put.path.clone(), put.entry, &[])?,
            Ok(false) => self.report_unread(put, Unread::Changing),
            Err(error) if is_gone(&error) => return Ok(false),
            Err(error) => self.report_unread(put, Unread::Unreadable(error.to_string())),
        }
        Ok(true)
    }

    /// Returns whether there is still something at the path.
    fn send_link(&mut self, put: &PlannedPut) -> Result<bool, Interrupted> {
        let target = match self.opener.read_link(&put.path) {
            Ok((target, _)) => target,
            Err(error) if is_gone(&error) => return Ok(false),
            // Something else is there now.
            Err(error) if error.kind() == io::ErrorKind::InvalidInput => {
                self.report_unread(put, Unread::Changing);
                return Ok(true);
            }
            Err(error) => {
                self.report_unread(put, Unread::Unreadable(error.to_string()));
                return Ok(true);
            }
        };
        let entry = Entry::Symlink(ContentId::of(&target));
        self.put(put.path.clone(), entry, &target)?;
        self.report_newer(put, entry);
        Ok(true)
    }

    /// Returns whether there is still something at the path.
    fn send_file(&mut self, put: &PlannedPut) -> Result<bool, Interrupted> {
        let mut unread = Unread::Changing;
        for _ in 0..MAX_ATTEMPTS {
            let opened = self.opener.open(&put.path);
            let read = match opened {
                Ok(Opened::Gone) => return Ok(false),
                // Only another scan can say what is there now.
                Ok(Opened::OtherKind) => break,
                Ok(Opened::File(file, stat)) if stat.size > MAX_SMALL_FILE => {
                    self.send_large_file(put, file, stat)
                }
                Ok(Opened::File(file, stat)) => self.send_small_file(&put.path, file, stat),
                Err(error) => Err(Failure::Read(error)),
            };
            match read {
                Ok(Some(entry)) => {
                    self.report_newer(put, entry);
                    return Ok(true);
                }
                Ok(None) => {}
                Err(Failure::Read(error)) => {
                    unread = Unread::Unreadable(error.to_string());
                    break;
                }
                Err(Failure::Interrupted(interrupted)) => return Err(interrupted),
            }
        }
        self.report_unread(put, unread);
        Ok(true)
    }

    /// Returns the entry that was sent, or `None` when the file changed meanwhile.
    fn send_small_file(
        &mut self,
        path: &WirePath,
        mut file: fs::File,
        before: Stat,
    ) -> Result<Option<Entry>, Failure> {
        let mut content = Vec::with_capacity(before.size as usize);
        file.by_ref()
            .take(MAX_SMALL_FILE + 1)
            .read_to_end(&mut content)?;
        if content.len() as u64 != before.size || Stat::of(&file.metadata()?)? != before {
            return Ok(None);
        }
        let entry = Entry::file(ContentId::of(&content));
        self.put(path.clone(), entry, &content)?;
        Ok(Some(entry))
    }

    /// Sends a file on its own. Without its end, the server gives it up when the next one starts. Returns
    /// the entry that was sent, or `None` when the file changed meanwhile.
    fn send_large_file(
        &mut self,
        put: &PlannedPut,
        mut file: fs::File,
        before: Stat,
    ) -> Result<Option<Entry>, Failure> {
        if put.replaces_file && before.size >= MIN_COMPARED_FILE {
            // Reading the whole file can take long.
            self.opener.close();
            let is_wanted = || !self.queue.is_closed();
            match Recipe::read(&mut file, before, is_wanted)? {
                Reading::Complete(recipe) => {
                    return self.send_parts(put, &mut file, before.size, &recipe);
                }
                Reading::Changed => return Ok(None),
                Reading::TooMany => file.rewind()?,
            }
        }
        let number = self.start_file(put, before.size, Transfer::Whole)?;
        let mut hasher = blake3::Hasher::new();
        let mut missing = before.size;
        while missing > 0 {
            if self.is_refused(number) {
                // The answer to the start of the file has the reason.
                return Ok(Some(put.entry));
            }
            let mut part = Vec::with_capacity(missing.min(MAX_CONTENT_LENGTH as u64) as usize);
            let limit = part.capacity() as u64;
            file.by_ref().take(limit).read_to_end(&mut part)?;
            if (part.len() as u64) < limit {
                return Ok(None);
            }
            missing -= limit;
            hasher.update(&part);
            self.send_data(&part)?;
        }
        if Stat::of(&file.metadata()?)? != before {
            return Ok(None);
        }
        let entry = Entry::file(ContentId(hasher.finalize().into()));
        self.end_file(number, entry)?;
        Ok(Some(entry))
    }

    /// Announces a large file, and returns its number.
    fn start_file(
        &mut self,
        put: &PlannedPut,
        size: u64,
        transfer: Transfer,
    ) -> Result<u64, Interrupted> {
        // The directories that hold the file must be there first.
        self.send_batch()?;
        let number = self.last_file.fetch_add(1, Ordering::Relaxed) + 1;
        let start = Request::StartFile {
            key: self.key.clone(),
            number,
            path: put.path.clone(),
            size,
            transfer,
        };
        self.queue(start, Step::StartFile(number))?;
        Ok(number)
    }

    fn is_refused(&self, number: u64) -> bool {
        self.refused.load(Ordering::Relaxed) == number
    }

    fn send_data(&mut self, content: &[u8]) -> Result<(), Interrupted> {
        let data = Request::FileData {
            key: self.key.clone(),
            content: Compressed::new(content),
        };
        self.queue(data, Step::FilePart)
    }

    fn end_file(&mut self, number: u64, entry: Entry) -> Result<(), Interrupted> {
        let end = Request::EndFile {
            key: self.key.clone(),
            entry,
        };
        self.queue(end, Step::EndFile(number))
    }

    fn send_batch(&mut self) -> Result<(), Interrupted> {
        let batch = std::mem::take(&mut self.batch);
        if batch.removals.is_empty() && batch.puts.is_empty() {
            return Ok(());
        }
        let request = Request::Apply {
            key: self.key.clone(),
            changes: Changes {
                removals: batch.removals,
                puts: batch.puts,
                contents: Compressed::new(&batch.contents),
            },
        };
        self.queue(request, Step::Change)
    }

    fn queue(&mut self, request: Request, step: Step) -> Result<(), Interrupted> {
        // The connection can be slow.
        self.opener.close();
        self.queue
            .blocking_send(Outgoing { request, step })
            .map_err(|_| Interrupted::Closed)
    }

    fn report_newer(&mut self, put: &PlannedPut, entry: Entry) {
        if entry != put.entry {
            self.sent.newer.push((put.path.clone(), entry));
        }
    }

    fn report_unread(&mut self, put: &PlannedPut, reason: Unread) {
        self.sent.unread.push((put.path.clone(), reason));
    }
}

enum Failure {
    Read(io::Error),
    Interrupted(Interrupted),
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Read(error)
    }
}

impl From<Interrupted> for Failure {
    fn from(interrupted: Interrupted) -> Self {
        Self::Interrupted(interrupted)
    }
}

/// The changes of one message.
#[derive(Default)]
struct Batch {
    removals: Vec<Removal>,
    puts: Vec<Put>,
    contents: Vec<u8>,
    paths_length: usize,
}

impl Batch {
    fn has_room(&self, path: &WirePath, content: usize) -> bool {
        self.removals.len().max(self.puts.len()) < MAX_CHANGES
            && self.paths_length + path.as_str().len() <= MAX_PATHS_LENGTH
            && self.contents.len() + content <= MAX_CONTENT_LENGTH
    }
}
