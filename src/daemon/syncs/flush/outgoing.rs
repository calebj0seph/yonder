//! Reading the files that a flush sends, and packing them into messages.
//!
//! This runs on a thread of its own. The queue to the connection is short, so only a few messages and the
//! recipe of one file are in memory, however large the files are.

use std::{
    collections::HashSet,
    fs,
    io::{self, Read, Seek},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use tokio::sync::mpsc;

use super::plan::{CopySource, Plan, PlannedPut};
use crate::{
    daemon::bulk::{self, Bulk, Upload},
    daemon::local::OpenDirectory,
    daemon::primary::requests::memory::Counted,
    daemon::syncs::scan::Seen,
    protocol::{
        change::{Changes, ContentSource, MAX_CHANGES, MAX_PATHS_LENGTH, Put, Removal},
        content::{Compressed, MAX_CONTENT_LENGTH},
        message::{FilePart, Request, SyncKey, Transfer},
        recipe::ChunkSet,
    },
    sync::{
        ignore::IgnoreFile,
        index::{ContentId, Entry, Executable},
        path::WirePath,
        scan::MAX_SMALL_FILE,
        source::{self, Opened, Opener, Stat, is_gone},
    },
};

use parts::{Reading, Recipe};

mod parts;
#[cfg(test)]
use crate::test_moments::{self, Moment};

#[cfg(test)]
pub mod tests;

/// The size from which we ask the server which chunks of a changed file it has. That takes a round trip, in
/// which a smaller file has often arrived already.
const MIN_COMPARED_FILE: u64 = if cfg!(test) { 96 * 1024 } else { 1024 * 1024 };

/// How often we read a small file that changes while we read it.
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

impl Step {
    /// Whether the server changes files that others see for the request.
    pub fn changes_files(self) -> bool {
        match self {
            Self::Change | Self::EndFile(_) => true,
            Self::StartFile(_) | Self::FilePart | Self::EndRecipe => false,
        }
    }
}

/// How the files that were sent differ from the plan.
#[derive(Debug, Default)]
pub struct Sent {
    /// The entries that were sent and are not those of the plan, because a file changed after the scan.
    pub newer: Vec<(WirePath, Entry)>,
    /// Paths where the client has nothing any more.
    pub gone: Vec<WirePath>,
    pub unread: Vec<(WirePath, Unread)>,
    /// Those in `unread` of which the server has got a part for nothing.
    pub given_up: Vec<WirePath>,
    /// The size of the parts that went over bulk connections, after the compression.
    pub bulk_bytes: u64,
    /// Whether the plan ended early, because it relies on a `.yonderignore` that is not there any more.
    pub is_outdated: bool,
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
    /// `.yonderignore` is not what it was during the scan.
    Outdated,
}

pub struct Sender {
    root: Arc<OpenDirectory>,
    opener: Opener,
    /// The `.yonderignore` of the scan on which the plan relies.
    ignore_file: Option<IgnoreFile>,
    seen: Seen,
    /// The copy to which this sends.
    key: SyncKey,
    /// The base of the plan.
    base: Option<SyncKey>,
    queue: mpsc::Sender<Outgoing>,
    batch: Batch,
    /// The number of the last large file on the connection, which other flushes share.
    last_file: Arc<AtomicU64>,
    /// The number of the last large file that the server refused, which needs no more parts.
    refused: Arc<AtomicU64>,
    /// Gets the chunks that the server needs, once for each recipe.
    missing: mpsc::Receiver<Counted<ChunkSet>>,
    /// The other connections to the server.
    pub bulk: Option<Arc<Bulk>>,
    /// Whether a part of the current large file has been sent.
    has_sent_data: bool,
    sent: Sent,
}

impl Sender {
    #[expect(clippy::too_many_arguments, reason = "each one is a field")]
    pub fn new(
        root: Arc<OpenDirectory>,
        ignore_file: Option<IgnoreFile>,
        seen: Seen,
        key: SyncKey,
        queue: mpsc::Sender<Outgoing>,
        last_file: Arc<AtomicU64>,
        refused: Arc<AtomicU64>,
        missing: mpsc::Receiver<Counted<ChunkSet>>,
    ) -> Self {
        Self {
            opener: Opener::new(root.handle()),
            root,
            ignore_file,
            seen,
            key,
            base: None,
            queue,
            batch: Batch::default(),
            last_file,
            refused,
            missing,
            bulk: None,
            has_sent_data: false,
            sent: Sent::default(),
        }
    }

    /// Reads and sends everything in the plan, as long as nothing changes `.yonderignore`.
    pub fn send(mut self, plan: Plan) -> Result<Sent, Interrupted> {
        match self.send_all(plan) {
            Err(Interrupted::Outdated) => self.sent.is_outdated = true,
            done => done?,
        }
        Ok(self.sent)
    }

    fn send_all(&mut self, plan: Plan) -> Result<(), Interrupted> {
        self.base = plan.base;
        // The server can only copy a file while it is there, so the copies come first, with the directories that
        // hold them.
        let copies = plan.puts.iter().filter(|put| put.copied_from.is_some());
        let parts = copies.flat_map(|put| put.path.with_parents().map(str::to_owned));
        let first: HashSet<_> = parts.collect();
        let puts = plan.puts.into_iter();
        let (copies, puts) = puts.partition(|put| first.contains(put.path.as_str()));
        self.send_puts(copies)?;
        for removal in plan.removals {
            self.remove(removal)?;
        }
        // The server writes the new files of a message before it deletes anything. On a full disk, the
        // removals must not wait for space that only they can free.
        self.send_batch()?;
        self.send_puts(puts)
    }

    fn send_puts(&mut self, puts: Vec<PlannedPut>) -> Result<(), Interrupted> {
        let mut gone = Vec::new();
        for put in puts {
            if !self.send_put(&put)? {
                gone.push(put);
            }
        }
        // Windows refuses access to a directory that someone has deleted while it is open.
        let is_incomplete = !gone.is_empty() || !self.sent.unread.is_empty();
        if is_incomplete && !self.root.is_in_place() {
            return Err(Interrupted::RootMissing);
        }
        self.send_batch()?;
        for put in gone.into_iter().rev() {
            if put.replaces_file {
                self.remove(Removal::Remove(put.path.clone()))?;
            }
            self.sent.gone.push(put.path);
        }
        self.send_batch()
    }

    /// Returns whether there is still something at the path.
    fn send_put(&mut self, put: &PlannedPut) -> Result<bool, Interrupted> {
        match put.entry {
            Entry::Directory => self.send_directory(put),
            Entry::Symlink(_) => self.send_link(put),
            Entry::File { .. } if put.has_content => {
                self.put_from(ContentSource::InPlace, put.path.clone(), put.entry, &[])?;
                Ok(true)
            }
            Entry::File { .. } if let Some(source) = &put.copied_from => self.ask_copy(put, source),
            Entry::File { .. } if self.base.is_some() => self.ask(put, ContentSource::Base),
            Entry::File { .. } => self.send_file(put),
        }
    }

    fn remove(&mut self, removal: Removal) -> Result<(), Interrupted> {
        if !self.batch.has_room(removal.path(), 0) {
            self.send_batch()?;
        }
        self.batch.paths_length += removal.path().as_str().len();
        self.batch.removals.push(removal);
        Ok(())
    }

    /// Adds a new entry with its content.
    fn put(&mut self, path: WirePath, entry: Entry, content: &[u8]) -> Result<(), Interrupted> {
        self.put_from(
            ContentSource::Sent(content.len() as u32),
            path,
            entry,
            content,
        )
    }

    /// Adds a new entry, whose content is empty unless the source says that it is sent.
    fn put_from(
        &mut self,
        source: ContentSource,
        path: WirePath,
        entry: Entry,
        content: &[u8],
    ) -> Result<(), Interrupted> {
        if !self.batch.has_room(&path, content.len()) {
            self.send_batch()?;
        }
        self.batch.paths_length += path.as_str().len();
        self.batch.contents.extend_from_slice(content);
        self.batch.puts.push(Put {
            path,
            entry,
            source,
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
        // A directory that is open can have moved with the link.
        self.opener.close();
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

    /// Asks the server to copy a file from another path, in a message of its own. With the last copy, the old file
    /// goes, so that a moved directory does not need its whole space twice. Returns whether there is still
    /// something at the path.
    fn ask_copy(&mut self, put: &PlannedPut, source: &CopySource) -> Result<bool, Interrupted> {
        let from = source.path.clone();
        let is_there = self.ask(put, |size| ContentSource::Copy { from, size })?;
        if source.is_last_use {
            self.remove(Removal::Remove(source.path.clone()))?;
        }
        self.send_batch()?;
        Ok(is_there)
    }

    /// Asks the server to take a file from another place there. The server compares the content with what the scan
    /// has found, so this does not read the file. Returns whether there is still something at the path.
    fn ask(
        &mut self,
        put: &PlannedPut,
        source: impl FnOnce(u64) -> ContentSource,
    ) -> Result<bool, Interrupted> {
        match self.opener.open(&put.path) {
            Ok(Opened::File(file, stat)) => {
                // Windows renames no directory in which something is open, and the connection can be slow.
                drop(file);
                // A large file can have grown since the scan, whose content the entry has.
                let size = put.seen.unwrap_or(stat).size;
                self.put_from(source(size), put.path.clone(), put.entry, &[])?;
            }
            Ok(Opened::Gone) => return Ok(false),
            Ok(Opened::OtherKind) => self.report_unread(put, Unread::Changing),
            Err(error) => self.report_unread(put, Unread::Unreadable(error.to_string())),
        }
        Ok(true)
    }

    /// Returns whether there is still something at the path.
    fn send_file(&mut self, put: &PlannedPut) -> Result<bool, Interrupted> {
        #[cfg(test)]
        test_moments::reach(self.root.path(), Moment::Between);
        let mut unread = Unread::Changing;
        self.has_sent_data = false;
        for _ in 0..MAX_ATTEMPTS {
            let opened = self.opener.open(&put.path);
            let read = match opened {
                Ok(Opened::Gone) => return Ok(false),
                // Only another scan can say what is there now.
                Ok(Opened::OtherKind) => break,
                Ok(Opened::File(file, stat)) if stat.size > MAX_SMALL_FILE => {
                    match self.send_large_file(put, file, stat) {
                        // Only another scan can say what to send.
                        Ok(None) => break,
                        read => read,
                    }
                }
                Ok(Opened::File(file, stat)) => self.send_small_file(put, file, stat),
                Err(error) => Err(Failure::Read(error)),
            };
            match read {
                Ok(Some(entry)) => {
                    self.report_newer(put, entry);
                    return Ok(true);
                }
                // A directory that is open can have moved with the file.
                Ok(None) => self.opener.close(),
                Err(Failure::Read(error)) => {
                    unread = Unread::Unreadable(error.to_string());
                    break;
                }
                Err(Failure::Interrupted(interrupted)) => return Err(interrupted),
            }
        }
        // A directory that is open can have moved with the file.
        self.opener.close();
        if self.has_sent_data {
            self.sent.given_up.push(put.path.clone());
        }
        self.report_unread(put, unread);
        Ok(true)
    }

    /// Returns the entry that was sent, or `None` when the file changed or moved meanwhile.
    fn send_small_file(
        &mut self,
        put: &PlannedPut,
        mut file: fs::File,
        before: Stat,
    ) -> Result<Option<Entry>, Failure> {
        let mut content = Vec::with_capacity(before.size as usize);
        file.by_ref().take(before.size).read_to_end(&mut content)?;
        #[cfg(test)]
        test_moments::reach(self.root.path(), Moment::FileRead);
        let metadata = file.metadata()?;
        let is_same_again = || {
            file.rewind()?;
            let mut again = Vec::with_capacity(content.len());
            file.by_ref().take(before.size).read_to_end(&mut again)?;
            Ok(again == content)
        };
        let is_steady = before.is_steady(Stat::of(&metadata)?, is_same_again)?;
        if content.len() as u64 != before.size || !is_steady {
            return Ok(None);
        }
        if !source::leads_to(self.root.handle(), &put.path, &file)? {
            return Ok(None);
        }
        // The connection can be slow, and Windows renames no directory in which something is open.
        drop(file);
        let entry = put.newer_entry(ContentId::of(&content), &metadata);
        self.put(put.path.clone(), entry, &content)?;
        Ok(Some(entry))
    }

    /// Sends a file on its own, exactly as the scan saw it. Without its end, the server gives it up when the next
    /// one starts. Returns the entry that was sent, or `None` when the file has changed or moved since the scan.
    ///
    /// A program can add to the file all the time, for example to a log. What the scan saw is then still there,
    /// and the next flush sends the rest.
    fn send_large_file(
        &mut self,
        put: &PlannedPut,
        mut file: fs::File,
        now: Stat,
    ) -> Result<Option<Entry>, Failure> {
        // A file that was small during the scan has none.
        let Some(seen) = put.seen else {
            return Ok(None);
        };
        // Reading the whole file can take long.
        self.opener.close();
        // The logins can start while we read the file.
        let bulk = self.bulk.as_ref().filter(|_| seen.size >= bulk::MIN_SIZE);
        let parts = bulk.and_then(Bulk::parts);
        if parts.is_some() || put.replaces_file && seen.size >= MIN_COMPARED_FILE {
            let is_wanted = || !self.queue.is_closed();
            match Recipe::read(put, &mut file, seen.size, is_wanted)? {
                Reading::Complete(recipe) => {
                    return self.send_parts(put, &mut file, seen.size, &recipe, parts);
                }
                Reading::Changed => return Ok(None),
                Reading::TooMany => file.rewind()?,
            }
        }
        // This keeps us from sending a file for nothing that has changed already.
        if now != seen {
            let mut hasher = blake3::Hasher::new();
            self.read_parts(&mut file, seen.size, |_, part| {
                hasher.update(part);
                Ok(true)
            })?;
            if !put.has_hash(&hasher) {
                return Ok(None);
            }
            file.rewind()?;
        }
        let number = self.start_file(put, seen.size, Transfer::Whole)?;
        let mut hasher = blake3::Hasher::new();
        let handle = file.try_clone()?;
        let is_complete = self.read_parts(&mut file, seen.size, |sender, part| {
            hasher.update(part);
            // The answer to the start of the file has the reason of a refusal.
            Ok(!sender.is_refused(number) && sender.send_data(put, &handle, part, None)?)
        })?;
        if self.is_refused(number) {
            return Ok(Some(put.entry));
        }
        if !is_complete || !put.has_hash(&hasher) {
            return Ok(None);
        }
        let entry = put.entry_with(&file.metadata()?);
        self.end_file(number, entry)?;
        Ok(Some(entry))
    }

    /// Reads the first `size` bytes of a file in parts. Returns whether `use_part` took all of them. A shorter
    /// file ends earlier.
    fn read_parts(
        &mut self,
        file: &mut fs::File,
        size: u64,
        mut use_part: impl FnMut(&mut Self, &[u8]) -> Result<bool, Failure>,
    ) -> Result<bool, Failure> {
        let mut missing = size;
        while missing > 0 {
            if self.queue.is_closed() {
                return Err(Interrupted::Closed.into());
            }
            let limit = missing.min(MAX_CONTENT_LENGTH as u64);
            let mut part = Vec::with_capacity(limit as usize);
            file.by_ref().take(limit).read_to_end(&mut part)?;
            if (part.len() as u64) < limit || !use_part(self, &part)? {
                return Ok(false);
            }
            missing -= limit;
        }
        Ok(true)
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

    /// Sends a part that was just read from a large file. Returns `false` and sends nothing when the file has
    /// moved, because the user can have changed it after that. With an `upload`, the part goes to its place in that,
    /// and a lost part gives `false` as well.
    fn send_data(
        &mut self,
        put: &PlannedPut,
        file: &fs::File,
        content: &[u8],
        upload: Option<(&mut Upload, u64)>,
    ) -> Result<bool, Failure> {
        if !source::leads_to(self.root.handle(), &put.path, file)? {
            return Ok(false);
        }
        let (key, content) = (self.key.clone(), Compressed::new(content));
        let Some((upload, offset)) = upload else {
            self.queue(Request::FileData { key, content }, Step::FilePart)?;
            self.has_sent_data = true;
            return Ok(true);
        };
        self.check_source()?;
        self.has_sent_data = true;
        self.sent.bulk_bytes += content.compressed_length() as u64;
        let name = upload.name.clone();
        Ok(upload.send(Request::StorePart(FilePart {
            key,
            name,
            offset,
            content,
        })))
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
            base: self.base.clone(),
            changes: Changes {
                removals: batch.removals,
                puts: batch.puts,
                contents: Compressed::new(&batch.contents),
            },
        };
        self.queue(request, Step::Change)
    }

    /// Gives a message to the connection, unless the plan is outdated.
    ///
    /// The checks come after everything in the message was read. If `.yonderignore` is still the same, no
    /// pattern left out a file while we read it. A check before the reading would miss a file that the user
    /// leaves out and writes in between. If the synced directory is still in its place, everything comes from
    /// before a move, after which no flush could correct what the server has.
    fn queue(&mut self, request: Request, step: Step) -> Result<(), Interrupted> {
        self.check_source()?;
        // The connection can be slow.
        self.opener.close();
        self.queue
            .blocking_send(Outgoing { request, step })
            .map_err(|_| Interrupted::Closed)
    }

    /// Fails when something that was read before may not go to the server any more, or when nobody wants it.
    fn check_source(&self) -> Result<(), Interrupted> {
        #[cfg(test)]
        test_moments::reach(self.root.path(), Moment::Between);
        let now = self.seen.read_ignore_file(&self.root);
        if !now.is_ok_and(|now| now == self.ignore_file) {
            return Err(Interrupted::Outdated);
        }
        if !self.root.is_in_place() {
            return Err(Interrupted::RootMissing);
        }
        #[cfg(test)]
        test_moments::reach(self.root.path(), Moment::Between);
        if self.queue.is_closed() {
            return Err(Interrupted::Closed);
        }
        Ok(())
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

impl PlannedPut {
    /// Whether what was read is the content that the scan saw.
    fn has_hash(&self, hasher: &blake3::Hasher) -> bool {
        let content = ContentId(hasher.finalize().into());
        self.entry.has_content_of(&Entry::file(content))
    }

    /// Returns the entry of the scan with the executable bit as it is now.
    fn entry_with(&self, metadata: &fs::Metadata) -> Entry {
        match self.entry {
            Entry::File { content, .. } => self.newer_entry(content, metadata),
            other => other,
        }
    }

    /// Returns the entry of a file as we have just read it. Where the file system has no executable bit, the
    /// one of the scan counts.
    fn newer_entry(&self, content: ContentId, metadata: &fs::Metadata) -> Entry {
        let executable = match source::executable(metadata) {
            Executable::NotSpecified => self.entry.executable(),
            known => known,
        };
        Entry::File {
            content,
            executable,
        }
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
