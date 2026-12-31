//! Reading local files for a flush and packing them into outgoing requests.
//!
//! This runs on its own thread, which gets others to compress many small files. Because the queue to the
//! connection is short, only a limited number of messages and small files and the block lists of one group of
//! files stay in memory, however large the files are.

use std::{
    collections::{HashMap, HashSet},
    fs,
    io::{self, Read, Seek},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use rayon::ThreadPool;
use tokio::sync::mpsc;

use super::plan::{CopySource, Plan, PlannedPut};
use crate::{
    daemon::local::OpenDirectory,
    daemon::syncs::scan::Seen,
    protocol::{
        change::{Changes, ContentSource, MAX_CHANGES, MAX_PATHS_LENGTH, Put, Removal},
        content::{Compressed, MAX_CONTENT_LENGTH},
        message::{Request, SyncKey},
    },
    sync::{
        blocks::{CopiedBlocks, block_length, recent::SyncLists},
        ignore::IgnoreFile,
        index::{ContentId, Entry, Executable},
        path::WirePath,
        scan::MAX_SMALL_FILE,
        source::{self, Link, Opened, Opener, Stat, is_gone},
    },
    threads::{MIN_PARALLEL, map_all, start_threads},
};

use changed_blocks::{ServerBlocks, group_length};

#[cfg(test)]
use crate::test_moments::{self, Moment};

pub mod changed_blocks;
#[cfg(test)]
pub mod tests;

/// Maximum length of a part of a large file, in bytes. A flush that has to stop does so between two parts.
const MAX_PART_LENGTH: usize = 256 * 1024;

/// Number of batches that are compressed at the same time.
const MAX_FULL_BATCHES: usize = 8;

/// Maximum number of attempts to read a small file that changes while we read it.
const MAX_ATTEMPTS: usize = 3;

pub struct Outgoing {
    pub request: Request,
    pub step: Step,
}

/// What an outgoing request does on the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// Applies a batch of changes to the server's copy, if nothing fails.
    Change,

    /// Starts sending the large file with this number.
    StartFile(u64),

    FilePart,

    /// Finishes the large file in the staging directory, if nothing fails.
    EndFile,

    /// Moves the finished files into place, if nothing fails.
    PlaceFiles,

    /// Asks for the blocks of the server's version of a file. The [`Sender`] then waits for the answer.
    ListBlocks,
}

impl Step {
    /// Returns whether this request can change visible entries in the server's copy.
    pub fn changes_files(self) -> bool {
        match self {
            Self::Change | Self::PlaceFiles => true,
            Self::StartFile(_) | Self::FilePart | Self::EndFile | Self::ListBlocks => false,
        }
    }
}

/// Ways in which what was actually sent differed from the plan.
#[derive(Debug, Default)]
pub struct Sent {
    /// Entries sent with a different value from the plan, because the file or symlink changed after the
    /// scan.
    pub newer: Vec<(WirePath, Entry)>,

    /// New entries that disappeared on the client before they could be sent.
    pub gone: Vec<WirePath>,

    pub unread: Vec<(WirePath, Unread)>,

    /// Paths in `unread` for which we already sent at least one part of a large file before giving up.
    pub given_up: Vec<WirePath>,

    /// Whether sending stopped early because `.yonderignore` no longer matches the scan or could not be
    /// read.
    pub is_outdated: bool,
}

/// Why a local entry's content could not be read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unread {
    Unreadable(String),
    Changing,
}

/// Why sending stopped before finishing the plan.
#[derive(Debug, PartialEq, Eq)]
pub enum Interrupted {
    /// The receiver end of the outgoing queue was closed.
    Closed,
    /// The synced directory is no longer at its path, so missing files mean nothing.
    RootMissing,
    /// `.yonderignore` changed or could not be read since the scan.
    Outdated,
}

pub struct Sender {
    root: Arc<OpenDirectory>,
    opener: Opener,
    /// The `.yonderignore` snapshot from the scan this plan is based on.
    ignore_file: Option<IgnoreFile>,
    seen: Seen,
    /// Server copy that this sender targets.
    key: SyncKey,
    /// Base sync from the current plan.
    base: Option<SyncKey>,
    /// See [`Plan::scan_started`].
    scan_started: i128,
    /// See [`Plan::sends_whole_files`].
    sends_whole_files: bool,
    /// See [`Plan::sends_files_alone`].
    sends_files_alone: bool,
    queue: mpsc::Sender<Outgoing>,
    /// Threads for compressing small files, if the plan has many.
    pool: Option<ThreadPool>,
    batch: Batch,
    /// Batches before `batch` that still have to be compressed and sent.
    full_batches: Vec<Batch>,
    /// Sequence counter for large files on this connection, shared across concurrent flushes.
    last_file: Arc<AtomicU64>,
    /// Sequence number of the last large file refused by the server, so we stop sending its parts.
    refused: Arc<AtomicU64>,
    recent_lists: SyncLists,
    /// Receives the answer to each `ListBlocks` request, or `None` if the server has no such file.
    answers: mpsc::Receiver<Option<ServerBlocks>>,
    /// Blocks of the server's version for each changed file in the current group, as far as we know them.
    server_blocks: HashMap<WirePath, ServerBlocks>,
    /// Number of the first finished file in the current group, until `PlaceFiles` is sent.
    first_finished: Option<u64>,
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
        recent_lists: SyncLists,
        answers: mpsc::Receiver<Option<ServerBlocks>>,
    ) -> Self {
        Self {
            opener: Opener::new(root.handle()),
            root,
            ignore_file,
            seen,
            key,
            base: None,
            scan_started: 0,
            sends_whole_files: false,
            sends_files_alone: false,
            queue,
            pool: None,
            batch: Batch::default(),
            full_batches: Vec::new(),
            last_file,
            refused,
            recent_lists,
            answers,
            server_blocks: HashMap::new(),
            first_finished: None,
            has_sent_data: false,
            sent: Sent::default(),
        }
    }

    /// Reads and sends everything in `plan`, stopping early with `Sent::is_outdated` if `.yonderignore`
    /// changes or cannot be read.
    pub fn send(mut self, plan: Plan) -> Result<Sent, Interrupted> {
        match self.send_all(plan) {
            Err(Interrupted::Outdated) => self.sent.is_outdated = true,
            done => done?,
        }

        Ok(self.sent)
    }

    fn send_all(&mut self, plan: Plan) -> Result<(), Interrupted> {
        self.base = plan.base;
        self.scan_started = plan.scan_started;
        self.sends_whole_files = plan.sends_whole_files;
        self.sends_files_alone = plan.sends_files_alone;
        if plan.puts.len() >= MIN_PARALLEL {
            self.pool = start_threads();
        }

        // Send server-side copies (and their parent directories) before removals, because the server can
        // only copy a source file while it still exists.
        let first_paths: HashSet<_> = plan
            .puts
            .iter()
            .filter(|put| put.copied_from.is_some())
            .flat_map(|put| put.path.with_parents().map(str::to_owned))
            .collect();
        let removed_with_copies: HashSet<_> = plan
            .puts
            .iter()
            .filter_map(|put| put.copied_from.as_ref())
            .filter(|source| source.is_last_use)
            .map(|source| source.path.clone())
            .collect();
        let (first_puts, other_puts) = plan
            .puts
            .into_iter()
            .partition(|put| first_paths.contains(put.path.as_str()));
        self.send_puts(first_puts)?;

        for removal in plan.removals {
            if !removed_with_copies.contains(removal.path()) {
                self.remove(removal)?;
            }
        }

        // Flush removals in their own batch before sending new puts. The server stages all puts in a
        // message before deleting anything, so on a full disk removals must not wait for space that only
        // they can free.
        self.send_batch()?;
        self.send_puts(other_puts)
    }

    fn send_puts(&mut self, puts: Vec<PlannedPut>) -> Result<(), Interrupted> {
        let mut rest = &*puts;
        while !rest.is_empty() {
            let (group, later) = rest.split_at(group_length(rest));
            self.send_puts_together(group)?;
            rest = later;
        }

        // Check `unread` as well as `gone`, because Windows refuses access to a directory that was
        // deleted while open.
        let is_incomplete = !self.sent.gone.is_empty() || !self.sent.unread.is_empty();
        if is_incomplete && !self.root.is_in_place() {
            return Err(Interrupted::RootMissing);
        }

        self.send_batch()
    }

    fn send_puts_together(&mut self, group: &[PlannedPut]) -> Result<(), Interrupted> {
        self.learn_server_blocks(group)?;

        for put in group {
            let is_there = self.send_put(put)?;
            if self.sends_files_alone {
                self.place_files()?;
            }
            if is_there {
                continue;
            }

            if put.replaces_file {
                // The file can be back in a moment, so the next round decides whether to delete it.
                self.report_unread(put, Unread::Changing);
            } else {
                self.sent.gone.push(put.path.clone());
            }
        }
        self.place_files()
    }

    /// Sends `put`, returning `false` if nothing remains at `put.path`.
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
        let path_length = removal.path().as_str().len();
        if !self.batch.has_room(path_length, 0) {
            self.send_batch()?;
        }

        self.batch.paths_length += path_length;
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

    /// Adds a put to the batch. `content` must be empty unless `source` is [`ContentSource::Sent`].
    fn put_from(
        &mut self,
        source: ContentSource,
        path: WirePath,
        entry: Entry,
        content: &[u8],
    ) -> Result<(), Interrupted> {
        let source_length = match &source {
            ContentSource::Copy { from, .. } => from.as_str().len(),
            _ => 0,
        };
        let paths_length = path.as_str().len() + source_length;
        if !self.batch.has_room(paths_length, content.len()) {
            self.close_batch();
            if self.pool.is_none() || self.full_batches.len() == MAX_FULL_BATCHES {
                self.send_full_batches()?;
            }
        }

        self.batch.paths_length += paths_length;
        self.batch.contents.extend_from_slice(content);
        self.batch.puts.push(Put {
            path,
            entry,
            source,
        });
        Ok(())
    }

    /// Verifies and queues a directory put, returning `false` if nothing remains at `put.path`.
    fn send_directory(&mut self, put: &PlannedPut) -> Result<bool, Interrupted> {
        // Re-check without following symlinks: the scan walks directories by path, so it can have followed
        // a symlink that replaced a directory and found entries outside the synced directory.
        match self.opener.is_directory(&put.path) {
            Ok(true) => self.put(put.path.clone(), put.entry, &[])?,
            Ok(false) => self.report_unread(put, Unread::Changing),
            Err(error) if is_gone(&error) => return Ok(false),
            Err(error) => self.report_unread(put, Unread::Unreadable(error.to_string())),
        }

        Ok(true)
    }

    /// Reads and queues a symlink put, returning `false` if nothing remains at `put.path`.
    fn send_link(&mut self, put: &PlannedPut) -> Result<bool, Interrupted> {
        // Drop cached parent handles in case an open directory moved along with the symlink.
        self.opener.close();

        let target = match self.opener.read_link(&put.path) {
            Ok(Link::Target(target, _)) => target,
            // Git can have checked out the symlink as a text file with its target.
            Ok(Link::Changing) if cfg!(windows) => return self.send_file(put),
            // Only another scan can say what to send.
            Ok(Link::Changing | Link::Unusable(_)) => {
                self.report_unread(put, Unread::Changing);
                return Ok(true);
            }
            Err(error) if is_gone(&error) => return Ok(false),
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

    /// Asks the server to copy a file from `source`, returning `false` if nothing remains at `put.path`. On
    /// the source's last use, removes the source file straight away so a moved directory does not need twice
    /// its disk space.
    fn ask_copy(&mut self, put: &PlannedPut, source: &CopySource) -> Result<bool, Interrupted> {
        let from = source.path.clone();
        let is_there = self.ask(put, |size| ContentSource::Copy { from, size })?;

        if source.is_last_use {
            self.remove(Removal::Remove(source.path.clone()))?;
        }

        if put.seen.is_some() {
            // Copying a large file can take long enough on its own.
            self.send_batch()?;
        }
        Ok(is_there)
    }

    /// Queues a server-side file copy (from another path or the base sync), returning `false` if nothing
    /// remains at `put.path`. The server verifies the content against the scan's hash, so we read the local
    /// file only if it has changed since the scan.
    fn ask(
        &mut self,
        put: &PlannedPut,
        source: impl FnOnce(u64) -> ContentSource,
    ) -> Result<bool, Interrupted> {
        match self.opener.open(&put.path) {
            Ok(Opened::File(file, stat)) => {
                // Close the file before queueing: the connection can be slow, and Windows cannot
                // rename a directory containing an open file.
                drop(file);

                // The server would copy the content that the scan saw.
                let has_changed = match put.seen {
                    Some(seen) => stat != seen && stat.size <= seen.size,
                    None => stat.modified >= self.scan_started,
                };
                if has_changed {
                    return self.send_file(put);
                }

                // Use the scanned size for large files, because the local file can have grown since the
                // scan while `put.entry` still holds the scanned content's hash.
                let size = put.seen.unwrap_or(stat).size;
                self.put_from(source(size), put.path.clone(), put.entry, &[])?;
            }
            Ok(Opened::Gone) => return Ok(false),
            Ok(Opened::OtherKind) => self.report_unread(put, Unread::Changing),
            Err(error) => self.report_unread(put, Unread::Unreadable(error.to_string())),
        }

        Ok(true)
    }

    /// Reads and sends a file, returning `false` if nothing remains at `put.path`.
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
                // Drop cached parent handles in case an open directory moved along with the file.
                Ok(None) => self.opener.close(),
                Err(Failure::Read(error)) => {
                    unread = Unread::Unreadable(error.to_string());
                    break;
                }
                Err(Failure::Interrupted(interrupted)) => return Err(interrupted),
            }
        }

        // Drop cached parent handles in case an open directory moved along with the file.
        self.opener.close();

        if self.has_sent_data {
            self.sent.given_up.push(put.path.clone());
        }
        self.report_unread(put, unread);
        Ok(true)
    }

    /// Sends a small file and returns the sent entry, or `None` if the file moved or changed (other than
    /// appending) while reading.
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

        // Close the file before queueing: the connection can be slow, and Windows cannot rename a
        // directory containing an open file.
        drop(file);

        let content_id = ContentId::of(&content);
        let entry = match put.entry {
            Entry::Symlink(target) if target == content_id => put.entry,
            // Only another scan can say whether the new content is a target too.
            Entry::Symlink(_) => return Ok(None),
            _ => put.newer_entry(content_id, &metadata),
        };
        self.put(put.path.clone(), entry, &content)?;
        Ok(Some(entry))
    }

    /// Sends a large file individually, using the exact prefix the scan recorded. If we return before
    /// sending `EndFile`, the server discards the incomplete file when the next file starts. Returns the
    /// sent entry, or `None` if the file changed or moved since the scan.
    ///
    /// Another program can continuously append to a file, such as a log. Reading only the scanned byte
    /// count lets this flush send the prefix the scan saw while the next flush sends what was appended.
    fn send_large_file(
        &mut self,
        put: &PlannedPut,
        mut file: fs::File,
        now: Stat,
    ) -> Result<Option<Entry>, Failure> {
        // A file that was small during the scan has no `seen` metadata, so wait for another scan.
        let Some(seen) = put.seen else {
            return Ok(None);
        };

        // Close cached parent handles because reading the whole file can take a long time.
        self.opener.close();

        let theirs = self.server_blocks.remove(&put.path);
        // Verify the hash locally when metadata changed, to avoid sending content that no longer matches. When
        // a file has only grown, `send_blocks` checks each block that it sends.
        let is_longer = now.size > seen.size;
        if now != seen && !(theirs.is_some() && is_longer) {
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

        match theirs {
            Some(theirs) => self.send_blocks(put, &file, &theirs),
            None => self.send_whole(put, &mut file, seen.size),
        }
    }

    /// Sends all of the first `size` bytes of a large file. Returns the entry if the file was sent or the
    /// server refused it, or `None` if the file changed or moved.
    fn send_whole(
        &mut self,
        put: &PlannedPut,
        file: &mut fs::File,
        size: u64,
    ) -> Result<Option<Entry>, Failure> {
        let number = self.start_file(put, size, block_length(size), Vec::new())?;

        let mut hasher = blake3::Hasher::new();
        let handle = file.try_clone()?;
        let is_complete = self.read_parts(file, size, |sender, part| {
            hasher.update(part);
            // The reply to `StartFile` or an earlier `FileData` already carries the refusal reason.
            Ok(!sender.is_refused(number) && sender.send_data(put, &handle, part)?)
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

    /// Reads the first `size` bytes of `file` in parts up to [`MAX_PART_LENGTH`], passing each to
    /// `use_part`. Returns `false` if the file ends early or `use_part` returns `false`.
    fn read_parts(
        &mut self,
        file: &mut fs::File,
        size: u64,
        mut use_part: impl FnMut(&mut Self, &[u8]) -> Result<bool, Failure>,
    ) -> Result<bool, Failure> {
        let mut remaining = size;
        while remaining > 0 {
            if self.queue.is_closed() {
                return Err(Interrupted::Closed.into());
            }

            let limit = remaining.min(MAX_PART_LENGTH as u64);
            let mut part = Vec::with_capacity(limit as usize);
            file.by_ref().take(limit).read_to_end(&mut part)?;
            #[cfg(test)]
            test_moments::reach(self.root.path(), Moment::FileRead);

            if (part.len() as u64) < limit || !use_part(self, &part)? {
                return Ok(false);
            }

            remaining -= limit;
        }

        Ok(true)
    }

    /// Announces a large file, and returns its number.
    fn start_file(
        &mut self,
        put: &PlannedPut,
        size: u64,
        block_length: u64,
        copies: Vec<CopiedBlocks>,
    ) -> Result<u64, Interrupted> {
        // Flush pending batches so parent directories exist on the server before starting the file.
        self.send_batch()?;

        let number = self.last_file.fetch_add(1, Ordering::Relaxed) + 1;
        let start = Request::StartFile {
            key: self.key.clone(),
            number,
            path: put.path.clone(),
            size,
            block_length,
            copies,
        };
        self.queue(start, Step::StartFile(number))?;
        Ok(number)
    }

    fn is_refused(&self, number: u64) -> bool {
        self.refused.load(Ordering::Relaxed) == number
    }

    /// Sends a part read from a large file. Returns `false` without sending if the file has moved, because
    /// the user can have changed it afterwards.
    fn send_data(
        &mut self,
        put: &PlannedPut,
        file: &fs::File,
        content: &[u8],
    ) -> Result<bool, Failure> {
        if !source::leads_to(self.root.handle(), &put.path, file)? {
            return Ok(false);
        }

        let data = Request::FileData {
            key: self.key.clone(),
            content: Compressed::new(content),
        };
        self.queue(data, Step::FilePart)?;
        self.has_sent_data = true;
        Ok(true)
    }

    /// Finishes the large file with this number.
    fn end_file(&mut self, number: u64, entry: Entry) -> Result<(), Interrupted> {
        self.first_finished.get_or_insert(number);
        let end = Request::EndFile {
            key: self.key.clone(),
            entry,
        };
        self.queue(end, Step::EndFile)
    }

    fn place_files(&mut self) -> Result<(), Interrupted> {
        let Some(first) = self.first_finished.take() else {
            return Ok(());
        };
        let place = Request::PlaceFiles {
            key: self.key.clone(),
            first,
        };
        self.queue(place, Step::PlaceFiles)
    }

    /// Sends everything that has been added, even if the last batch has room for more.
    fn send_batch(&mut self) -> Result<(), Interrupted> {
        self.close_batch();
        self.send_full_batches()
    }

    /// Ends the current batch, so that everything that is added later goes into another one.
    fn close_batch(&mut self) {
        let mut batch = std::mem::take(&mut self.batch);
        // The server refuses any other order, and the sources of copies come in the order of the copies.
        batch.removals.sort_by(|a, b| b.path().cmp(a.path()));
        if !batch.removals.is_empty() || !batch.puts.is_empty() {
            self.full_batches.push(batch);
        }
    }

    fn send_full_batches(&mut self) -> Result<(), Interrupted> {
        let batches = std::mem::take(&mut self.full_batches);
        let compressed: Vec<_> = map_all(self.pool.as_ref(), batches, |batch, _| Changes {
            removals: batch.removals,
            puts: batch.puts,
            contents: Compressed::new(&batch.contents),
        });

        for changes in compressed {
            let request = Request::Apply {
                key: self.key.clone(),
                base: self.base.clone(),
                changes,
            };
            self.queue(request, Step::Change)?;
        }
        Ok(())
    }

    /// Queues a request for the connection after checking that the plan is still valid.
    ///
    /// The checks run after everything in the request has been read. If `.yonderignore` is unchanged, no
    /// new pattern excluded a file while we read it. Checking beforehand would miss a file that the user
    /// excluded and wrote in between. If the synced directory is still in place, the data was read before
    /// any move, after which no later flush could correct what the server received.
    fn queue(&mut self, request: Request, step: Step) -> Result<(), Interrupted> {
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

        // Close cached parent handles because sending to the connection can block.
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

impl PlannedPut {
    /// Returns whether `hasher` matches the content hash recorded by the scan.
    fn has_hash(&self, hasher: &blake3::Hasher) -> bool {
        let content = ContentId(hasher.finalize().into());
        self.entry.has_content_of(&Entry::file(content))
    }

    /// Returns the planned entry updated with the file's current executable bit.
    fn entry_with(&self, metadata: &fs::Metadata) -> Entry {
        match self.entry {
            Entry::File { content, .. } => self.newer_entry(content, metadata),
            other => other,
        }
    }

    /// Builds a file entry from newly read `content` and `metadata`, falling back to the scan's
    /// executable bit on file systems that do not report one.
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

/// Changes accumulated for one `Apply` request.
#[derive(Default)]
struct Batch {
    removals: Vec<Removal>,
    puts: Vec<Put>,
    contents: Vec<u8>,
    paths_length: usize,
}

impl Batch {
    fn has_room(&self, paths_length: usize, content_length: usize) -> bool {
        self.removals.len().max(self.puts.len()) < MAX_CHANGES
            && self.paths_length + paths_length <= MAX_PATHS_LENGTH
            && self.contents.len() + content_length <= MAX_CONTENT_LENGTH
    }
}
