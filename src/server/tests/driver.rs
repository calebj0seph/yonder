//! The simplest client that can flush a sync, for tests of the server.
//!
//! `tests/copying.rs` includes this file too, so it uses only what the library makes public.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::{self, File},
    io::Read,
    path::PathBuf,
};

use tokio::sync::mpsc::error::TrySendError;

use crate::{
    protocol::{
        change::{Changes, FailedPath, MAX_CHANGES, MAX_PATHS_LENGTH, Put, Removal},
        content::{Compressed, MAX_CONTENT_LENGTH},
        frame::Frame,
        message::{FileCheck, MAX_UNANSWERED, Reply, Request, SyncKey},
    },
    sync::{
        compare::compare,
        index::{ContentId, Digest, Entry, Index},
        path::WirePath,
        scan::Scan,
    },
    transport::link::Link,
};

/// The size above which a file is sent in parts.
const MAX_SMALL_FILE: u64 = 64 * 1024;

/// How often a flush compares both sides before it gives up.
const MAX_ROUNDS: usize = 4;

/// A connection to a server on which the client has opened the data root.
pub struct Wire {
    link: Link<Request, Reply>,
    last_id: u64,
    /// The ID and the weight of each request without its last reply.
    unanswered: VecDeque<(u64, usize)>,
    /// The number of requests after which the connection breaks.
    requests_left: usize,
}

#[derive(Debug, thiserror::Error)]
#[error("{self:?}")]
pub enum FlushError {
    /// The connection broke.
    Lost,
    /// The server could not make both sides equal, because these paths failed.
    Paths(Vec<FailedPath>),
    /// Everything else is equal, but these paths could not be read on the client. The server keeps what
    /// it has there.
    Unread(BTreeSet<String>),
    Server(Reply),
}

/// What a flush did that succeeded.
#[derive(Debug, Default)]
pub struct Flushed {
    /// The paths that something had changed on the server.
    pub drifted: BTreeSet<WirePath>,
    /// The number of messages that changed something.
    pub change_count: usize,
}

impl Wire {
    pub fn new(link: Link<Request, Reply>) -> Self {
        Self {
            link,
            // The tests open the data root and create the sync with other IDs.
            last_id: 1000,
            unanswered: VecDeque::new(),
            requests_left: usize::MAX,
        }
    }

    /// Breaks the connection after this number of requests.
    pub fn cut_after(mut self, requests: usize) -> Self {
        self.requests_left = requests;
        self
    }

    /// Sends a request, and takes the replies that arrive before there is room for it.
    async fn send(&mut self, message: Request, replies: &mut Vec<Reply>) -> Result<(), FlushError> {
        self.requests_left = self.requests_left.checked_sub(1).ok_or(FlushError::Lost)?;
        let weight = message.weight();
        let waiting = |unanswered: &VecDeque<(u64, usize)>| -> usize {
            unanswered.iter().map(|(_, weight)| weight).sum()
        };
        while waiting(&self.unanswered) + weight > MAX_UNANSWERED {
            self.receive(replies).await?;
        }
        self.last_id += 1;
        self.unanswered.push_back((self.last_id, weight));
        let mut frame = Frame {
            request_id: self.last_id,
            message,
        };
        loop {
            match self.link.outgoing.try_send(frame) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Closed(_)) => return Err(FlushError::Lost),
                Err(TrySendError::Full(unsent)) => frame = unsent,
            }
            let outgoing = self.link.outgoing.clone();
            tokio::select! {
                _ = outgoing.reserve() => {}
                received = self.receive(replies) => received?,
            }
        }
    }

    async fn receive(&mut self, replies: &mut Vec<Reply>) -> Result<(), FlushError> {
        let reply = self.link.incoming.recv().await.ok_or(FlushError::Lost)?;
        // The server handles the requests of one sync in their order.
        let (id, _) = self.unanswered.front().expect("a request waits");
        assert_eq!(reply.request_id, *id);
        match &reply.message {
            Reply::IndexPart(_) | Reply::Drifted(_) => {}
            _ => drop(self.unanswered.pop_front()),
        }
        replies.push(reply.message);
        Ok(())
    }

    /// Waits for the last reply to every request.
    async fn settle(&mut self, mut replies: Vec<Reply>) -> Result<Vec<Reply>, FlushError> {
        while !self.unanswered.is_empty() {
            self.receive(&mut replies).await?;
        }
        Ok(replies)
    }

    /// Sends a request, and returns all replies to it.
    pub async fn request(&mut self, message: Request) -> Result<Vec<Reply>, FlushError> {
        let mut replies = Vec::new();
        self.send(message, &mut replies).await?;
        self.settle(replies).await
    }

    /// Returns the paths that have drifted, and the server's index unless its digest is this one.
    pub async fn compare(
        &mut self,
        key: &SyncKey,
        digest: Digest,
        check: FileCheck,
    ) -> Result<(BTreeSet<WirePath>, Option<Index>), FlushError> {
        let request = Request::CompareIndex {
            key: key.clone(),
            digest,
            check,
        };
        let mut drifted = BTreeSet::new();
        let mut index = Index::new();
        for reply in self.request(request).await? {
            match reply {
                Reply::Drifted(paths) => drifted.extend(paths),
                Reply::IndexPart(part) => index.extend(part),
                Reply::IndexEqual => return Ok((drifted, None)),
                Reply::IndexEnd => {}
                reply => return Err(FlushError::Server(reply)),
            }
        }
        Ok((drifted, Some(index)))
    }
}

/// A directory on the client that has a copy on the server.
pub struct Driver {
    pub directory: PathBuf,
    pub cache: PathBuf,
    pub key: SyncKey,
}

impl Driver {
    pub fn scan(&self) -> Scan {
        Scan::run(&self.directory, &self.cache).unwrap()
    }

    /// Makes the server's copy equal to the directory. It succeeds only when the server said that both
    /// are equal, after it has checked its files.
    pub async fn flush(&self, wire: &mut Wire, check: FileCheck) -> Result<Flushed, FlushError> {
        let mut flushed = Flushed::default();
        let mut failed: Vec<FailedPath> = Vec::new();
        for _ in 0..MAX_ROUNDS {
            let scan = self.scan();
            let digest = Digest::of(&scan.index);
            let (drifted, server) = wire.compare(&self.key, digest, check).await?;
            let unread = scan.left_out.iter().filter(|one| one.reason.is_unread());
            let mut unread: BTreeSet<_> = unread.map(|one| one.path.clone()).collect();
            if server.is_none() && drifted.is_empty() && unread.is_empty() {
                return Ok(flushed);
            }
            let server = server.unwrap_or_else(|| scan.index.clone());
            let replies = self
                .send_differences(wire, &scan, &server, &drifted, &mut unread)
                .await?;
            if replies.is_empty() {
                return Err(FlushError::Unread(unread));
            }
            flushed.change_count += replies.len();
            flushed.drifted.extend(drifted);
            failed = Vec::new();
            for reply in replies {
                let Reply::Changed { failed: more } = reply else {
                    return Err(FlushError::Server(reply));
                };
                // Each later message with something below a path that failed names the path again.
                for one in more {
                    if !failed.iter().any(|first| covers(&first.path, &one.path)) {
                        failed.push(one);
                    }
                }
            }
        }
        Err(FlushError::Paths(failed))
    }

    async fn send_differences(
        &self,
        wire: &mut Wire,
        scan: &Scan,
        server: &Index,
        drifted: &BTreeSet<WirePath>,
        unread: &mut BTreeSet<String>,
    ) -> Result<Vec<Reply>, FlushError> {
        let differences = compare(&scan.index, server, |path, entry| scan.absence(path, entry));
        let mut puts: BTreeSet<_> = differences.create.iter().collect();
        puts.extend(&differences.change);
        puts.extend(drifted.iter().filter(|path| scan.index.contains_key(path)));
        // The scan can know a file from before that cannot be read now. The server must not lose what it
        // has in its place.
        let is_unread = |path: &WirePath| {
            let is_file = matches!(scan.index[path], Entry::File { .. });
            is_file && File::open(self.directory.join(path.as_str())).is_err()
        };
        let unreadable: Vec<_> = puts.extract_if(.., |path| is_unread(path)).collect();
        unread.extend(unreadable.iter().map(|path| path.as_str().to_owned()));

        let is_directory = |index: &Index, path| index.get(path) == Some(&Entry::Directory);
        let has_other_kind = differences
            .change
            .iter()
            .filter(|path| is_directory(&scan.index, *path) != is_directory(server, *path));
        let removed = differences.remove.iter().chain(has_other_kind);
        let removed = removed.map(|path| (path.clone(), Removal::Remove(path.clone())));
        let forgotten = differences.forget.iter();
        let forgotten = forgotten.map(|path| (path.clone(), Removal::Forget(path.clone())));
        let mut removals: BTreeMap<_, _> = removed.chain(forgotten).collect();
        removals.retain(|path, _| !unreadable.iter().any(|unread| covers(unread, path)));

        let mut replies = Vec::new();
        let mut batch = Batch::default();
        for (path, removal) in removals.into_iter().rev() {
            if !batch.has_room(&path, 0) {
                self.send_batch(wire, &mut batch, &mut replies).await?;
            }
            batch.paths_length += path.as_str().len();
            batch.removals.push(removal);
        }

        for path in puts {
            let place = self.directory.join(path.as_str());
            let entry = scan.index[path];
            let content = match entry {
                Entry::Directory => Vec::new(),
                Entry::Symlink(_) => {
                    let target = fs::read_link(&place).unwrap();
                    target.as_os_str().as_encoded_bytes().to_vec()
                }
                Entry::File { .. } if fs::metadata(&place).unwrap().len() > MAX_SMALL_FILE => {
                    // The directories that hold the file must be there first.
                    self.send_batch(wire, &mut batch, &mut replies).await?;
                    self.send_large_file(wire, path, &mut replies).await?;
                    continue;
                }
                Entry::File { .. } => fs::read(&place).unwrap(),
            };
            if !batch.has_room(path, content.len()) {
                self.send_batch(wire, &mut batch, &mut replies).await?;
            }
            batch.put(path, entry, &content);
        }
        self.send_batch(wire, &mut batch, &mut replies).await?;
        wire.settle(replies).await
    }

    async fn send_batch(
        &self,
        wire: &mut Wire,
        batch: &mut Batch,
        replies: &mut Vec<Reply>,
    ) -> Result<(), FlushError> {
        let batch = std::mem::take(batch);
        if batch.removals.is_empty() && batch.puts.is_empty() {
            return Ok(());
        }
        wire.send(batch.into_request(&self.key), replies).await
    }

    async fn send_large_file(
        &self,
        wire: &mut Wire,
        path: &WirePath,
        replies: &mut Vec<Reply>,
    ) -> Result<(), FlushError> {
        let mut file = File::open(self.directory.join(path.as_str())).unwrap();
        let start = Request::StartFile {
            key: self.key.clone(),
            path: path.clone(),
            size: file.metadata().unwrap().len(),
        };
        // An error for a file that is blocked ends the flush, so we have to wait for the answer.
        let settled = wire.settle(std::mem::take(replies)).await?;
        *replies = settled;
        let answer = wire.request(start).await?;
        let is_blocked = answer != [Reply::Changed { failed: Vec::new() }];
        replies.extend(answer);
        if is_blocked {
            return Ok(());
        }
        let mut hasher = blake3::Hasher::new();
        loop {
            let mut part = Vec::new();
            let limit = MAX_CONTENT_LENGTH as u64;
            file.by_ref().take(limit).read_to_end(&mut part).unwrap();
            if part.is_empty() {
                break;
            }
            hasher.update(&part);
            let data = Request::FileData {
                key: self.key.clone(),
                content: Compressed::new(&part),
            };
            wire.send(data, replies).await?;
        }
        let end = Request::EndFile {
            key: self.key.clone(),
            entry: Entry::file(ContentId(hasher.finalize().into())),
        };
        wire.send(end, replies).await
    }
}

/// Whether a path is `directory` or something below it.
pub fn covers(directory: &WirePath, path: &WirePath) -> bool {
    path.with_parents().any(|part| part == directory.as_str())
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

    fn put(&mut self, path: &WirePath, entry: Entry, content: &[u8]) {
        // The file can be newer than the scan.
        let entry = match entry {
            Entry::File { .. } => Entry::file(ContentId::of(content)),
            entry => entry,
        };
        self.paths_length += path.as_str().len();
        self.contents.extend_from_slice(content);
        self.puts.push(Put {
            path: path.clone(),
            entry,
            length: content.len() as u32,
        });
    }

    fn into_request(self, key: &SyncKey) -> Request {
        Request::Apply {
            key: key.clone(),
            changes: Changes {
                removals: self.removals,
                puts: self.puts,
                contents: Compressed::new(&self.contents),
            },
        }
    }
}
