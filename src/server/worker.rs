//! Per-sync workers that handle requests for each sync sequentially.
//!
//! Once a connection has opened the data root, only a sync's worker modifies its index and directory.
//! Workers for different syncs run concurrently.

use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::{
    sync::{Semaphore, SemaphorePermit, mpsc, watch},
    task::{JoinSet, spawn_blocking},
    time::sleep,
};

use super::{
    OpenRoot, ServeError,
    apply::Applied,
    check::{Learned, check, show_modes},
    directory::{Steps, SyncDirectory},
    incoming::Announced,
    index::IndexError,
    open_sync::OpenSync,
    records::Deletion,
    system::{directory_id, is_disk_full},
};
use crate::{
    protocol::{
        change::{Changes, FailedPath, Removal},
        frame::Frame,
        message::{Failure, FileCheck, MAX_OPEN_SYNCS, Reply, Request, SyncKey},
    },
    sync::{id::Id, index::Digest, name::SyncName, path::WirePath},
};

use joined::Joined;

#[cfg(test)]
use crate::test_moments::Moment;

mod joined;
#[cfg(test)]
mod tests;

/// Idle time after which a worker with no queued requests closes its sync, even if no other worker is
/// waiting for a slot. Does not apply while a large file transfer is active, because other files can
/// delay the next part on a slow link.
const IDLE_LIMIT: Duration = Duration::from_secs(60);

/// Interval between [`Reply::Working`] heartbeats while a request is making progress.
const WORKING_INTERVAL: Duration = Duration::from_secs(10);

/// Active sync workers for a connection. Dropping this aborts the worker tasks, though any in-flight
/// blocking request finishes before its worker drops.
///
/// A worker exits once it has no queued requests and no open sync.
pub struct Workers {
    shared: Arc<Shared>,
    running: JoinSet<Result<(), ServeError>>,
}

struct Shared {
    root: Arc<OpenRoot>,
    replies: mpsc::Sender<Frame<Reply>>,

    /// Keyed by sync name rather than ID so two syncs targeting the same directory still run sequentially.
    /// Each worker removes its own entry while holding the lock and only when its queue is empty, so no
    /// request is lost or overtakes an earlier one.
    queues: Mutex<BTreeMap<SyncName, Queue>>,

    /// Total [weight](Request::weight) of all queued and in-flight requests across all syncs.
    unanswered: AtomicUsize,

    /// Incremented when a request finishes and periodically as in-flight requests make progress.
    progress_count: AtomicUsize,

    may_open: Semaphore,

    /// Number of workers currently waiting for a `may_open` permit.
    waiting: watch::Sender<usize>,
}

struct Queue {
    requests: mpsc::UnboundedSender<Frame<Request>>,
    /// Total [weight](Request::weight) of queued and in-flight requests for this sync.
    unanswered: Arc<AtomicUsize>,
}

impl Workers {
    pub fn new(root: Arc<OpenRoot>, replies: mpsc::Sender<Frame<Reply>>) -> Self {
        Self {
            shared: Arc::new(Shared {
                root,
                replies,
                queues: Mutex::default(),
                unanswered: AtomicUsize::new(0),
                progress_count: AtomicUsize::new(0),
                may_open: Semaphore::new(MAX_OPEN_SYNCS),
                waiting: watch::Sender::new(0),
            }),
            running: JoinSet::new(),
        }
    }

    /// Enqueues a request for `name` without waiting, so a slow sync never blocks others. Returns
    /// [`ServeError::TooMuchUnanswered`] if the client exceeds the unanswered request weight limits.
    pub fn send(&mut self, name: &SyncName, request: Frame<Request>) -> Result<(), ServeError> {
        let mut queues = self.shared.queues.lock().unwrap();
        let queue = queues.entry(name.clone()).or_insert_with(|| {
            let (sender, requests) = mpsc::unbounded_channel();
            let unanswered = Arc::new(AtomicUsize::new(0));

            let worker = Worker::new(Arc::clone(&self.shared.root));
            let run = Run {
                name: name.clone(),
                shared: Arc::clone(&self.shared),
                requests,
                unanswered: Arc::clone(&unanswered),
            };
            self.running.spawn(run.work(worker));

            Queue {
                requests: sender,
                unanswered,
            }
        });

        let weight = request.message.weight();
        let [max_of_sync, max_of_all] = request.message.limits();
        let add_to =
            |unanswered: &AtomicUsize| unanswered.fetch_add(weight, Ordering::Relaxed) + weight;
        if add_to(&queue.unanswered) > max_of_sync || add_to(&self.shared.unanswered) > max_of_all {
            return Err(ServeError::TooMuchUnanswered);
        }

        // A worker drops its receiver before removing its queue only after an error, which `ended` reports.
        let _ = queue.requests.send(request);
        Ok(())
    }

    pub fn count(&self) -> usize {
        self.running.len()
    }

    /// Waits for the next worker to exit, returning `None` if no workers are running.
    pub async fn ended(&mut self) -> Option<Result<(), ServeError>> {
        let ended = self.running.join_next().await?;
        Some(ended.expect("a worker does not panic"))
    }
}

/// Async driver state for one sync worker.
struct Run {
    name: SyncName,
    shared: Arc<Shared>,
    requests: mpsc::UnboundedReceiver<Frame<Request>>,
    unanswered: Arc<AtomicUsize>,
}

impl Run {
    async fn work(mut self, mut worker: Worker) -> Result<(), ServeError> {
        while let Some(first) = self.requests.recv().await {
            worker = self.answer_while_open(worker, first).await?;

            let mut queues = self.shared.queues.lock().unwrap();
            if self.requests.is_empty() {
                queues.remove(&self.name);
                return Ok(());
            }
        }

        Ok(())
    }

    /// Answers `first` and the requests after it for as long as the sync can stay open, while holding an
    /// open-sync permit. Closes the sync before releasing the permit, unless the task is aborted.
    async fn answer_while_open(
        &mut self,
        mut worker: Worker,
        first: Frame<Request>,
    ) -> Result<Worker, ServeError> {
        let shared = Arc::clone(&self.shared);

        // Wait time depends on the currently open syncs, so track overall progress across
        // all syncs while waiting for a permit.
        let mut last_count = shared.progress_count.load(Ordering::Relaxed);
        let has_got_further = || {
            let count = shared.progress_count.load(Ordering::Relaxed);
            std::mem::replace(&mut last_count, count) != count
        };
        let _permit = self
            .report(first.request_id, shared.wait_for_permit(), has_got_further)
            .await;

        let mut next = Some(first);
        while let Some(request) = next {
            next = None;
            let mut joined = Joined::new(request);
            while next.is_none()
                && let Ok(waiting) = self.requests.try_recv()
            {
                next = joined.add(waiting);
            }

            worker = self.answer(worker, joined.requests).await?;
            if next.is_none() {
                next = self.next(&worker).await;
            }
        }

        worker = blocking(move || {
            worker.close();
            worker
        })
        .await;
        Ok(worker)
    }

    /// Waits for the next request while the sync can stay open, or returns `None` when the worker should
    /// release its open-sync permit and close the sync.
    async fn next(&mut self, worker: &Worker) -> Option<Frame<Request>> {
        if let Ok(request) = self.requests.try_recv() {
            return Some(request);
        }

        let is_receiving = worker.open.as_ref()?.is_receiving();
        let mut waiting = self.shared.waiting.subscribe();
        tokio::select! {
            biased;
            request = self.requests.recv() => request,
            _ = waiting.wait_for(|count| *count > 0), if !is_receiving => None,
            () = sleep(IDLE_LIMIT), if !is_receiving => None,
        }
    }

    /// Answers requests that were [joined](Joined).
    async fn answer(
        &self,
        mut worker: Worker,
        requests: Vec<Frame<Request>>,
    ) -> Result<Worker, ServeError> {
        let weight = requests.iter().map(|one| one.message.weight()).sum();
        let (request_ids, requests): (Vec<_>, Vec<_>) = requests
            .into_iter()
            .map(|one| (one.request_id, one.message))
            .unzip();
        let request_id = request_ids[0];

        let parts = self.shared.replies.clone();
        // Back-pressure on a slow client so only a few reply parts stay buffered in memory.
        let send = move |message| {
            let part = Frame {
                request_id,
                message,
            };
            parts.blocking_send(part).is_ok()
        };

        let has_got_further = self.follow(Arc::clone(&worker.steps));
        let answering = blocking(move || {
            let replies = worker.answer_all(requests, &send);
            (worker, replies)
        });
        let (mut worker, replies) = self.report(request_id, answering, has_got_further).await;
        let is_replaced = replies.contains(&Reply::RootReplaced);

        // Release the weight budget before sending the reply, because the client can send more immediately.
        self.unanswered.fetch_sub(weight, Ordering::Relaxed);
        self.shared.unanswered.fetch_sub(weight, Ordering::Relaxed);
        self.shared.progress_count.fetch_add(1, Ordering::Relaxed);

        for (request_id, message) in request_ids.into_iter().zip(replies) {
            let reply = Frame {
                request_id,
                message,
            };
            // Sending fails only after the connection closes, which `serve` handles.
            let _ = self.shared.replies.send(reply).await;
        }

        if is_replaced {
            return Err(ServeError::RootReplaced);
        }

        let has_confirmed = |open: &OpenSync| !open.confirmed.is_empty();
        if worker.open.as_ref().is_some_and(has_confirmed) {
            worker = blocking(move || {
                worker.save_confirmed();
                worker
            })
            .await;
        }
        Ok(worker)
    }

    /// Returns a callback reporting whether this request has made progress since the last call. Also bumps
    /// `progress_count` so workers waiting for an open-sync permit know work is still moving.
    fn follow(&self, steps: Arc<Steps>) -> impl FnMut() -> bool {
        let mut last_count = steps.count();
        move || {
            let count = steps.count();
            let has_got_further = std::mem::replace(&mut last_count, count) != count;
            if has_got_further {
                self.shared.progress_count.fetch_add(1, Ordering::Relaxed);
            }
            has_got_further
        }
    }

    /// Awaits `work`, sending [`Reply::Working`] every [`WORKING_INTERVAL`] while progress continues.
    async fn report<T>(
        &self,
        request_id: u64,
        work: impl Future<Output = T>,
        mut has_got_further: impl FnMut() -> bool,
    ) -> T {
        tokio::pin!(work);
        loop {
            tokio::select! {
                biased;
                done = &mut work => return done,
                () = sleep(WORKING_INTERVAL) => {}
            }

            if has_got_further() {
                let working = Frame {
                    request_id,
                    message: Reply::Working,
                };
                // Drop the heartbeat if the reply queue is full so a client not reading replies
                // cannot stall the work.
                let _ = self.shared.replies.try_send(working);
            }
        }
    }
}

impl Shared {
    /// Acquires an open-sync permit, signalling idle workers to close their syncs if none is free.
    async fn wait_for_permit(&self) -> SemaphorePermit<'_> {
        if let Ok(permit) = self.may_open.try_acquire() {
            return permit;
        }

        self.waiting.send_modify(|count| *count += 1);
        let permit = self.may_open.acquire().await;
        self.waiting.send_modify(|count| *count -= 1);
        permit.expect("nothing closes the semaphore")
    }
}

async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    spawn_blocking(work)
        .await
        .expect("a request does not panic")
}

struct Worker {
    /// Currently open sync, or `None` when closed.
    open: Option<OpenSync>,
    root: Arc<OpenRoot>,
    steps: Arc<Steps>,
}

impl Drop for Worker {
    /// Closes the open sync on a blocking thread so flushing the index to disk does not stall the event
    /// loop.
    fn drop(&mut self) {
        if let Some(open) = self.open.take() {
            let root = Arc::clone(&self.root);
            spawn_blocking(move || {
                drop(open);
                // Drop `root` after `open` because dropping `root` can release the data root lock,
                // and the next connection could not open the index until it is closed.
                drop(root);
            });
        }
    }
}

impl Worker {
    fn new(root: Arc<OpenRoot>) -> Self {
        Self {
            root,
            open: None,
            steps: Arc::default(),
        }
    }

    /// Handles [joined](Joined) requests and returns the final reply to each. Preceding multi-part replies
    /// are sent through `send`, which returns false once the connection has closed.
    fn answer_all(&mut self, requests: Vec<Request>, send: &dyn Fn(Reply) -> bool) -> Vec<Reply> {
        let count = requests.len();
        if !self.root.records.is_in_place() {
            return vec![Reply::RootReplaced; count];
        }

        let mut requests = requests.into_iter();
        let request = requests.next().expect("there is at least one");

        let key = request.key().expect("the request is about a sync").clone();

        if request.gives_up_file()
            && let Some(open) = &mut self.open
        {
            open.give_up_file();
        }

        let mut applied = Vec::new();
        let (action, answered) = match request {
            Request::OpenRoot { .. }
            | Request::CheckOwner { .. }
            | Request::AddRelay { .. }
            | Request::ListSyncs => {
                unreachable!("the request is about a sync")
            }
            Request::CreateSync(_) => ("create", self.create(&key, None)),
            Request::ListPaths { new, .. } => ("list the files in", self.list_paths(&key, &new)),
            Request::CreateWithCopy { base, skipped, .. } => {
                ("create", self.create(&key, Some((&base, &skipped))))
            }
            Request::DeleteSync(_) => ("delete", self.delete(&key)),
            Request::CompareIndex { digest, check, .. } => (
                "compare the files in",
                self.compare(&key, &digest, check, send),
            ),

            Request::Apply { base, changes, .. } => {
                // If the base directory is unavailable, omit it and let the client send the files.
                let base_directory = base.and_then(|base| {
                    let records = &self.root.records;
                    records.existing_directory(&base, &self.steps).ok()
                });

                let following = requests.map(|request| match request {
                    Request::Apply { changes, .. } => changes,
                    _ => unreachable!("no other request joins"),
                });
                applied = [changes].into_iter().chain(following).collect();
                let change = |sync: &mut OpenSync, directory: &_| {
                    sync.apply(directory, base_directory.as_ref(), &applied)
                };
                ("update the files in", self.change(&key, change))
            }

            Request::ListBlocks { path, size, .. } => {
                ("read a file in", self.list_blocks(&key, &path, size))
            }

            Request::StartFile {
                number,
                path,
                size,
                block_length,
                copies,
                ..
            } => {
                let announced = Announced {
                    path,
                    size,
                    block_length,
                    copies,
                };
                let start = |sync: &mut OpenSync, directory: &_| {
                    sync.file_number = number;
                    sync.start_file(directory, announced)
                };
                ("receive a file for", self.change(&key, start))
            }

            Request::FileData { content, .. } => {
                let add =
                    |sync: &mut OpenSync, directory: &_| sync.add_to_file(directory, &content);
                ("receive a file for", self.change(&key, add))
            }

            Request::EndFile { entry, .. } => {
                let end = |sync: &mut OpenSync, _: &_| sync.end_file(entry);
                ("receive a file for", self.change(&key, end))
            }

            Request::PlaceFiles { first, .. } => {
                let place = |sync: &mut OpenSync, directory: &_| sync.place_files(directory, first);
                ("update the files in", self.change(&key, place))
            }

            Request::GiveUpFiles { number, .. } => {
                if let Some(open) = &mut self.open {
                    open.give_up_files(number);
                }
                return vec![Reply::FilesGivenUp];
            }
        };

        match answered {
            Ok(Reply::Changed {
                failed,
                overwritten,
            }) if applied.len() > 1 => applied
                .iter()
                .map(|changes| changed_by(changes, &failed, &overwritten))
                .collect(),
            Ok(reply) => vec![reply],
            Err(error) => {
                self.close();
                vec![Self::failure_reply(action, &key.name, error); count]
            }
        }
    }

    fn failure_reply(action: &str, name: &SyncName, error: IndexError) -> Reply {
        match error {
            IndexError::Lost(reason) => Reply::IndexLost(Failure(reason)),
            IndexError::Io(error) => {
                let failure = Failure(format!("could not {action} `{name}`: {error}"));
                if is_disk_full(&error) {
                    Reply::DiskFull(failure)
                } else {
                    Reply::Failed(failure)
                }
            }
        }
    }

    fn create(
        &mut self,
        key: &SyncKey,
        copy: Option<(&SyncKey, &[WirePath])>,
    ) -> Result<Reply, IndexError> {
        // `records.create` can replace the index if someone deleted the sync directory, so close it first.
        self.close();

        let created = self.root.records.create(&self.root.client, key, copy)?;
        Ok(match created {
            Ok(left_out) => Reply::SyncCreated(left_out),
            Err(refusal) => Reply::CreationRefused(refusal),
        })
    }

    fn list_paths(&mut self, key: &SyncKey, new: &Id) -> Result<Reply, IndexError> {
        let root = Arc::clone(&self.root);
        root.records.list_paths(&self.open(key)?.index, new)?;
        Ok(Reply::PathsListed)
    }

    fn delete(&mut self, key: &SyncKey) -> Result<Reply, IndexError> {
        if !self.root.records.has(key)? {
            // Any currently open sync has a different ID and may have a large file in flight, so do not
            // close it.
            return Ok(Reply::SyncDeleted {
                had_directory: false,
            });
        }

        // Close the open index before deleting it so its unlinked file does not keep holding disk space.
        self.close();
        Ok(match self.root.records.delete(key)? {
            Deletion::Done { had_directory } => Reply::SyncDeleted { had_directory },
            Deletion::ProgramRuns => Reply::ProgramRuns,
        })
    }

    fn compare(
        &mut self,
        key: &SyncKey,
        digest: &Digest,
        file_check: FileCheck,
        send: &dyn Fn(Reply) -> bool,
    ) -> Result<Reply, IndexError> {
        let root = Arc::clone(&self.root);
        let steps = Arc::clone(&self.steps);
        let sync = self.open(key)?;
        let index = &sync.index;

        let reads_all = match file_check {
            FileCheck::None => None,
            FileCheck::Modes | FileCheck::Changed => Some(false),
            FileCheck::All => Some(true),
        };

        let mut learned = Learned::default();
        let ours = match reads_all {
            None => index.digest(),
            Some(reads_all) => {
                let directory = root.records.directory(key, &steps)?;
                send(Reply::Compares(directory_id(&directory.directory)?));
                check(&directory, index, reads_all, &mut learned, send)
            }
        };

        // Clear `seen` metadata on drifted paths so a later check cannot falsely report both sides equal.
        index.set_all(&learned.disproved)?;
        let ours = ours?;

        let reply = if ours == *digest {
            Reply::IndexEqual
        } else {
            let directory = match file_check {
                // If the directory cannot be opened, leave unspecified executable bits unset.
                FileCheck::Modes | FileCheck::All => root.records.directory(key, &steps).ok(),
                FileCheck::None | FileCheck::Changed => None,
            };

            let mut position = directory.as_ref().map(SyncDirectory::position);
            index.send_parts(|mut part| {
                if let Some(position) = &mut position {
                    show_modes(position, &mut part);
                }
                send(Reply::IndexPart(part))
            })?;

            Reply::IndexEnd
        };

        sync.confirmed = learned.confirmed;
        Ok(reply)
    }

    /// Saves what the last request has confirmed. This happens after the reply, so that the client does not
    /// wait for the disk, and learns what we overwrote even if the disk is full.
    fn save_confirmed(&mut self) {
        let Some(open) = &mut self.open else {
            return;
        };

        // If writing fails (for example on a full disk), close the index so the next request reopens it.
        let confirmed = std::mem::take(&mut open.confirmed);
        if open.index.set_all(&confirmed).is_err() {
            self.close();
        }
    }

    fn list_blocks(
        &mut self,
        key: &SyncKey,
        path: &WirePath,
        size: u64,
    ) -> Result<Reply, IndexError> {
        let root = Arc::clone(&self.root);
        let steps = Arc::clone(&self.steps);
        let sync = self.open(key)?;
        let directory = root.records.directory(key, &steps)?;
        Ok(Reply::Blocks(sync.list_blocks(&directory, path, size)?))
    }

    /// Runs a file-changing request and replies with any failed and overwritten paths.
    fn change(
        &mut self,
        key: &SyncKey,
        change: impl FnOnce(&mut OpenSync, &SyncDirectory) -> Result<Applied, IndexError>,
    ) -> Result<Reply, IndexError> {
        let root = Arc::clone(&self.root);
        let steps = Arc::clone(&self.steps);

        // Open the sync first so we verify `key` owns the sync directory before opening it.
        let sync = self.open(key)?;
        let directory = root.records.directory(key, &steps)?;

        let Applied {
            failed,
            overwritten,
            corrections,
            unused,
            confirmed,
        } = change(sync, &directory)?;
        sync.confirmed = confirmed;
        let is_corrected = sync.index.set_all(&corrections).is_ok();

        #[cfg(test)]
        super::apply::reach(&directory, Moment::Between);

        if is_corrected {
            for staged in &unused {
                sync.staging.discard(staged);
            }
        } else {
            // The client has to learn what we overwrote even if this fails (for example on a full disk). The
            // staged files stay, so the next request corrects the index when it opens the sync again.
            self.close();
        }

        Ok(Reply::Changed {
            failed,
            overwritten,
        })
    }

    fn open(&mut self, key: &SyncKey) -> Result<&mut OpenSync, IndexError> {
        let is_current = self
            .open
            .as_ref()
            .is_some_and(|open| self.root.records.is_current(open, key));
        if !is_current {
            self.close();
            self.open = Some(self.root.records.open_sync(key)?);
        }

        Ok(self.open.as_mut().expect("we have just opened it"))
    }

    /// Closes the open sync (required after an index error) and empties its staging directory to free space.
    fn close(&mut self) {
        if let Some(open) = self.open.take() {
            let id = open.key.id.clone();
            drop(open);
            // Any failure here is retried on the next `open_sync`.
            let _ = self.root.records.empty_staging(&id);
        }
    }
}

/// Returns the reply to the request with `changes`, given all `failed` and `overwritten` paths of the
/// requests that were applied in the same step. Every path inside a failed directory has failed too, also in
/// other requests.
fn changed_by(changes: &Changes, failed: &[FailedPath], overwritten: &[WirePath]) -> Reply {
    let removals = changes.removals.iter().map(Removal::path);
    let paths: HashSet<_> = removals
        .chain(changes.puts.iter().map(|put| &put.path))
        .collect();
    let with_parents: HashSet<_> = paths.iter().flat_map(|path| path.with_parents()).collect();

    Reply::Changed {
        failed: failed
            .iter()
            .filter(|one| with_parents.contains(one.path.as_str()))
            .cloned()
            .collect(),
        overwritten: overwritten
            .iter()
            .filter(|path| paths.contains(path))
            .cloned()
            .collect(),
    }
}
