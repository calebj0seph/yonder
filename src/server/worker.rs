//! Per-sync workers that handle requests for each sync sequentially.
//!
//! Once a connection has opened the data root, only a sync's worker modifies its index and directory.
//! Workers for different syncs run concurrently.

use std::{
    collections::BTreeMap,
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
    apply::{Applied, Correction},
    check::{Learned, check, show_modes},
    directory::{Steps, SyncDirectory},
    index::IndexError,
    open_sync::OpenSync,
    records::Deletion,
    system::{directory_id, is_disk_full},
};
use crate::{
    protocol::{
        frame::Frame,
        message::{Failure, FileCheck, MAX_OPEN_SYNCS, Reply, Request, SyncKey},
        recipe::ChunkSet,
    },
    sync::{id::Id, index::Digest, name::SyncName, path::WirePath},
};

#[cfg(test)]
use crate::test_moments::Moment;

#[cfg(test)]
mod tests;

/// Idle time after which a worker with no queued requests closes its sync, even if no other worker is
/// waiting for a slot. Does not apply while a large file transfer is active, because other files can
/// delay the next part on a slow link.
const IDLE_LIMIT: Duration = Duration::from_secs(60);

/// Interval between [`Reply::Working`] heartbeats while a request is making progress.
const WORKING_INTERVAL: Duration = Duration::from_secs(10);

/// Maximum total bytes of overwritten paths retained from failed requests. They are reported in the next
/// [`Reply::Changed`], which must still fit in one frame alongside that request's own paths.
const MAX_OVERWRITTEN_LENGTH: usize = 64 * 1024;

/// Active sync workers for a connection. Dropping this aborts the worker tasks, though any in-flight
/// blocking request finishes before its worker drops.
///
/// A worker exits once it has no queued requests, no open sync, and no pending corrections or overwritten
/// paths to report.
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

            if worker.can_end() {
                let mut queues = self.shared.queues.lock().unwrap();
                if self.requests.is_empty() {
                    queues.remove(&self.name);
                    return Ok(());
                }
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
            worker = self.answer(worker, request).await?;
            next = self.next(&worker).await;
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

    async fn answer(
        &self,
        mut worker: Worker,
        Frame {
            request_id,
            message: request,
        }: Frame<Request>,
    ) -> Result<Worker, ServeError> {
        let weight = request.weight();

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
            let message = worker.answer(request, &send);
            (worker, message)
        });
        let (worker, message) = self.report(request_id, answering, has_got_further).await;
        let is_replaced = message == Reply::RootReplaced;

        // Release the weight budget before sending the reply, because the client can send more immediately.
        self.unanswered.fetch_sub(weight, Ordering::Relaxed);
        self.shared.unanswered.fetch_sub(weight, Ordering::Relaxed);
        self.shared.progress_count.fetch_add(1, Ordering::Relaxed);

        let reply = Frame {
            request_id,
            message,
        };
        // Sending fails only after the connection closes, which `serve` handles.
        let _ = self.shared.replies.send(reply).await;

        if is_replaced {
            return Err(ServeError::RootReplaced);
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
    /// Pending index corrections from an earlier failure, applied before the index is used again.
    corrections: Vec<Correction>,
    /// Overwritten paths recorded before a request failed, carried over to the next [`Reply::Changed`].
    overwritten: Vec<WirePath>,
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
            corrections: Vec::new(),
            overwritten: Vec::new(),
            steps: Arc::default(),
        }
    }

    /// Returns whether the worker holds no pending state that a later request needs.
    fn can_end(&self) -> bool {
        self.corrections.is_empty() && self.overwritten.is_empty()
    }

    /// Handles one request and returns its final reply. Preceding multi-part replies are sent through
    /// `send`, which returns false once the connection has closed.
    fn answer(&mut self, request: Request, send: &dyn Fn(Reply) -> bool) -> Reply {
        if !self.root.records.is_in_place() {
            return Reply::RootReplaced;
        }

        let key = request.key().expect("the request is about a sync").clone();

        if request.gives_up_file()
            && let Some(open) = &mut self.open
        {
            open.give_up_file();
        }

        let (action, answered) = match request {
            Request::OpenRoot { .. } | Request::ListSyncs => {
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

                let change = |sync: &mut OpenSync, directory: &_, overwritten: &mut _| {
                    sync.apply(directory, base_directory.as_ref(), &changes, overwritten)
                };
                ("update the files in", self.change(&key, change))
            }

            Request::StartFile {
                number,
                path,
                size,
                transfer,
                ..
            } => {
                let room = Arc::clone(&self.root.recipe_room);
                let start = |sync: &mut OpenSync, directory: &_, _: &mut _| {
                    sync.file_number = number;
                    sync.start_file(directory, path, size, transfer, &room)
                };
                ("receive a file for", self.change(&key, start))
            }

            Request::AddToRecipe { chunks, .. } => {
                let add = |sync: &mut OpenSync, directory: &_, _: &mut _| {
                    let (missing, applied) = sync.add_to_recipe(directory, &chunks)?;
                    if missing != ChunkSet::default() {
                        send(Reply::Missing(missing));
                    }
                    Ok(applied)
                };
                ("receive a file for", self.change(&key, add))
            }

            Request::FileData { content, .. } => {
                let add = |sync: &mut OpenSync, directory: &_, _: &mut _| {
                    sync.add_to_file(directory, &content)
                };
                ("receive a file for", self.change(&key, add))
            }

            Request::EndFile { entry, .. } => {
                let end = |sync: &mut OpenSync, directory: &_, overwritten: &mut _| {
                    sync.end_file(directory, entry, overwritten)
                };
                ("receive a file for", self.change(&key, end))
            }

            Request::GiveUpFile { number, .. } => {
                if let Some(open) = &mut self.open
                    && open.file_number == number
                {
                    open.give_up_file();
                }
                return Reply::FileGivenUp;
            }

            Request::StorePart(_) => return Reply::Stored(false),
        };

        answered.unwrap_or_else(|error| {
            self.close();
            Self::failure_reply(action, &key.name, error)
        })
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

        // Any pending corrections belonged to the old index. If the existing index is kept, the next check
        // finds those changed files again.
        self.corrections.clear();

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
        let deletion = self.root.records.delete(key)?;
        self.corrections.clear();
        self.overwritten.clear();

        Ok(match deletion {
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
        let index = &self.open(key)?.index;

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
        self.corrections = learned.disproved;
        self.correct()?;
        let ours = ours?;

        let index = &self.open(key)?.index;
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

        // Saving confirmed `seen` metadata only speeds up future checks, so the reply is still valid if
        // writing fails (for example on a full disk). Close the index so the next request reopens it.
        if index.set_all(&learned.confirmed).is_err() {
            self.close();
        }

        Ok(reply)
    }

    /// Runs a file-changing request and replies with any failed and overwritten paths.
    fn change(
        &mut self,
        key: &SyncKey,
        change: impl FnOnce(
            &mut OpenSync,
            &SyncDirectory,
            &mut Vec<WirePath>,
        ) -> Result<Applied, IndexError>,
    ) -> Result<Reply, IndexError> {
        let root = Arc::clone(&self.root);
        let steps = Arc::clone(&self.steps);
        let mut overwritten = std::mem::take(&mut self.overwritten);

        let changed = (|| {
            // Open the sync first so we verify `key` owns the sync directory before opening it.
            let sync = self.open(key)?;
            let directory = root.records.directory(key, &steps)?;

            let Applied {
                failed,
                corrections,
                unused,
            } = change(sync, &directory, &mut overwritten)?;
            self.corrections = corrections;
            self.correct()?;

            #[cfg(test)]
            super::apply::reach(&directory, Moment::Between);

            if let Some(open) = &self.open {
                for staged in &unused {
                    open.staging.discard(staged);
                }
            }

            Ok(failed)
        })();

        match changed {
            Ok(failed) => Ok(Reply::Changed {
                failed,
                overwritten,
            }),
            Err(error) => {
                let mut length = 0;
                overwritten.retain(|path| {
                    length += path.as_str().len();
                    length <= MAX_OVERWRITTEN_LENGTH
                });

                self.overwritten = overwritten;
                Err(error)
            }
        }
    }

    fn open(&mut self, key: &SyncKey) -> Result<&mut OpenSync, IndexError> {
        let is_current = self
            .open
            .as_ref()
            .is_some_and(|open| self.root.records.is_current(open, key));
        if !is_current {
            self.close();
            self.open = Some(self.root.records.open_sync(key)?);
            self.correct()?;
        }

        Ok(self.open.as_mut().expect("we have just opened it"))
    }

    /// Applies pending index corrections. If writing fails, they remain queued for the next request to
    /// retry before doing anything else.
    fn correct(&mut self) -> Result<(), IndexError> {
        if let Some(open) = &self.open {
            open.index.set_all(&self.corrections)?;
            self.corrections.clear();
        }
        Ok(())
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
