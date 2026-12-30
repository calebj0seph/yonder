//! The worker of each sync, which handles every request about it, one after the other.
//!
//! Only the worker uses the index and the directory of its sync. The workers of different syncs run at
//! the same time.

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

/// The time after which a worker without a request closes its sync, even if no other worker waits. A worker
/// with a large file on its way waits longer, because other files can hold up the next part on a slow line.
const IDLE_LIMIT: Duration = Duration::from_secs(60);

/// The time after which a client learns that its request is still in progress.
const WORKING_INTERVAL: Duration = Duration::from_secs(10);

/// The most bytes of the paths that we keep from requests that failed. The next answer names them, and has
/// to fit into a frame with the paths of its own request.
const MAX_OVERWRITTEN_LENGTH: usize = 64 * 1024;

/// The workers of a connection. Dropping it ends each one after its current request.
///
/// A worker ends when it has no request and no open sync, so there are never more of them than syncs
/// that the client uses at the moment.
pub struct Workers {
    shared: Arc<Shared>,
    running: JoinSet<Result<(), ServeError>>,
}

struct Shared {
    root: Arc<OpenRoot>,
    replies: mpsc::Sender<Frame<Reply>>,
    /// By name and not by ID, because two syncs that want the same directory must also take turns. A
    /// worker removes its own queue, while it holds the lock and the queue is empty. A request is
    /// therefore never lost, and never overtakes one before it.
    queues: Mutex<BTreeMap<SyncName, Queue>>,
    /// The [weight](Request::weight) of the requests in all queues and of the current ones.
    unanswered: AtomicUsize,
    /// Grows with each answer, and from time to time while a request gets further.
    progress_count: AtomicUsize,
    may_open: Semaphore,
    /// The number of workers that wait for `may_open`.
    waiting: watch::Sender<usize>,
}

struct Queue {
    requests: mpsc::UnboundedSender<Frame<Request>>,
    /// The [weight](Request::weight) of the requests in the queue and of the current one.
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

    /// Gives a request about the sync `name` to its worker. This never waits, so a slow sync does not
    /// hold up the others. It fails when the client has sent too much without waiting for an answer.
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
        // The worker ends before its queue only after an error, which `ended` returns.
        let _ = queue.requests.send(request);
        Ok(())
    }

    pub fn count(&self) -> usize {
        self.running.len()
    }

    /// Waits until a worker ends, and returns `None` when there is none.
    pub async fn ended(&mut self) -> Option<Result<(), ServeError>> {
        let ended = self.running.join_next().await?;
        Some(ended.expect("a worker does not panic"))
    }
}

/// What a worker needs besides its sync.
struct Run {
    name: SyncName,
    shared: Arc<Shared>,
    requests: mpsc::UnboundedReceiver<Frame<Request>>,
    unanswered: Arc<AtomicUsize>,
}

impl Run {
    async fn work(mut self, mut worker: Worker) -> Result<(), ServeError> {
        while let Some(first) = self.requests.recv().await {
            {
                let shared = Arc::clone(&self.shared);
                let permit = shared.wait_for_permit();
                // The syncs that are open decide how long this takes.
                let mut last_count = shared.progress_count.load(Ordering::Relaxed);
                let has_got_further = || {
                    let count = shared.progress_count.load(Ordering::Relaxed);
                    std::mem::replace(&mut last_count, count) != count
                };
                let _permit = self.report(first.request_id, permit, has_got_further).await;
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
            }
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

    /// Waits for the next request while the worker can keep its sync open. Returns `None` when it has to
    /// close it.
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
        // Waits for a client that reads slowly, so that only a few parts are in memory.
        let send = move |message| {
            let part = Frame {
                request_id,
                message,
            };
            parts.blocking_send(part).is_ok()
        };
        let has_got_further = self.follow(Arc::clone(&worker.steps));
        let answered = blocking(move || {
            let reply = worker.answer(request, &send);
            (worker, reply)
        });
        let (worker, message) = self.report(request_id, answered, has_got_further).await;
        let is_replaced = message == Reply::RootReplaced;
        // The client can send more as soon as it has the reply.
        self.unanswered.fetch_sub(weight, Ordering::Relaxed);
        self.shared.unanswered.fetch_sub(weight, Ordering::Relaxed);
        self.shared.progress_count.fetch_add(1, Ordering::Relaxed);
        let reply = Frame {
            request_id,
            message,
        };
        // Sending fails only when the connection has ended, which `serve` notices.
        let _ = self.shared.replies.send(reply).await;
        if is_replaced {
            return Err(ServeError::RootReplaced);
        }
        Ok(worker)
    }

    /// Returns what says whether the work on a request has got further since the last call. This also shows
    /// the syncs that wait for a place that they do not wait in vain.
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

    /// Waits for work on a request, and tells the client from time to time when it has got further.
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
                // A client that takes no replies must not stop the work.
                let _ = self.shared.replies.try_send(working);
            }
        }
    }
}

impl Shared {
    /// Waits until the worker may open its sync, and asks those without a request to close theirs.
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
    let done = spawn_blocking(work).await;
    done.expect("a request does not panic")
}

struct Worker {
    /// `None` before the first request that needs it, and after an error.
    open: Option<OpenSync>,
    root: Arc<OpenRoot>,
    /// What the index must say before we use it again, because writing that failed.
    corrections: Vec<Correction>,
    /// Paths that a request has overwritten before it failed. The next answer names them.
    overwritten: Vec<WirePath>,
    steps: Arc<Steps>,
}

impl Drop for Worker {
    /// Closes the index on a thread of its own, because that writes to the disk and the event loop has to go on.
    fn drop(&mut self) {
        if let Some(open) = self.open.take() {
            let root = Arc::clone(&self.root);
            spawn_blocking(move || {
                drop(open);
                // This can release the lock on the data root. The next connection could not open the index before
                // it is closed.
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

    /// Whether nothing is lost with the worker that a later request needs.
    fn can_end(&self) -> bool {
        self.corrections.is_empty() && self.overwritten.is_empty()
    }

    /// Returns the last reply to a request. Earlier ones go through `send`, which returns false when
    /// the client has gone.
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
            Request::ListPaths { new, .. } => ("list the files of", self.list_paths(&key, &new)),
            Request::CreateWithCopy { base, skipped, .. } => {
                ("create", self.create(&key, Some((&base, &skipped))))
            }
            Request::DeleteSync(_) => ("delete", self.delete(&key)),
            Request::CompareIndex { digest, check, .. } => (
                "compare the files of",
                self.compare(&key, &digest, check, send),
            ),
            Request::Apply { base, changes, .. } => {
                // Without a base that can be used, the client sends the files.
                let base = base.and_then(|base| {
                    let records = &self.root.records;
                    records.existing_directory(&base, &self.steps).ok()
                });
                let change = |sync: &mut OpenSync, directory: &_, overwritten: &mut _| {
                    sync.apply(directory, base.as_ref(), &changes, overwritten)
                };
                ("change the files of", self.change(&key, change))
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
                ("receive a file of", self.change(&key, start))
            }
            Request::AddToRecipe { chunks, .. } => {
                let add = |sync: &mut OpenSync, directory: &_, _: &mut _| {
                    let (missing, applied) = sync.add_to_recipe(directory, &chunks)?;
                    if missing != ChunkSet::default() {
                        send(Reply::Missing(missing));
                    }
                    Ok(applied)
                };
                ("receive a file of", self.change(&key, add))
            }
            Request::FileData { content, .. } => {
                let add = |sync: &mut OpenSync, directory: &_, _: &mut _| {
                    sync.add_to_file(directory, &content)
                };
                ("receive a file of", self.change(&key, add))
            }
            Request::EndFile { entry, .. } => {
                let end = |sync: &mut OpenSync, directory: &_, overwritten: &mut _| {
                    sync.end_file(directory, entry, overwritten)
                };
                ("receive a file of", self.change(&key, end))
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
            match error {
                IndexError::Lost(reason) => Reply::IndexLost(Failure(reason)),
                IndexError::Io(error) => {
                    let name = &key.name;
                    let failure = Failure(format!("could not {action} `{name}`: {error}"));
                    if is_disk_full(&error) {
                        Reply::DiskFull(failure)
                    } else {
                        Reply::Failed(failure)
                    }
                }
            }
        })
    }

    fn create(
        &mut self,
        key: &SyncKey,
        copy: Option<(&SyncKey, &[WirePath])>,
    ) -> Result<Reply, IndexError> {
        // It can replace the index of a directory that someone has deleted.
        self.close();
        // They are about the old index then. In one that stays, the next check finds the changed files again.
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
            // The sync that is open here is another one, and can have a file on its way.
            return Ok(Reply::SyncDeleted {
                had_directory: false,
            });
        }
        // An open file would take up space until we close it.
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
        // Without this, a later check could say that both sides are equal.
        self.corrections = learned.disproved;
        self.correct()?;
        let ours = ours?;
        let index = &self.open(key)?.index;
        let reply = if ours == *digest {
            Reply::IndexEqual
        } else {
            let directory = match file_check {
                // Without the directory, no file has a mode.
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
        // These records only save time in the next check, so the answer is right without them, for
        // example when the disk is full. The next request opens the index again.
        if index.set_all(&learned.confirmed).is_err() {
            self.close();
        }
        Ok(reply)
    }

    /// Runs a request that changes files, and answers with the paths at which it failed.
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
            // This finds out whether the directory belongs to the sync, so it comes first.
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
                unused
                    .iter()
                    .for_each(|staged| open.staging.discard(staged));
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
        let records = &self.root.records;
        let open = self.open.as_ref();
        if !open.is_some_and(|open| records.is_current(open, key)) {
            self.close();
            self.open = Some(self.root.records.open_sync(key)?);
            self.correct()?;
        }
        Ok(self.open.as_mut().expect("we have just opened it"))
    }

    /// Writes the corrections. After a failure they stay, and the next request tries it again before it
    /// does anything else.
    fn correct(&mut self) -> Result<(), IndexError> {
        if let Some(open) = &self.open {
            open.index.set_all(&self.corrections)?;
            self.corrections.clear();
        }
        Ok(())
    }

    /// Closes the index, which cannot be used after an error, and frees the space of the staged files.
    fn close(&mut self) {
        if let Some(open) = self.open.take() {
            let id = open.key.id.clone();
            drop(open);
            // `open_sync` tries again what fails here.
            let _ = self.root.records.empty_staging(&id);
        }
    }
}
