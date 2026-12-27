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
    check::{Learned, check},
    directory::SyncDirectory,
    index::IndexError,
    open_sync::OpenSync,
    system::explain,
};
use crate::{
    protocol::{
        frame::Frame,
        message::{
            Failure, FileCheck, MAX_ALL_UNANSWERED, MAX_UNANSWERED, Reply, Request, SyncKey,
        },
    },
    sync::{index::Digest, name::SyncName},
};

#[cfg(test)]
mod tests;

/// The number of workers that can have a sync open, each of which takes a few of the open files that a
/// process can have. The others wait until one of these has nothing to do.
const MAX_OPEN: usize = 32;

/// The time after which a worker without a request closes its sync, even if no other worker waits.
const IDLE_LIMIT: Duration = Duration::from_secs(60);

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
                may_open: Semaphore::new(MAX_OPEN),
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
            let worker = Worker {
                root: Arc::clone(&self.shared.root),
                open: None,
                corrections: Vec::new(),
            };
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
        let add_to =
            |unanswered: &AtomicUsize| unanswered.fetch_add(weight, Ordering::Relaxed) + weight;
        if add_to(&queue.unanswered) > MAX_UNANSWERED
            || add_to(&self.shared.unanswered) > MAX_ALL_UNANSWERED
        {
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
                let _permit = shared.wait_for_permit().await;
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
            // Corrections that could not be written must not be forgotten.
            if worker.corrections.is_empty() {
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
        let has_file = worker.open.as_ref()?.incoming.is_some();
        let mut waiting = self.shared.waiting.subscribe();
        tokio::select! {
            biased;
            request = self.requests.recv() => request,
            // Closing the sync would lose a file that is on its way.
            _ = waiting.wait_for(|count| *count > 0), if !has_file => None,
            () = sleep(IDLE_LIMIT) => None,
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
        let (worker, message) = blocking(move || {
            let reply = worker.answer(request, &send);
            (worker, reply)
        })
        .await;
        let is_replaced = message == Reply::RootReplaced;
        // The client can send more as soon as it has the reply.
        self.unanswered.fetch_sub(weight, Ordering::Relaxed);
        self.shared.unanswered.fetch_sub(weight, Ordering::Relaxed);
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
    root: Arc<OpenRoot>,
    /// `None` before the first request that needs it, and after an error.
    open: Option<OpenSync>,
    /// What the index must say before we use it again, because writing that failed.
    corrections: Vec<Correction>,
}

impl Worker {
    /// Returns the last reply to a request. Earlier ones go through `send`, which returns false when
    /// the client has gone.
    fn answer(&mut self, request: Request, send: &dyn Fn(Reply) -> bool) -> Reply {
        if !self.root.records.is_in_place() {
            return Reply::RootReplaced;
        }
        let key = request.key().expect("the request is about a sync").clone();
        let (action, answered) = match request {
            Request::OpenRoot { .. } | Request::ListSyncs => {
                unreachable!("the request is about a sync")
            }
            Request::CreateSync(_) => ("create", self.create(&key)),
            Request::DeleteSync(_) => ("delete", self.delete(&key)),
            Request::CompareIndex { digest, check, .. } => (
                "compare the files of",
                self.compare(&key, &digest, check, send),
            ),
            Request::Apply { changes, .. } => {
                let change = |sync: &mut OpenSync, directory: &_| sync.apply(directory, &changes);
                ("change the files of", self.change(&key, change))
            }
            Request::StartFile { path, size, .. } => {
                let start =
                    |sync: &mut OpenSync, directory: &_| sync.start_file(directory, path, size);
                ("receive a file of", self.change(&key, start))
            }
            Request::FileData { content, .. } => {
                let add = |sync: &mut OpenSync, _: &_| sync.add_to_file(&content);
                ("receive a file of", self.change(&key, add))
            }
            Request::EndFile { entry, .. } => {
                let end = |sync: &mut OpenSync, directory: &_| sync.end_file(directory, entry);
                ("receive a file of", self.change(&key, end))
            }
        };
        answered.unwrap_or_else(|error| {
            self.close();
            match error {
                IndexError::Lost(reason) => Reply::IndexLost(Failure(reason)),
                IndexError::Io(error) => {
                    let error = explain(&error);
                    Reply::Failed(Failure(format!(
                        "could not {action} `{}`: {error}",
                        key.name
                    )))
                }
            }
        })
    }

    fn create(&mut self, key: &SyncKey) -> Result<Reply, IndexError> {
        let created = self.root.records.create(&self.root.client, key)?;
        Ok(match created {
            Ok(()) => Reply::SyncCreated,
            Err(refusal) => Reply::CreationRefused(refusal),
        })
    }

    fn delete(&mut self, key: &SyncKey) -> Result<Reply, IndexError> {
        // An open file would take up space until we close it.
        self.close();
        let had_directory = self.root.records.delete(key)?;
        self.corrections.clear();
        Ok(Reply::SyncDeleted { had_directory })
    }

    fn compare(
        &mut self,
        key: &SyncKey,
        digest: &Digest,
        file_check: FileCheck,
        send: &dyn Fn(Reply) -> bool,
    ) -> Result<Reply, IndexError> {
        let root = Arc::clone(&self.root);
        let index = &self.open(key)?.index;
        let reads_all = match file_check {
            FileCheck::None => None,
            FileCheck::Changed => Some(false),
            FileCheck::All => Some(true),
        };
        let mut learned = Learned::default();
        let ours = match reads_all {
            None => index.digest(),
            Some(reads_all) => {
                let directory = root.records.directory(key)?;
                let send = |part| send(Reply::Drifted(part));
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
            index.send_parts(|part| send(Reply::IndexPart(part)))?;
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
        change: impl FnOnce(&mut OpenSync, &SyncDirectory) -> Result<Applied, IndexError>,
    ) -> Result<Reply, IndexError> {
        let root = Arc::clone(&self.root);
        // This finds out whether the directory belongs to the sync, so it comes first.
        let sync = self.open(key)?;
        let directory = root.records.directory(key)?;
        let Applied {
            failed,
            corrections,
        } = change(sync, &directory)?;
        self.corrections = corrections;
        self.correct()?;
        Ok(Reply::Changed { failed })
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
            // The next request that opens the sync empties the directory too, and reports an error.
            let _ = open.staging.clear();
        }
    }
}
