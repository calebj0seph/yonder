//! Tracking in-flight requests and matching replies on a server connection.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use tokio::{
    sync::{Notify, mpsc, oneshot},
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;

use crate::{
    error::{CliError, UNAVAILABLE},
    protocol::{
        frame::Frame,
        message::{DirectoryId, FileCheck, Reply, Request, SyncKey},
        recipe::ChunkSet,
    },
    sync::{index::Entry, name::SyncName, path::WirePath},
};
use memory::{Budget, Counted, MAX_MEMORY, MIB, Parts, Reserved, size_of_reply};

pub mod memory;
#[cfg(test)]
mod tests;

/// Error code when the connection ends before the server replies.
pub const CONNECTION_LOST: &str = "server-connection-lost";

/// Error code when the server refuses a request without acting because the data root was deleted or replaced
/// after it was opened.
pub const ROOT_REPLACED: &str = "server-root-replaced";

/// Maximum time to wait without progress on a request. During long work that keeps making progress, the
/// server usually sends [`Reply::Working`] every 10 seconds.
pub const RESPONSE_LIMIT: Duration = Duration::from_secs(60);

/// Intermediate reply parts accumulated before a request's final reply, plus the final reply's budget
/// reservation.
#[derive(Debug, Default)]
pub struct Answer {
    /// Directory ID from [`Reply::Compares`].
    pub directory: Option<DirectoryId>,
    /// Batches of paths from [`Reply::Drifted`] replies.
    pub drifted: Parts<WirePath>,
    /// Batches of paths from [`Reply::OtherModes`] replies.
    pub other_modes: Parts<WirePath>,
    /// Batches of entries from [`Reply::IndexPart`] replies.
    pub index: Parts<(WirePath, Entry)>,
    /// Chunk set from [`Reply::Missing`].
    pub missing: Counted<ChunkSet>,
    /// Budget reservation for the final reply, for callers that retain data from it.
    pub last: Option<Reserved>,
}

/// Intermediate reply kinds the server is still allowed to send before the final reply.
#[derive(Clone, Copy)]
enum Expected {
    Nothing,
    Index,
    DriftedOrIndex,
    Missing,
}

impl Expected {
    fn after(request: &Request) -> Self {
        match request {
            Request::CompareIndex {
                check: FileCheck::None,
                ..
            } => Self::Index,
            Request::CompareIndex { .. } => Self::DriftedOrIndex,
            Request::AddToRecipe { .. } => Self::Missing,
            _ => Self::Nothing,
        }
    }
}

/// Error code when the shared [`Budget`] lacks room to receive or sort an answer.
pub const ANSWER_TOO_LARGE: &str = "server-answer-too-large";

/// Final reply to a request together with its accumulated [`Answer`], or the error that aborted it.
pub type Answered = Result<(Reply, Answer), CliError>;

pub struct Requests {
    /// The name of the server.
    server: String,

    /// The absolute path of the data root on the server.
    root: String,

    state: Mutex<State>,

    /// Memory budget for replies on this connection, shared across primary connections to the same server so
    /// data retained from earlier connections still counts.
    pub budget: Budget,

    /// Wakes tasks waiting for unanswered-request room or for in-flight changes to finish.
    changed: Notify,

    end: CancellationToken,
}

enum State {
    Open(Open),

    /// The connection has ended, so every request fails with this error. The set lists syncs with changes the
    /// server had not yet acknowledged when the connection ended.
    Ended(CliError, BTreeSet<SyncKey>),
}

struct Open {
    last_id: u64,

    /// Keyed by request ID, matching the order in which the server receives them. Entries remain until the
    /// final reply arrives even if the caller dropped its [`Pending`], because the request still counts
    /// towards the server's unanswered limits until then.
    waiting: BTreeMap<u64, Waiting>,

    /// When the most recent reply to any request arrived.
    last_reply: Instant,
}

struct Waiting {
    /// Sync name this request targets, used to enforce per-sync unanswered limits.
    sync: Option<SyncName>,

    /// Sync whose visible files this request can change (`Apply` or `EndFile`).
    changed_sync: Option<SyncKey>,

    weight: usize,
    expected: Expected,

    /// Caller's reply channel and accumulated [`Answer`]. Cleared to `None` if the answer exceeds the budget
    /// or the caller drops [`Pending`], so remaining parts are discarded.
    asker: Option<(oneshot::Sender<Answered>, Answer)>,

    /// When the request was queued or we last received a reply for the same sync. Until we know the server
    /// has received this request, any reply counts.
    last_progress: Instant,

    /// Whether the server has definitely received this request, inferred from a reply to it or a later ID.
    has_arrived: bool,
}

impl Requests {
    pub fn new(server: String, root: String, budget: Budget) -> Self {
        Self {
            server,
            root,
            budget,
            state: Mutex::new(State::Open(Open {
                last_id: 0,
                waiting: BTreeMap::new(),
                last_reply: Instant::now(),
            })),
            changed: Notify::new(),
            end: CancellationToken::new(),
        }
    }

    pub fn is_open(&self) -> bool {
        matches!(*self.lock(), State::Open(_))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Queues a request on `outgoing` once the server's unanswered limits allow it. Times out if no progress
    /// is made within [`RESPONSE_LIMIT`], except for [`Request::GiveUpFile`], which waits indefinitely
    /// because no caller waits for or retries it.
    pub async fn send(
        self: &Arc<Self>,
        outgoing: &mpsc::Sender<Frame<Request>>,
        message: Request,
    ) -> Result<Pending, CliError> {
        let sync = message.key().map(|key| key.name.clone());
        let changed_sync = match &message {
            Request::Apply { key, .. } | Request::EndFile { key, .. } => Some(key.clone()),
            _ => None,
        };

        let weight = message.weight();
        let limits = message.limits();
        let is_unlimited = matches!(message, Request::GiveUpFile { .. });
        let started = Instant::now();

        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();

            let deadline = || -> Result<Instant, CliError> {
                if is_unlimited {
                    return Ok(Instant::now() + RESPONSE_LIMIT);
                }
                Ok(self.lock().open()?.deadline(sync.as_ref(), started))
            };

            let has_room = self.lock().open()?.has_room(sync.as_ref(), weight, limits);
            let place = async {
                if has_room {
                    return Some(outgoing.reserve().await);
                }
                changed.await;
                None
            };

            let permit = match timeout_at(deadline()?, place).await {
                Ok(Some(Ok(permit))) => permit,
                // `outgoing` closed, so wait for `ended()` to report the connection's closing error.
                Ok(Some(Err(_))) => return Err(self.ended().await),
                Ok(None) => continue,
                Err(_) if deadline()? <= Instant::now() => return Err(stuck()),
                Err(_) => continue,
            };

            let mut state = self.lock();
            let open = state.open_mut()?;
            // Another task can have taken the room.
            if !open.has_room(sync.as_ref(), weight, limits) {
                continue;
            }

            open.last_id += 1;
            let request_id = open.last_id;

            let (asker, answered) = oneshot::channel();
            let waiting = Waiting {
                sync,
                changed_sync,
                weight,
                expected: Expected::after(&message),
                asker: Some((asker, Answer::default())),
                last_progress: Instant::now(),
                has_arrived: false,
            };
            open.waiting.insert(request_id, waiting);

            // Send while holding the lock so requests reach the server in request-ID order.
            permit.send(Frame {
                request_id,
                message,
            });

            return Ok(Pending {
                id: request_id,
                answered,
                requests: Arc::clone(self),
            });
        }
    }

    /// Delivers an incoming reply frame. Ignores frames for unknown or already-completed request IDs. An
    /// unexpected intermediate part ends the connection and returns the corresponding error.
    pub fn receive(
        &self,
        Frame {
            request_id,
            message,
        }: Frame<Reply>,
    ) -> Result<(), CliError> {
        let mut state = self.lock();
        let State::Open(open) = &mut *state else {
            return Ok(());
        };
        let Some(request) = open.waiting.get_mut(&request_id) else {
            return Ok(());
        };

        let sync = request.sync.clone();
        let no_room = || self.no_room();
        let is_expected = match message {
            Reply::Working => true,
            Reply::Compares(_)
            | Reply::Drifted(_)
            | Reply::OtherModes(_)
            | Reply::IndexPart(_)
            | Reply::Missing(_) => request.add(message, &self.budget, no_room),
            last => {
                request.finish(last, &self.budget, no_room);
                open.waiting.remove(&request_id);
                true
            }
        };
        if !is_expected {
            drop(state);
            let error = CliError::unexpected(
                super::SERVER_FAILED,
                format!(
                    "{} sent an unexpected reply part for the request",
                    self.server
                ),
            );

            self.end_with(error.clone());
            return Err(error);
        }

        let now = Instant::now();
        open.last_reply = now;
        for (id, waiting) in &mut open.waiting {
            // Until we know the server has received a request, any reply on the connection shows the link is
            // still moving. The server handles requests without a sync independently of each other, so progress
            // on one says nothing about another.
            let is_same_sync = sync.is_some() && waiting.sync == sync;
            if is_same_sync || !waiting.has_arrived {
                waiting.last_progress = now;
            }

            waiting.has_arrived |= *id <= request_id;
        }

        drop(state);
        self.changed.notify_waiters();
        Ok(())
    }

    /// Returns the error for an answer that does not fit into the budget.
    pub fn no_room(&self) -> CliError {
        CliError::new(
            ANSWER_TOO_LARGE,
            1,
            format!(
                "a reply from {} does not fit into the {} MiB of memory that all replies from \
                 that server share",
                self.server,
                MAX_MEMORY / MIB
            ),
            "Try again when fewer commands and flushes are using the server. If that does not \
             help, stop large syncs that you do not need right now with `yonder sync stop \
             <NAME>`."
                .to_owned(),
        )
    }

    /// Marks the connection as ended, failing all in-flight and subsequent requests.
    pub fn end(&self, reason: &str) {
        self.end_with(lost(reason));
    }

    /// Ends the connection with `error` if it is still open. Subsequent calls keep the first error.
    fn end_with(&self, error: CliError) {
        let mut state = self.lock();
        if let State::Open(_) = *state {
            // Replacing `State::Open` drops every waiting sender, waking callers awaiting a reply.
            let unfinished = state.unfinished_changes();
            *state = State::Ended(error, unfinished);
        }

        drop(state);
        self.end.cancel();
        self.changed.notify_waiters();
    }

    /// Returns syncs with file-changing requests that have not yet received a final reply.
    pub fn unfinished_changes(&self) -> BTreeSet<SyncKey> {
        self.lock().unfinished_changes()
    }

    /// Waits until the server has replied to every in-flight change for `sync`. Returns `false` if the
    /// connection ends first.
    pub async fn finish_changes(&self, sync: &SyncKey) -> bool {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();

            {
                let state = self.lock();
                let is_finished = !state.unfinished_changes().contains(sync);
                if is_finished || matches!(*state, State::Ended(..)) {
                    return is_finished;
                }
            }

            changed.await;
        }
    }

    /// Waits until the connection ends and returns its closing error.
    pub async fn ended(&self) -> CliError {
        self.end.cancelled().await;
        let error = self.lock().open().err();
        error.expect("the connection has ended")
    }
}

impl State {
    fn unfinished_changes(&self) -> BTreeSet<SyncKey> {
        match self {
            Self::Open(open) => open
                .waiting
                .values()
                .filter_map(|waiting| waiting.changed_sync.clone())
                .collect(),
            Self::Ended(_, unfinished) => unfinished.clone(),
        }
    }

    fn open(&self) -> Result<&Open, CliError> {
        match self {
            Self::Open(open) => Ok(open),
            Self::Ended(error, _) => Err(error.clone()),
        }
    }

    fn open_mut(&mut self) -> Result<&mut Open, CliError> {
        match self {
            Self::Open(open) => Ok(open),
            Self::Ended(error, _) => Err(error.clone()),
        }
    }
}

impl Open {
    /// Returns whether the per-sync and total unanswered-weight limits allow another request. Requests
    /// without a sync are neither limited nor counted.
    fn has_room(&self, sync: Option<&SyncName>, weight: usize, limits: [usize; 2]) -> bool {
        let Some(sync) = sync else {
            return true;
        };

        let (mut of_sync, mut of_all) = (weight, weight);
        for waiting in self.waiting.values() {
            if waiting.sync.is_some() {
                of_all += waiting.weight;
            }
            if waiting.sync.as_ref() == Some(sync) {
                of_sync += waiting.weight;
            }
        }

        let [max_of_sync, max_of_all] = limits;
        of_sync <= max_of_sync && of_all <= max_of_all
    }

    /// Returns the deadline for queuing a request, based on the last sign of progress.
    fn deadline(&self, sync: Option<&SyncName>, started: Instant) -> Instant {
        // The oldest waiting request for this sync is the one the server is currently processing.
        let oldest = self
            .waiting
            .values()
            .find(|waiting| sync.is_some() && waiting.sync.as_ref() == sync);
        let last_progress = match oldest {
            Some(oldest) => oldest.last_progress,
            None => self.last_reply.max(started),
        };
        last_progress + RESPONSE_LIMIT
    }
}

impl Waiting {
    /// Appends an intermediate reply part to the answer. Returns `false` if the part is unexpected for this
    /// request or is empty (which would let a faulty server stream empty parts indefinitely).
    fn add(&mut self, part: Reply, budget: &Budget, no_room: impl FnOnce() -> CliError) -> bool {
        let is_expected = match (&part, self.expected) {
            (Reply::Compares(_), Expected::DriftedOrIndex) => {
                let answer = self.asker.as_ref().map(|(_, answer)| answer);
                answer.is_none_or(|answer| answer.directory.is_none())
            }
            (Reply::Drifted(paths) | Reply::OtherModes(paths), Expected::DriftedOrIndex) => {
                !paths.is_empty()
            }
            (Reply::IndexPart(entries), Expected::Index | Expected::DriftedOrIndex) => {
                !entries.is_empty()
            }
            (Reply::Missing(chunks), Expected::Missing) => {
                self.expected = Expected::Nothing;
                chunks.size() > 0
            }
            _ => false,
        };
        if !is_expected {
            return false;
        }
        if self.asker.is_none() {
            return true;
        }

        let Some(memory) = budget.reserve(size_of_reply(&part)) else {
            self.fail(no_room());
            return true;
        };

        let (_, answer) = self.asker.as_mut().expect("somebody waits");
        match part {
            Reply::Compares(directory) => answer.directory = Some(directory),
            Reply::Drifted(paths) => answer.drifted.push((paths, memory)),
            Reply::OtherModes(paths) => answer.other_modes.push((paths, memory)),
            Reply::IndexPart(entries) => answer.index.push((entries, memory)),
            Reply::Missing(chunks) => answer.missing = Counted::new(chunks, memory),
            _ => unreachable!("the others are the last reply"),
        }

        true
    }

    /// Delivers the final reply and accumulated [`Answer`] to the caller, if it fits in `budget`.
    fn finish(&mut self, last: Reply, budget: &Budget, no_room: impl FnOnce() -> CliError) {
        let Some(memory) = budget.reserve(size_of_reply(&last)) else {
            self.fail(no_room());
            return;
        };

        if let Some((asker, mut answer)) = self.asker.take() {
            answer.last = Some(memory);
            // Ignore send errors if the caller already dropped `Pending`.
            let _ = asker.send(Ok((last, answer)));
        }
    }

    /// Fails the caller with `error` and discards the accumulated answer and any later parts.
    fn fail(&mut self, error: CliError) {
        if let Some((asker, _)) = self.asker.take() {
            let _ = asker.send(Err(error));
        }
    }
}

/// Handle for an in-flight request awaiting its reply.
pub struct Pending {
    id: u64,
    answered: oneshot::Receiver<Answered>,
    requests: Arc<Requests>,
}

impl Pending {
    /// Waits for the reply, timing out if the server makes no progress for [`RESPONSE_LIMIT`].
    pub async fn answer(&mut self) -> Answered {
        let mut deadline = Instant::now() + RESPONSE_LIMIT;
        loop {
            match timeout_at(deadline, &mut self.answered).await {
                Ok(Ok(answered)) => return self.check(answered),
                Ok(Err(_)) => return Err(self.lost()),
                Err(_) => {}
            }

            if let State::Open(open) = &*self.requests.lock()
                && let Some(waiting) = open.waiting.get(&self.id)
            {
                deadline = waiting.last_progress + RESPONSE_LIMIT;
                if deadline <= Instant::now() {
                    return Err(stuck());
                }
            }
        }
    }

    /// Waits for the reply without a progress timeout, ending only when the reply arrives or the connection
    /// closes.
    pub async fn answer_without_limit(mut self) -> Answered {
        match (&mut self.answered).await {
            Ok(answered) => self.check(answered),
            Err(_) => Err(self.lost()),
        }
    }

    fn check(&self, answered: Answered) -> Answered {
        let (last, answer) = answered?;
        if last == Reply::RootReplaced {
            let message = format!(
                "the data root `{}` was deleted or replaced",
                self.requests.root
            );

            // Mark the connection ended immediately so the next command does not wait for the server to close
            // it.
            self.requests.end(&message);

            return Err(CliError::new(
                ROOT_REPLACED,
                UNAVAILABLE,
                message,
                "Run the command again to use the current data root on the server, or create a \
                 new one."
                    .to_owned(),
            ));
        }

        Ok((last, answer))
    }

    fn lost(&self) -> CliError {
        match &*self.requests.lock() {
            State::Ended(error, _) => error.clone(),
            State::Open(_) => unreachable!("only the end drops a request before its last reply"),
        }
    }
}

impl Drop for Pending {
    /// Releases the memory held by intermediate replies. The request entry stays tracked until the server
    /// sends its final reply.
    fn drop(&mut self) {
        if let State::Open(open) = &mut *self.requests.lock()
            && let Some(waiting) = open.waiting.get_mut(&self.id)
        {
            waiting.asker = None;
        }
    }
}

fn lost(reason: &str) -> CliError {
    CliError::new(
        CONNECTION_LOST,
        UNAVAILABLE,
        format!("the connection ended before the server answered: {reason}"),
        "Run the same command again. Yonder reconnects and continues from where it stopped."
            .to_owned(),
    )
}

fn stuck() -> CliError {
    not_responding(format!(
        "the connection is open, but the server has made no progress on a request for {} seconds",
        RESPONSE_LIMIT.as_secs()
    ))
}

pub fn not_responding(message: String) -> CliError {
    CliError::new(
        "server-not-responding",
        UNAVAILABLE,
        message,
        "Check whether the server's disk is still responding, then try again. If that does not \
         help, run `yonder daemon restart`, which also stops any other commands in progress."
            .to_owned(),
    )
}
