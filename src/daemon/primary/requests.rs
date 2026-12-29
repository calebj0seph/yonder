//! The requests on a connection that wait for an answer.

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
    error::CliError,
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

/// The code of the error for a request whose connection ended before the answer.
pub const CONNECTION_LOST: &str = "server-connection-lost";

/// The code of the error after which nothing has happened on the server, because the data root is not
/// the one that it opened.
pub const ROOT_REPLACED: &str = "server-root-replaced";

/// How long a server can have a request without a sign that it works on it. The server reports long work
/// every 10 seconds.
pub const RESPONSE_LIMIT: Duration = Duration::from_secs(60);

/// All replies to a request before the last one.
#[derive(Debug, Default)]
pub struct Answer {
    /// The one of [`Reply::Compares`].
    pub directory: Option<DirectoryId>,
    /// The paths of each [`Reply::Drifted`].
    pub drifted: Parts<WirePath>,
    /// The paths of each [`Reply::OtherModes`].
    pub other_modes: Parts<WirePath>,
    /// The entries of each [`Reply::IndexPart`].
    pub index: Parts<(WirePath, Entry)>,
    /// The chunks of the [`Reply::Missing`].
    pub missing: Counted<ChunkSet>,
    /// The memory of the last reply, for a receiver that keeps something of it.
    pub last: Option<Reserved>,
}

/// The parts that a server can still send before its last reply to a request.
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

/// The code of the error for an answer that does not fit into the [`Budget`].
pub const ANSWER_TOO_LARGE: &str = "server-answer-too-large";

/// The last reply to a request, and what came before it.
pub type Answered = Result<(Reply, Answer), CliError>;

pub struct Requests {
    /// The name of the server.
    pub server: String,
    /// The absolute path of the data root on the server.
    root: String,
    state: Mutex<State>,
    /// Of all answers of the server, also those over earlier connections that are still in use.
    pub budget: Budget,
    /// Wakes those that wait for an answer to make room.
    changed: Notify,
    end: CancellationToken,
}

enum State {
    Open(Open),
    /// The connection has ended, and every request fails with this error. The server had not answered to every
    /// change of these syncs.
    Ended(CliError, BTreeSet<SyncKey>),
}

struct Open {
    last_id: u64,
    /// By ID, which is also the order in which the server gets them. A request stays until its last reply
    /// even if nobody waits for that, because it counts for the limits of the server until then.
    waiting: BTreeMap<u64, Waiting>,
    /// When the last reply to any request came.
    last_reply: Instant,
}

struct Waiting {
    /// The server limits the requests for each name.
    sync: Option<SyncName>,
    /// The sync in which the request can change files that others see.
    changed_sync: Option<SyncKey>,
    weight: usize,
    expected: Expected,
    /// Who asked, and the answer so far. `None` when the answer did not fit into the budget or when nobody
    /// waits, so that the rest of it is dropped.
    asker: Option<(oneshot::Sender<Answered>, Answer)>,
    /// When we last had a reason to believe that the request gets further.
    last_progress: Instant,
    /// Whether the server certainly has the request, because it has replied to it or
    /// to a later one.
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

    /// Gives a request to the connection as soon as the limits of the server allow it. The time for that has a
    /// limit, except for [`Request::GiveUpFile`], which nobody waits for and nobody repeats.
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
                // The reason comes with the end of the connection.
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
            // Under the lock, so that the server gets the requests in the order of their IDs.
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

    /// Passes a reply on. Replies to requests that we did not send are dropped. A part that does not belong to
    /// its request ends the connection, and this returns the error for that.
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
        let Some(answered) = open.waiting.get_mut(&request_id) else {
            return Ok(());
        };
        let sync = answered.sync.clone();
        let no_room = || self.no_room();
        let is_expected = match message {
            Reply::Working => true,
            Reply::Compares(_)
            | Reply::Drifted(_)
            | Reply::OtherModes(_)
            | Reply::IndexPart(_)
            | Reply::Missing(_) => answered.add(message, &self.budget, no_room),
            last => {
                answered.finish(last, &self.budget, no_room);
                open.waiting.remove(&request_id);
                true
            }
        };
        if !is_expected {
            drop(state);
            let message = format!(
                "{} sent a part of an answer that does not fit the request",
                self.server
            );
            let error = CliError::unexpected(super::SERVER_FAILED, message);
            self.end_with(error.clone());
            return Err(error);
        }

        let now = Instant::now();
        open.last_reply = now;
        for (id, waiting) in &mut open.waiting {
            // While we do not know that the server has a request, another answer shows that the line
            // still moves.
            if waiting.sync == sync || !waiting.has_arrived {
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
                "an answer of {} does not fit into the {} MiB of memory that all its answers can take up \
                 together",
                self.server,
                MAX_MEMORY / MIB
            ),
            "Try again when fewer commands and flushes use the server. The file lists of watched syncs take up \
             this memory too. If there are many large ones, end those that you no longer need with `yonder sync \
             stop <NAME>` or `yonder sync delete <NAME>`."
                .to_owned(),
        )
    }

    /// Fails every request that waits, and every later one.
    pub fn end(&self, reason: &str) {
        self.end_with(lost(reason));
    }

    /// As [`end`](Self::end), with the error of the requests. The first error stays.
    fn end_with(&self, error: CliError) {
        let mut state = self.lock();
        if let State::Open(_) = *state {
            // This drops the askers, which tells those that wait.
            let unfinished = state.unfinished_changes();
            *state = State::Ended(error, unfinished);
        }
        drop(state);
        self.end.cancel();
        self.changed.notify_waiters();
    }

    /// Returns the syncs for which the server can still change files, because it has not answered yet.
    pub fn unfinished_changes(&self) -> BTreeSet<SyncKey> {
        self.lock().unfinished_changes()
    }

    /// Waits until the server has answered to every change of a sync. Returns `false` when the connection
    /// ended before that.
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

    /// Waits for the end of the connection, and returns the error for it.
    pub async fn ended(&self) -> CliError {
        self.end.cancelled().await;
        let error = self.lock().open().err();
        error.expect("the connection has ended")
    }
}

impl State {
    fn unfinished_changes(&self) -> BTreeSet<SyncKey> {
        match self {
            Self::Open(open) => {
                let waiting = open.waiting.values();
                waiting
                    .filter_map(|waiting| waiting.changed_sync.clone())
                    .collect()
            }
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
    /// Whether the server accepts another request of this weight. It counts only those about syncs.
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

    /// Returns when a request that cannot be sent yet has waited too long since the last progress.
    fn deadline(&self, sync: Option<&SyncName>, started: Instant) -> Instant {
        let mut of_sync = self.waiting.values();
        // The oldest one is the one on which the server works.
        let oldest = of_sync.find(|waiting| sync.is_some() && waiting.sync.as_ref() == sync);
        let last_progress = match oldest {
            Some(oldest) => oldest.last_progress,
            None => self.last_reply.max(started),
        };
        last_progress + RESPONSE_LIMIT
    }
}

impl Waiting {
    /// Adds a part of the answer. Returns `false` when it does not belong to the request, or when it is empty,
    /// because a server could send such parts without end.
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
        if !is_expected || self.asker.is_none() {
            return is_expected;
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

    /// Passes the answer on with the last reply.
    fn finish(&mut self, last: Reply, budget: &Budget, no_room: impl FnOnce() -> CliError) {
        let Some(memory) = budget.reserve(size_of_reply(&last)) else {
            self.fail(no_room());
            return;
        };
        if let Some((asker, mut answer)) = self.asker.take() {
            answer.last = Some(memory);
            // Whoever asked can have gone.
            let _ = asker.send(Ok((last, answer)));
        }
    }

    /// Drops the answer so far, and the rest when it comes.
    fn fail(&mut self, error: CliError) {
        if let Some((asker, _)) = self.asker.take() {
            let _ = asker.send(Err(error));
        }
    }
}

/// A request that is on its way or in progress.
pub struct Pending {
    id: u64,
    answered: oneshot::Receiver<Answered>,
    requests: Arc<Requests>,
}

impl Pending {
    /// Waits for the answer as long as the server gets further with it.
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

    /// Waits for the answer as long as the connection lives.
    pub async fn answer_without_limit(mut self) -> Answered {
        match (&mut self.answered).await {
            Ok(answered) => self.check(answered),
            Err(_) => Err(self.lost()),
        }
    }

    fn check(&self, answered: Answered) -> Answered {
        let answered = answered?;
        if answered.0 == Reply::RootReplaced {
            let message = format!(
                "the data root `{}` was deleted or replaced",
                self.requests.root
            );
            // The next command must not wait for the server to close the connection.
            self.requests.end(&message);
            return Err(CliError::new(
                ROOT_REPLACED,
                4,
                message,
                "Try again. Yonder then uses the data root that is there now, or creates it."
                    .to_owned(),
            ));
        }
        Ok(answered)
    }

    fn lost(&self) -> CliError {
        match &*self.requests.lock() {
            State::Ended(error, _) => error.clone(),
            State::Open(_) => unreachable!("only the end drops a request before its last reply"),
        }
    }
}

impl Drop for Pending {
    /// Frees the memory of what has arrived. The request itself stays until its last reply.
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
        4,
        format!("the connection ended before the server answered: {reason}"),
        "Try again, which connects again. What was interrupted continues where it stopped."
            .to_owned(),
    )
}

fn stuck() -> CliError {
    not_responding(format!(
        "the connection works, but the server has not got further with a request for {} seconds",
        RESPONSE_LIMIT.as_secs()
    ))
}

pub fn not_responding(message: String) -> CliError {
    CliError::new(
        "server-not-responding",
        4,
        message,
        "Check on the server whether its disk still answers. When it does, try again. If \
         that does not help, `yonder daemon restart` connects again, and also ends what other \
         commands have in progress."
            .to_owned(),
    )
}
