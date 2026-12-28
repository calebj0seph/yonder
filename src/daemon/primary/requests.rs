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

use crate::{
    error::CliError,
    protocol::{
        frame::Frame,
        message::{DirectoryId, Reply, Request},
        recipe::ChunkSet,
    },
    sync::{index::Entry, name::SyncName, path::WirePath},
};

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

/// The most that a server can send in answer to one request, in bytes. It has room for an index of more
/// than a million files, and keeps a server from filling the memory of this machine.
const MAX_ANSWER_SIZE: usize = 128 * 1024 * 1024;

/// All replies to a request.
#[derive(Debug, Default)]
pub struct Answer {
    /// The one of [`Reply::Compares`].
    pub directory: Option<DirectoryId>,
    /// The paths of every [`Reply::Drifted`].
    pub drifted: Vec<WirePath>,
    /// The entries of every [`Reply::IndexPart`].
    pub index: Vec<(WirePath, Entry)>,
    /// The chunks of the last [`Reply::Missing`].
    pub missing: ChunkSet,
}

/// The last reply to a request, and what came before it.
pub type Answered = Result<(Reply, Answer), CliError>;

pub struct Requests {
    /// The absolute path of the data root on the server.
    root: String,
    state: Mutex<State>,
    /// Wakes those that wait for an answer to make room.
    changed: Notify,
}

enum State {
    Open(Open),
    /// The connection has ended, for this reason. The server had not answered to every change of these
    /// syncs.
    Ended(String, BTreeSet<SyncName>),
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
    sync: Option<SyncName>,
    /// Whether the request can change files that others see.
    is_change: bool,
    weight: usize,
    /// `None` when the answer was too large, so that the rest of it is dropped.
    asker: Option<oneshot::Sender<Answered>>,
    answer: Answer,
    size: usize,
    /// When we last had a reason to believe that the request gets further.
    last_progress: Instant,
    /// Whether the server certainly has the request, because it has replied to it or
    /// to a later one.
    has_arrived: bool,
}

impl Requests {
    pub fn new(root: String) -> Self {
        Self {
            root,
            state: Mutex::new(State::Open(Open {
                last_id: 0,
                waiting: BTreeMap::new(),
                last_reply: Instant::now(),
            })),
            changed: Notify::new(),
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
        let is_change = matches!(message, Request::Apply { .. } | Request::EndFile { .. });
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
                is_change,
                weight,
                asker: Some(asker),
                answer: Answer::default(),
                size: 0,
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

    /// Passes a reply on. Replies to requests that we did not send are dropped.
    pub fn receive(
        &self,
        Frame {
            request_id,
            message,
        }: Frame<Reply>,
    ) {
        let mut state = self.lock();
        let State::Open(open) = &mut *state else {
            return;
        };
        let Some(answered) = open.waiting.get_mut(&request_id) else {
            return;
        };
        let sync = answered.sync.clone();
        if answered.add(message) {
            open.waiting.remove(&request_id);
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
    }

    /// Fails every request that waits, and every later one.
    pub fn end(&self, reason: String) {
        // This drops the askers, which tells those that wait.
        let mut state = self.lock();
        let unfinished = state.unfinished_changes();
        *state = State::Ended(reason, unfinished);
        drop(state);
        self.changed.notify_waiters();
    }

    /// Returns the syncs for which the server can still change files, because it has not answered yet.
    pub fn unfinished_changes(&self) -> BTreeSet<SyncName> {
        self.lock().unfinished_changes()
    }

    /// Waits until the server has answered to every change of a sync. Returns `false` when the connection
    /// ended before that.
    pub async fn finish_changes(&self, sync: &SyncName) -> bool {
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
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Err(error) = self.lock().open() {
                return error;
            }
            changed.await;
        }
    }
}

impl State {
    fn unfinished_changes(&self) -> BTreeSet<SyncName> {
        match self {
            Self::Open(open) => {
                let changes = open.waiting.values().filter(|waiting| waiting.is_change);
                changes.filter_map(|change| change.sync.clone()).collect()
            }
            Self::Ended(_, unfinished) => unfinished.clone(),
        }
    }

    fn open(&self) -> Result<&Open, CliError> {
        match self {
            Self::Open(open) => Ok(open),
            Self::Ended(reason, _) => Err(lost(reason)),
        }
    }

    fn open_mut(&mut self) -> Result<&mut Open, CliError> {
        match self {
            Self::Open(open) => Ok(open),
            Self::Ended(reason, _) => Err(lost(reason)),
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
    /// Adds a reply, and returns whether it was the last one.
    fn add(&mut self, reply: Reply) -> bool {
        // An empty or repeated part would let a server send parts without end.
        let is_useless = match &reply {
            Reply::Working => return false,
            Reply::Compares(_) => self.answer.directory.is_some(),
            Reply::Drifted(paths) => {
                let lengths = paths.iter().map(|path| path.as_str().len());
                self.size += lengths.sum::<usize>() + size_of_val(&**paths);
                paths.is_empty()
            }
            Reply::IndexPart(entries) => {
                let lengths = entries.iter().map(|(path, _)| path.as_str().len());
                self.size += lengths.sum::<usize>() + size_of_val(&**entries);
                entries.is_empty()
            }
            Reply::Missing(chunks) => {
                self.size += chunks.size();
                chunks.size() == 0
            }
            _ => {
                if let Some(asker) = self.asker.take() {
                    // Whoever asked can have gone.
                    let _ = asker.send(Ok((reply, std::mem::take(&mut self.answer))));
                }
                return true;
            }
        };
        let error = if is_useless {
            let message = "the server sent an empty or repeated part of an answer";
            CliError::unexpected(super::SERVER_FAILED, message.to_owned())
        } else if self.size > MAX_ANSWER_SIZE {
            let message = format!(
                "the server's list of the files that Yonder copied takes more than the {} MiB that \
                 this version accepts",
                MAX_ANSWER_SIZE / (1024 * 1024)
            );
            CliError::unexpected("server-index-too-large", message)
        } else {
            // Without an asker, a part only takes up memory.
            if self.asker.is_some() {
                match reply {
                    Reply::Compares(directory) => self.answer.directory = Some(directory),
                    Reply::Drifted(paths) => self.answer.drifted.extend(paths),
                    Reply::IndexPart(entries) => self.answer.index.extend(entries),
                    Reply::Missing(chunks) => self.answer.missing = chunks,
                    _ => unreachable!("the others are the last reply"),
                }
            }
            return false;
        };
        self.answer = Answer::default();
        if let Some(asker) = self.asker.take() {
            let _ = asker.send(Err(error));
        }
        false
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
            self.requests.end(message.clone());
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
            State::Ended(reason, _) => lost(reason),
            State::Open(_) => unreachable!("only the end drops a request before its last reply"),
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
