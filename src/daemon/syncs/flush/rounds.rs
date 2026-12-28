//! Making the copy of a sync on one server equal to the directory on the client.
//!
//! A round scans the directory, sends what differs, and asks the server for a comparison right behind
//! that. The answer has to say that the server's index is what we sent, and that its files are what the
//! index says. Nothing else counts as success, so a wrong belief about the server only costs a round.

use std::{
    cell::RefCell,
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::{sync::mpsc, time::sleep};

use super::{
    failure::{self, MAX_FAILED},
    outgoing::{Interrupted, Outgoing, Sender, Sent, Step, Unread},
    plan::{Client, Plan},
    unfinished::Unfinished,
};
use crate::{
    config::ServerName,
    daemon::{
        primary::{Answer, Compared, Pending, Primary, index_lost, unexpected},
        registry::Sync,
        syncs::{Syncs, blocking, local_root_missing, scan::Scanned},
    },
    error::CliError,
    ipc::flush::FailedPath,
    protocol::{
        change::{FailedPath as FailedPathOnServer, FailureReason, Removal},
        message::{FileCheck, Reply, SyncKey},
    },
    sync::{
        index::{Digest, Entry, Index},
        name::SyncName,
        path::WirePath,
        scan::{LeftOut, Reads, Scan},
        source::Opener,
    },
};

#[cfg(test)]
mod tests;

/// How often a flush sends what differs before it gives up.
const MAX_ROUNDS: usize = 3;

/// The wait before the next round when a file could not be read. Some programs, such as virus scanners,
/// keep a file for themselves for a moment.
const UNREAD_DELAY: Duration = Duration::from_millis(200);

/// The number of messages that can wait for the connection.
const QUEUE_LENGTH: usize = 4;

/// A sync whose directory a flush sends.
pub struct Source<'a> {
    pub syncs: &'a Syncs,
    pub name: &'a SyncName,
    pub server: &'a ServerName,
    pub sync: &'a Sync,
}

/// What a flush has found out and done so far. It outlasts a lost connection.
#[derive(Default)]
pub struct Progress {
    /// The server's index at the start of the flush.
    pub first: Option<Arc<Index>>,
    /// The server's index as its last answer said, or `None` while we do not know it.
    pub last: Option<Arc<Index>>,
    /// Paths at which something had changed the server's copy, and at which the server has undone that.
    pub restored: BTreeSet<WirePath>,
    /// Paths that had drifted before a round without an end, so its connection broke. The server can have
    /// restored them, and nobody gets the answer that says so.
    pub sent_again: BTreeSet<WirePath>,
    pub forgotten: BTreeSet<WirePath>,
    /// What the last scan left out.
    pub left_out: Vec<LeftOut>,
    /// What keeps the server from being up to date.
    pub failed: Vec<FailedPath>,
    /// The number of messages that changed something on the server. The parts of a large file do not
    /// count, because a lost connection makes them useless.
    pub change_count: usize,
}

/// How a round ended.
struct Round {
    /// The server's index after the round.
    index: Arc<Index>,
    /// The paths where the server's files are not what its index says.
    drifted: BTreeSet<WirePath>,
    failed: Vec<FailedPath>,
    /// Whether another round cannot do more.
    is_final: bool,
}

/// Runs rounds until the server is up to date or until another round cannot help. `known` is the server's
/// index if we know it. The reasons for a failure at single paths are in [`Progress::failed`].
pub async fn run(
    source: &Source<'_>,
    primary: &Primary,
    known: Option<Arc<Index>>,
    progress: &mut Progress,
) -> Result<(), CliError> {
    let mut server = known;
    let mut drifted = BTreeSet::new();
    let mut without_room = Vec::new();
    for round in 1.. {
        let scanned = source.scan().await?;
        progress.left_out.clone_from(&scanned.scan.left_out);
        let index = match server {
            Some(index) => index,
            None => {
                let digest = scanned.digest;
                let check = FileCheck::Changed;
                let compared = primary.compare_index(source.key(), digest, check).await?;
                drifted = compared.drifted;
                let index = compared.index.map(Arc::new);
                index.unwrap_or_else(|| Arc::clone(&scanned.scan.index))
            }
        };
        progress.first.get_or_insert_with(|| Arc::clone(&index));
        progress.last = None;
        progress.failed.clear();
        let sent_before = progress.sent_again.clone();
        let known = drifted
            .iter()
            .filter(|path| scanned.scan.index.contains_key(path));
        progress.sent_again.extend(known.cloned());
        let done = source
            .run_round(
                primary,
                &scanned,
                index,
                drifted,
                &mut without_room,
                progress,
            )
            .await?;
        progress.last = Some(Arc::clone(&done.index));
        progress.sent_again = sent_before;
        progress.failed = done.failed;
        if done.is_final {
            break;
        }
        if round == MAX_ROUNDS {
            if progress.failed.is_empty() {
                progress.failed = failure::changing_on_server(&done.drifted);
            }
            if progress.failed.is_empty() {
                let message = "the server's list of files is not what this machine sent";
                return Err(CliError::unexpected("server-failed", message.to_owned()));
            }
            break;
        }
        if progress.failed.iter().any(failure::is_unread) {
            sleep(UNREAD_DELAY).await;
        }
        server = Some(done.index);
        drifted = done.drifted;
    }
    Ok(())
}

impl Source<'_> {
    pub fn key(&self) -> SyncKey {
        SyncKey {
            name: self.name.clone(),
            id: self.sync.id.clone(),
        }
    }

    async fn scan(&self) -> Result<Arc<Scanned>, CliError> {
        let scanned = self.syncs.scan(self.name, self.sync, Reads::Changed);
        scanned
            .await?
            .ok_or_else(|| local_root_missing(self.name, self.sync))
    }

    /// Sends what differs from the server's `index`, and the paths in `drifted` again. `without_room` has the
    /// large files for which the server had no room in an earlier round. They are not sent again, because
    /// reading them takes long and the other files are probably still on their way.
    async fn run_round(
        &self,
        primary: &Primary,
        scanned: &Arc<Scanned>,
        index: Arc<Index>,
        drifted: BTreeSet<WirePath>,
        without_room: &mut Vec<FailedPathOnServer>,
        progress: &mut Progress,
    ) -> Result<Round, CliError> {
        let directory = self.sync.directory.clone();
        let (scan, server) = (Arc::clone(scanned), Arc::clone(&index));
        let mut plan =
            blocking(move || Plan::new(&scan.scan, &server, &drifted, &Now::new(directory.path())))
                .await;
        let forgotten = plan.removals.iter().filter_map(|removal| match removal {
            Removal::Forget(path) => Some(path.clone()),
            Removal::Remove(_) => None,
        });
        progress.forgotten.extend(forgotten);
        let kept = std::mem::take(&mut plan.kept);
        let unread = std::mem::take(&mut plan.unread);

        let mut failures = Failures {
            failed: Vec::new(),
            paths: HashMap::new(),
            known: [Arc::clone(&scanned.scan.index), Arc::clone(&index)],
            refused: Arc::default(),
        };
        plan.puts
            .retain(|put| without_room.iter().all(|failed| failed.path != put.path));
        failures.add(without_room.clone());
        let mut unfinished = Unfinished::new(primary, self.key());
        let (sent, answers) = if plan.is_empty() {
            (Sent::default(), Answers::new())
        } else {
            self.send(primary, &mut unfinished, plan, &mut failures, progress)
                .await?
        };
        let scan = Arc::clone(scanned);
        let (expected, digest, unread) = blocking(move || {
            let Expectation { index, unread } =
                Expectation::new(&scan.scan, &index, &kept, unread, sent);
            let (expected, digest) = match index {
                Some(index) => {
                    let digest = Digest::of(&index);
                    (Arc::new(index), digest)
                }
                None => (Arc::clone(&scan.scan.index), scan.digest),
            };
            (expected, digest, unread)
        })
        .await;
        let check = FileCheck::Changed;
        let comparison = primary.start_comparison(self.key(), digest, check).await?;
        // This gives up a file that changed too often.
        unfinished.forget();
        for (step, mut pending) in answers {
            self.take_answer(step, pending.answer().await?.0, &mut failures, progress)?;
        }
        let failed = failures.failed.iter();
        *without_room = failed
            .filter(|failed| failed.reason == FailureReason::NoRoom)
            .cloned()
            .collect();
        let compared = comparison.finish().await?;
        let (name, server) = (self.name.clone(), self.server.clone());
        let describe =
            move |failed: &FailedPathOnServer| failure::on_server(failed, &name, &server);
        Ok(blocking(move || Round::new(&expected, compared, &failures, unread, describe)).await)
    }

    /// Sends everything in the plan. Returns what was sent, and the requests without an answer.
    async fn send(
        &self,
        primary: &Primary,
        unfinished: &mut Unfinished<'_>,
        plan: Plan,
        failures: &mut Failures,
        progress: &mut Progress,
    ) -> Result<(Sent, Answers), CliError> {
        let (queue, mut outgoing) = mpsc::channel(QUEUE_LENGTH);
        let directory = self.sync.directory.clone();
        // Dropping `missing` after an error ends the wait of the thread. It cannot travel in the queue, because
        // a message that arrives while the queue closes stays there.
        let (missing, awaited) = mpsc::channel(1);
        let sender = Sender::new(
            directory,
            self.key(),
            queue,
            Arc::clone(&primary.last_file),
            Arc::clone(&failures.refused),
            awaited,
        );
        let read = async {
            let sent = blocking(move || sender.send(plan)).await;
            sent.map_err(|interrupted| match interrupted {
                Interrupted::RootMissing => local_root_missing(self.name, self.sync),
                Interrupted::Closed => unreachable!("only an error closes the queue early"),
            })
        };
        let send = async {
            let mut answers = Answers::new();
            loop {
                match next(&mut outgoing, &mut answers, primary).await? {
                    Next::Request(Outgoing { request, step }) => {
                        answers.push_back((step, unfinished.send(request).await?));
                    }
                    Next::Answer(step, reply, answer) => {
                        self.take_answer(step, reply, failures, progress)?;
                        if step == Step::EndRecipe {
                            // Nobody waits when the thread has ended.
                            let _ = missing.send(answer.missing).await;
                        }
                    }
                    Next::End => break,
                }
            }
            Ok(answers)
        };
        // An error drops the queue, which ends the thread that reads.
        tokio::try_join!(read, send)
    }

    /// Takes the answer to a request that changes files.
    fn take_answer(
        &self,
        step: Step,
        reply: Reply,
        failures: &mut Failures,
        progress: &mut Progress,
    ) -> Result<(), CliError> {
        match reply {
            Reply::Changed {
                failed,
                overwritten,
            } => {
                let known = overwritten.into_iter().filter(|path| failures.knows(path));
                progress.restored.extend(known);
                let has_failed = !failed.is_empty();
                match step {
                    Step::StartFile(number) if has_failed => {
                        failures.refused.store(number, Ordering::Relaxed);
                    }
                    // The server takes the end of a file that it has refused, and does nothing.
                    Step::EndFile(number) if number == failures.refused.load(Ordering::Relaxed) => {
                    }
                    Step::Change | Step::EndFile(_) if !has_failed => progress.change_count += 1,
                    _ => {}
                }
                failures.add(failed);
                Ok(())
            }
            Reply::IndexLost(reason) => Err(index_lost(self.name, &reason)),
            reply => Err(unexpected(&reply)),
        }
    }
}

/// What comes next while the thread reads the files.
pub enum Next {
    Request(Outgoing),
    /// The answer to the oldest request, with what came before it.
    Answer(Step, Reply, Answer),
    /// Everything has been sent.
    End,
}

/// Waits for the oldest answer or the next request to send. The thread can read a file for minutes before it
/// has another request, and must not go on after an error or the end of the connection.
pub async fn next(
    outgoing: &mut mpsc::Receiver<Outgoing>,
    answers: &mut Answers,
    primary: &Primary,
) -> Result<Next, CliError> {
    let oldest = async {
        let (_, pending) = answers.front_mut()?;
        Some(pending.answer().await)
    };
    tokio::select! {
        biased;
        Some(answered) = oldest => {
            let (step, _) = answers.pop_front().expect("the oldest request has an answer");
            let (reply, answer) = answered?;
            Ok(Next::Answer(step, reply, answer))
        }
        next = outgoing.recv() => Ok(next.map_or(Next::End, Next::Request)),
        error = primary.ended() => Err(error),
    }
}

/// The requests of a round without an answer.
pub type Answers = VecDeque<(Step, Pending)>;

impl Round {
    fn new(
        expected: &Arc<Index>,
        compared: Compared,
        failures: &Failures,
        unread: Vec<FailedPath>,
        describe: impl Fn(&FailedPathOnServer) -> FailedPath,
    ) -> Self {
        let Compared { drifted, index } = compared;
        if index.is_none() && drifted.is_empty() {
            // The server has everything, whatever failed on the way.
            return Self {
                index: Arc::clone(expected),
                drifted,
                is_final: unread.is_empty(),
                failed: unread,
            };
        }
        let index = index.map_or_else(|| Arc::clone(expected), Arc::new);
        // The rest decides about another round.
        let is_lasting = |path: &WirePath| failures.has_lasting(path);
        let is_final = unread.is_empty()
            && drifted.iter().all(is_lasting)
            && expected
                .iter()
                .filter(|(path, entry)| index.get(path) != Some(entry))
                .all(|(path, _)| is_lasting(path))
            && index
                .keys()
                .filter(|path| !expected.contains_key(path))
                .all(is_lasting);
        let on_server = failures.failed.iter().map(describe);
        Self {
            failed: on_server.chain(unread).collect(),
            is_final,
            index,
            drifted,
        }
    }
}

/// What the server must have after a round in which nothing failed.
struct Expectation {
    /// `None` when it is the index of the scan.
    index: Option<Index>,
    /// Every path where that is not what the client has, or a directory above it or a path below it. With
    /// any of them, the server is not up to date, whatever it says about the index.
    unread: Vec<FailedPath>,
}

impl Expectation {
    /// `server` is the server's index before the round. `kept` and `unread` come from the plan.
    fn new(
        scan: &Scan,
        server: &Index,
        kept: &[WirePath],
        mut unread: Vec<(WirePath, Unread)>,
        sent: Sent,
    ) -> Self {
        let after_scan: Vec<_> = sent.unread.iter().map(|(path, _)| path.clone()).collect();
        unread.extend(sent.unread);
        let mut unread = failure::unread(&scan.left_out, unread);
        if unread.is_empty() && kept.is_empty() && sent.newer.is_empty() && sent.gone.is_empty() {
            return Self {
                index: None,
                unread,
            };
        }
        let mut index = Index::clone(&scan.index);
        index.extend(sent.newer);
        for path in &sent.gone {
            index.remove(path);
        }
        let mut named: HashSet<_> = unread.iter().map(|one| one.path.clone()).collect();
        // A directory stays because of what is named in it.
        let holds_named: HashSet<_> = unread
            .iter()
            .flat_map(|one| {
                let ends = one.path.match_indices('/');
                ends.map(|(end, _)| one.path[..end].to_owned())
            })
            .collect();
        // Nothing else takes an entry from the server, and each such entry gets a name here.
        let mut take_from_server = |path: &WirePath, entry: Option<&Entry>| {
            match entry {
                Some(entry) => index.insert(path.clone(), *entry),
                None => index.remove(path),
            };
            if !path.with_parents().any(|part| named.contains(part))
                && !holds_named.contains(path.as_str())
            {
                named.insert(path.as_str().to_owned());
                let one = (path.clone(), Unread::Changing);
                unread.extend(failure::unread(&[], vec![one]));
            }
        };
        for path in &after_scan {
            // The round has removed a directory that was there.
            let entry = server.get(path);
            take_from_server(path, entry.filter(|entry| **entry != Entry::Directory));
        }
        for path in kept {
            take_from_server(path, server.get(path));
        }
        Self {
            index: Some(index),
            unread,
        }
    }
}

/// The client's directory as it is now.
struct Now<'a> {
    root: &'a Path,
    /// The names in each directory that was listed.
    listed: RefCell<HashMap<PathBuf, HashSet<OsString>>>,
}

impl<'a> Now<'a> {
    fn new(root: &'a Path) -> Self {
        Self {
            root,
            listed: RefCell::default(),
        }
    }
}

impl Client for Now<'_> {
    fn find(&self, path: &WirePath) -> Option<bool> {
        let place = self.root.join(path.as_str());
        let found = fs::symlink_metadata(&place).ok()?;
        // Some file systems, such as that of Windows, also find a file under another capitalisation or a
        // short name. Only the listing has the name itself.
        let (parent, name) = (place.parent()?, place.file_name()?);
        let mut listed = self.listed.borrow_mut();
        if !listed.contains_key(parent) {
            let names = fs::read_dir(parent).ok()?;
            let names = names.filter_map(|entry| Some(entry.ok()?.file_name()));
            listed.insert(parent.to_owned(), names.collect());
        }
        listed[parent].contains(name).then_some(found.is_dir())
    }

    fn has_other_name(&self, path: &WirePath) -> bool {
        let is_there = fs::symlink_metadata(self.root.join(path.as_str())).is_ok();
        let mut parts = path.with_parents().map(str::to_owned);
        is_there
            && parts.any(|part| {
                let part = part.try_into();
                part.is_ok_and(|part| self.find(&part).is_none())
            })
    }

    fn read_error(&self, path: &WirePath) -> Option<String> {
        let opened = Opener::new(self.root).open(path);
        opened.err().map(|error| error.to_string())
    }
}

/// The paths at which the server did not do what we asked.
struct Failures {
    failed: Vec<FailedPathOnServer>,
    /// Whether another round cannot help each path that failed. Only a person can change what is in the way,
    /// and room comes only with the end of other flushes.
    paths: HashMap<String, bool>,
    /// The indexes of the client and of the server. A path in neither is none of ours.
    known: [Arc<Index>; 2],
    /// The number of the last large file that the server refused, which the thread that reads also needs.
    refused: Arc<AtomicU64>,
}

impl Failures {
    fn add(&mut self, failed: Vec<FailedPathOnServer>) {
        for one in failed {
            // The limit keeps a server from filling the memory of this machine.
            if self.failed.len() == MAX_FAILED {
                return;
            }
            if !self.knows(&one.path) {
                continue;
            }
            // Each later message with something below a path that failed names the path again.
            if !one
                .path
                .with_parents()
                .any(|part| self.paths.contains_key(part))
            {
                let is_lasting = matches!(
                    one.reason,
                    FailureReason::Blocked(_) | FailureReason::NoRoom
                );
                self.paths.insert(one.path.as_str().to_owned(), is_lasting);
                self.failed.push(one);
            }
        }
    }

    fn knows(&self, path: &WirePath) -> bool {
        self.known.iter().any(|index| index.contains_key(path))
    }

    /// Whether another round cannot help the path or a directory that holds it.
    fn has_lasting(&self, path: &WirePath) -> bool {
        !self.paths.is_empty()
            && path
                .with_parents()
                .any(|part| self.paths.get(part) == Some(&true))
    }
}
