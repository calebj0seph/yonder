//! Making the copy of a sync on one server equal to the directory on the client.
//!
//! A round scans the directory, sends what differs, and asks the server for a comparison right behind
//! that. The answer has to say that the server's index is what we sent, and that its files are what the
//! index says. Nothing else counts as success, so a wrong belief about the server only costs a round.

use std::{
    cell::RefCell,
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    ffi::{OsStr, OsString},
    future::pending,
    ops::ControlFlow,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::{select, sync::mpsc, time::sleep};
use tokio_util::sync::CancellationToken;

use super::{
    failure::{self, MAX_FAILED},
    interruption,
    outgoing::{Interrupted, Outgoing, Sender, Sent, Step, Unread},
    plan::{Client, Plan},
    postponed::PostponedFiles,
    unfinished::Unfinished,
};
use crate::{
    config::ServerName,
    daemon::{
        local::OpenDirectory,
        primary::{
            ANSWER_TOO_LARGE, Answer, Compared, Pending, Primary, SERVER_FAILED, ServerIndex,
            index_lost,
            requests::memory::{Counted, Reserved},
            unexpected,
        },
        registry::Sync,
        servers::Caller,
        syncs::{
            Syncs, blocking,
            claims::Claims,
            scan::{Scanned, scan_failed},
            turns::ServerCopy,
        },
    },
    error::CliError,
    ipc::flush::FailedPath,
    protocol::{
        change::{ContentSource, FailedPath as FailedPathOnServer, FailureReason, Removal},
        message::{DirectoryId, FileCheck, Reply, Request, SyncKey},
    },
    sync::{
        git,
        ignore::{IgnoreFile, IgnoreFileError},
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
    /// The directory of the sync, from which the whole flush reads.
    pub root: &'a Arc<OpenDirectory>,
    pub caller: Caller,
    pub copy: &'a ServerCopy,
    /// The commands that work on the sync alone, for which a flush ends unless somebody waits for it.
    pub lone_commands: &'a Claims,
    /// Cancelled when the command that waited for the flush or the watch that caused it has gone.
    pub abandoned: &'a CancellationToken,
}

/// Waits until a flush has to end for a command that works on the sync alone. Without this, a server that never
/// gets to the end of its work would hold up `yonder sync stop` for ever. An automatic flush also ends with its
/// watch, because only commands copy then.
pub async fn gives_way(caller: Caller, abandoned: &CancellationToken, lone_commands: &Claims) {
    if caller.is_automatic() {
        select! {
            () = abandoned.cancelled() => {}
            () = lone_commands.any() => {}
        }
    } else {
        // The user who waits can end the flush.
        abandoned.cancelled().await;
        lone_commands.any().await;
    }
}

/// What a flush has found out and done so far. It outlasts a lost connection.
#[derive(Default)]
pub struct Progress {
    /// The server's index at the start of the flush.
    pub first: Option<ServerIndex>,
    /// The server's index as its last answer said, or `None` while we do not know it.
    pub last: Option<ServerIndex>,
    /// Paths at which something had changed the server's copy, and at which the server has undone that.
    pub restored: BTreeSet<WirePath>,
    /// Paths that had drifted before a round without an end, so its connection broke. The server can have
    /// restored them, and nobody gets the answer that says so.
    pub sent_again: BTreeSet<WirePath>,
    pub forgotten: BTreeSet<WirePath>,
    /// What the last scan left out.
    pub left_out: Vec<LeftOut>,
    /// Why the last scan did not know which files are executable, or not for certain.
    pub executable_problem: Option<git::Problem>,
    /// What keeps the server from being up to date. Those on the server come first, and no more than
    /// [`MAX_FAILED`] of them.
    pub failed: Vec<FailedPath>,
    /// The number of other paths that failed on the server.
    pub more_failed: usize,
    /// Those in `sent_again` that the server has not restored, because they failed.
    pub failed_again: BTreeSet<WirePath>,
    /// The files that the server can only replace to set their executable bit. The rest of the flush sends their
    /// content, although nobody has changed them on the server.
    needs_new_file: HashSet<WirePath>,
    /// The number of messages that changed something on the server. The parts of a large file do not
    /// count, because a lost connection makes them useless.
    pub change_count: usize,
    /// The number of [`Changes`](crate::daemon::syncs::watch::changes::Changes) that the last scan found.
    pub scanned_changes: u64,
    pub sent: SentContent,
    /// The files that this flush leaves out if they are still the same, because they have failed a short
    /// time ago.
    pub postponed: PostponedFiles,
    /// The files that the next automatic flushes leave out, with those that this one has left out.
    pub to_postpone: PostponedFiles,
    /// The directory whose files the server has compared at the end of the last round.
    pub directory: Option<DirectoryId>,
    /// The memory of the answers that have paths in `restored`.
    memory: Vec<Reserved>,
    /// The sync from whose copy the server takes files in the next round. It does that once in a flush.
    pub base: Option<SyncKey>,
}

/// The files that went to the server, also those that the server then refused.
#[derive(Default)]
pub struct SentContent {
    /// A path appears as often as it was sent.
    pub paths: Vec<String>,
    /// The size of the content after the compression. The server can take a part of a large file from the old
    /// version there, which does not count.
    pub bytes: u64,
    /// The large file that was announced last, until a part of it or its end is sent.
    announced: Option<String>,
    /// Whether the last request was such a part or end.
    continues: bool,
}

impl SentContent {
    /// Returns what one request sends.
    fn of(request: &Request) -> Self {
        let mut content = Self::default();
        match request {
            Request::Apply { changes, .. } => {
                let puts = changes.puts.iter();
                let files = puts.filter(|put| {
                    let is_sent = matches!(put.source, ContentSource::Sent(_));
                    is_sent && put.entry != Entry::Directory
                });
                content.paths = files.map(|put| put.path.as_str().to_owned()).collect();
                // The compression of nothing also has a size.
                if !content.paths.is_empty() {
                    content.bytes = changes.contents.compressed_length() as u64;
                }
            }
            Request::StartFile { path, .. } => {
                content.announced = Some(path.as_str().to_owned());
            }
            Request::FileData { content: part, .. } => {
                content.bytes = part.compressed_length() as u64;
                content.continues = true;
            }
            Request::EndFile { .. } => content.continues = true,
            _ => {}
        }
        content
    }

    fn add(&mut self, more: Self) {
        if more.continues {
            self.paths.extend(self.announced.take());
        }
        if more.announced.is_some() {
            self.announced = more.announced;
        }
        self.paths.extend(more.paths);
        self.bytes += more.bytes;
    }
}

/// How a round ended.
struct Round {
    /// The server's index after the round.
    index: ServerIndex,
    /// The paths where the server's files are not what its index says, or can be something else.
    drifted: Counted<BTreeSet<WirePath>>,
    failed: Vec<FailedPath>,
    /// As in [`Progress`].
    more_failed: usize,
    /// Whether another round cannot do more.
    is_final: bool,
    /// Whether the round ended early, because `.yonderignore` has changed since the scan.
    is_outdated: bool,
}

/// Runs rounds until the server is up to date or until another round cannot help. `known` is the server's
/// index if we know it. The reasons for a failure at single paths are in [`Progress::failed`].
pub async fn run(
    source: &Source<'_>,
    primary: &Primary,
    known: Option<ServerIndex>,
    progress: &mut Progress,
) -> Result<(), CliError> {
    let mut server = known;
    let mut drifted = Counted::default();
    let mut failures = Failures::default();
    let mut postponed = progress.postponed.clone();
    progress.to_postpone = PostponedFiles::default();
    let mut round = 1;
    let mut outdated_count = 0;
    loop {
        let scanned = source.scan().await?;
        progress.left_out.clone_from(&scanned.scan.left_out);
        progress.scanned_changes = scanned.change_count;
        progress.executable_problem.clone_from(&scanned.git.problem);
        let index = match server {
            Some(index) => index,
            None => {
                let digest = scanned.digest;
                let check = source.check();
                let compared = select! {
                    compared = primary.compare_index(source.key(), digest, check) => compared?,
                    () = source.gives_way() => return Err(interruption()),
                };
                drifted = compared.drifted;
                let own = || Arc::clone(&scanned.scan.index).into();
                compared.index.unwrap_or_else(own)
            }
        };
        // Everything from here on is about this server.
        let theirs = index.clone();
        let scanned = blocking(move || scanned.for_server(&theirs)).await;
        failures.leave_out(std::mem::take(&mut postponed), &scanned.scan.index);
        if source.check() == FileCheck::None {
            // The server does not say that someone has deleted or replaced one of our directories. Without
            // it, nothing in it can be changed. The user can have undone the change since the last round.
            drifted.extend(needed_directories(&scanned.scan.index, &index, &failures));
        }
        progress.first.get_or_insert_with(|| index.clone());
        progress.last = None;
        progress.failed.clear();
        progress.more_failed = 0;
        progress.failed_again.clear();
        let sent_before = progress.sent_again.clone();
        let known = drifted
            .iter()
            .filter(|path| scanned.scan.index.contains_key(path));
        progress.sent_again.extend(known.cloned());
        let before = scanned.git.has_unknown().then(|| index.clone());
        let mut done = source
            .run_round(primary, &scanned, index, drifted, &mut failures, progress)
            .await?;
        if let Some(before) = before {
            // `for_server` makes another copy for each flush, although nothing may have changed. The index from
            // before can be shared, and it counts for the budget if it came from the server.
            let after = done.index.clone();
            let index = blocking(move || if *before == *after { before } else { after });
            done.index = index.await;
        }
        progress.last = Some(done.index.clone());
        progress.sent_again = sent_before;
        progress.failed = done.failed;
        progress.more_failed = done.more_failed;
        let sent_again = progress.sent_again.iter();
        let failed_again = sent_again.filter(|path| failures.covers(path));
        progress.failed_again = failed_again.cloned().collect();
        let mut needs_new_file = Vec::new();
        if !source.caller.is_automatic() {
            // An automatic flush would undo edits on the server that nobody has asked it to look for.
            needs_new_file = failures.needing_new_file();
        }
        failures.has_copied |= !done.is_outdated;
        let has_used_base = !done.is_outdated && progress.base.take().is_some();
        if done.is_final && needs_new_file.is_empty() {
            break;
        }
        progress.needs_new_file.extend(needs_new_file);
        if done.is_outdated {
            outdated_count += 1;
            if outdated_count == MAX_ROUNDS {
                let error = IgnoreFileError::Changing.into();
                return Err(scan_failed(source.name, source.sync, &error));
            }
        } else if has_used_base {
            // The round did not send the files that the base lacks, so it does not count.
        } else if round == MAX_ROUNDS {
            if progress.failed.is_empty() {
                progress.failed = failure::changing_on_server(&done.drifted);
            }
            if progress.failed.is_empty() {
                let message = "the server's list of files is not what this machine sent";
                return Err(CliError::unexpected(SERVER_FAILED, message.to_owned()));
            }
            break;
        } else {
            round += 1;
        }
        if progress.failed.iter().any(failure::is_unread) {
            sleep(UNREAD_DELAY).await;
        }
        drifted = done.drifted;
        server = Some(done.index);
    }
    Ok(())
}

/// Returns the directories that hold something which the server does not have yet, at the paths where another
/// round can help or below them. A removal needs no directory.
fn needed_directories(ours: &Index, server: &Index, failures: &Failures) -> BTreeSet<WirePath> {
    let is_open = |path: &str| {
        let failed = failures.paths.get(path);
        failed.is_some_and(|failed| !failed.is_lasting)
    };
    let mut needed = BTreeSet::new();
    if failures.paths.is_empty() {
        return needed;
    }
    let changed = ours
        .iter()
        .filter(|(path, entry)| server.get(path) != Some(entry));
    for (path, _) in changed {
        let mut parent = path.parent();
        while let Some(directory) = parent {
            parent = directory.parent();
            if ours.get(&directory) == Some(&Entry::Directory)
                && directory.with_parents().any(is_open)
            {
                needed.insert(directory);
            }
        }
    }
    needed
}

impl Source<'_> {
    pub fn key(&self) -> SyncKey {
        self.sync.copy(self.name, self.server)
    }

    async fn scan(&self) -> Result<Arc<Scanned>, CliError> {
        let scanned = match self.caller {
            Caller::Command | Caller::Viewer => {
                let scan = self.syncs.scan(self.name, self.sync, Reads::Changed);
                scan.await?
            }
            Caller::Watcher => select! {
                scanned = self.syncs.scan_automatically(self.name, self.sync) => scanned?,
                () = self.gives_way_early() => return Err(interruption()),
            },
        };
        scanned.ok_or_else(|| self.syncs.root_missing(self.name, self.sync))
    }

    /// Waits until the flush has to end for a command, or with its watch.
    pub async fn gives_way(&self) {
        gives_way(self.caller, self.abandoned, self.lone_commands).await;
    }

    /// As [`gives_way`](Self::gives_way), before the flush has done anything. It then also ends for a flush of
    /// the same copy by a command, which does all of it.
    pub async fn gives_way_early(&self) {
        match self.caller {
            Caller::Command | Caller::Viewer => self.gives_way().await,
            Caller::Watcher => select! {
                () = self.copy.commands.any() => {}
                () = self.gives_way() => {}
            },
        }
    }

    /// Returns how the server looks at its files. An automatic flush does not ask for that, so it leaves
    /// edits on the server alone that are not in the way of a change here.
    fn check(&self) -> FileCheck {
        match self.caller {
            Caller::Command | Caller::Viewer => FileCheck::Changed,
            Caller::Watcher => FileCheck::None,
        }
    }

    /// Sends what differs from the server's `index`, and the paths in `drifted` again. `failures` has those
    /// of the rounds before, and gets those of this one.
    async fn run_round(
        &self,
        primary: &Primary,
        scanned: &Arc<Scanned>,
        index: ServerIndex,
        drifted: Counted<BTreeSet<WirePath>>,
        failures: &mut Failures,
        progress: &mut Progress,
    ) -> Result<Round, CliError> {
        let root = Arc::clone(self.root);
        let (scan, server) = (Arc::clone(scanned), index.clone());
        let mut plan =
            blocking(move || Plan::new(&scan.scan, &server, &drifted, &Now::new(&root))).await;
        for put in &mut plan.puts {
            put.has_content &= !progress.needs_new_file.contains(&put.path);
            if failures.has_copied || progress.base.is_some() {
                put.copied_from = None;
            }
        }
        for removal in &plan.removals {
            // An earlier round can have ended before it sent another decision.
            match removal {
                Removal::Forget(path) => progress.forgotten.insert(path.clone()),
                Removal::Remove(path) => progress.forgotten.remove(path),
            };
        }
        plan.base.clone_from(&progress.base);
        let kept = std::mem::take(&mut plan.kept);
        let unread = std::mem::take(&mut plan.unread);

        if !self.caller.is_automatic() {
            // The user can have saved the file only once, and waits for the result.
            failures.changing.clear();
        }
        failures.start_round(&mut plan, &scanned.scan, index.clone());
        let mut unfinished = Unfinished::new(primary, self.key());
        let (mut sent, answers) = if plan.is_empty() {
            (Sent::default(), Answers::new())
        } else {
            let ignore_file = scanned.scan.ignore_file.clone();
            self.send(
                primary,
                &mut unfinished,
                plan,
                ignore_file,
                failures,
                progress,
            )
            .await?
        };
        let unread_paths = sent.unread.iter().map(|(path, _)| path);
        let newer_paths = sent.newer.iter().map(|(path, _)| path);
        let other_content: Vec<_> = unread_paths.chain(newer_paths).cloned().collect();
        if !other_content.is_empty() {
            self.syncs.forget_scanned(self.sync, other_content).await;
        }
        let skipped = failures.skipped.iter();
        let skipped = skipped.map(|path| (path.clone(), Unread::Changing));
        sent.unread.extend(skipped);
        failures.changing.extend(std::mem::take(&mut sent.given_up));
        progress.sent.bytes += sent.bulk_bytes;
        let is_outdated = sent.is_outdated;
        let scan = Arc::clone(scanned);
        let server = index;
        let (expected, digest, unread) = blocking(move || {
            let Expectation { index, unread } =
                Expectation::new(&scan.scan, &server, &kept, unread, sent);
            let (expected, digest) = match index {
                Some(index) => {
                    let digest = Digest::of(&index);
                    // It has entries of the server's index, so it takes the place of that in the budget.
                    (server.map(|_| Arc::new(index)), digest)
                }
                None => (Arc::clone(&scan.scan.index).into(), scan.digest),
            };
            (expected, digest, unread)
        })
        .await;
        let check = self.check();
        let comparison = primary.start_comparison(self.key(), digest, check).await?;
        self.take_answers(answers, failures, progress).await?;
        let scan = &scanned.scan;
        let refused = failures.to_postpone().into_iter();
        progress.to_postpone = PostponedFiles {
            refused: refused
                .filter_map(|failed| {
                    let entry = *scan.index.get(&failed.path)?;
                    Some((failed, entry))
                })
                .collect(),
            changing: failures.changing.clone(),
        };
        let compared = select! {
            compared = comparison.finish() => compared?,
            () = self.gives_way() => return Err(interruption()),
        };
        progress.directory = compared.directory;
        let (name, server) = (self.name.clone(), self.server.clone());
        let describe =
            move |failed: &FailedPathOnServer| failure::on_server(failed, &name, &server);
        let mut taken = std::mem::take(failures);
        let round;
        (round, *failures) = blocking(move || {
            let round = Round::new(&expected, compared, &mut taken, unread, describe);
            (round, taken)
        })
        .await;
        Ok(Round {
            is_final: round.is_final && !is_outdated,
            is_outdated,
            ..round
        })
    }

    /// Sends everything in the plan. Returns what was sent, and the requests without an answer.
    async fn send(
        &self,
        primary: &Primary,
        unfinished: &mut Unfinished<'_>,
        plan: Plan,
        ignore_file: Option<IgnoreFile>,
        failures: &mut Failures,
        progress: &mut Progress,
    ) -> Result<(Sent, Answers), CliError> {
        let (queue, mut outgoing) = mpsc::channel(QUEUE_LENGTH);
        // Dropping `missing` after an error ends the wait of the thread. It cannot travel in the queue, because
        // a message that arrives while the queue closes stays there.
        let (missing, awaited) = mpsc::channel(1);
        let mut sender = Sender::new(
            Arc::clone(self.root),
            ignore_file,
            self.syncs.seen(self.name, self.sync),
            self.key(),
            queue,
            Arc::clone(&primary.last_file),
            Arc::clone(&failures.refused),
            awaited,
        );
        sender.bulk.clone_from(&primary.bulk);
        let read = async {
            match blocking(move || sender.send(plan)).await {
                Ok(sent) => Ok(sent),
                Err(Interrupted::RootMissing) => Err(self.syncs.root_missing(self.name, self.sync)),
                // The other future has closed the queue, and returns the reason.
                Err(Interrupted::Closed) => pending().await,
                Err(Interrupted::Outdated) => unreachable!("this is no error for the sender"),
            }
        };
        let send = async {
            let mut answers = Answers::new();
            loop {
                let go_on = async {
                    match next(&mut outgoing, &mut answers, primary).await? {
                        Next::Request(Outgoing { request, step }) => {
                            let content = SentContent::of(&request);
                            answers.push_back((step, unfinished.send(request).await?));
                            progress.sent.add(content);
                        }
                        Next::Answer(step, reply, answer) => {
                            if let Err(error) =
                                self.take_answer(step, reply, answer.last, failures, progress)
                            {
                                return Ok(ControlFlow::Break(Some(error)));
                            }
                            if step == Step::EndRecipe {
                                // Nobody waits when the thread has ended.
                                let _ = missing.send(answer.missing).await;
                            }
                        }
                        Next::Refused(error) => return Ok(ControlFlow::Break(Some(error))),
                        Next::End => return Ok(ControlFlow::Break(None)),
                    }
                    Ok::<_, CliError>(ControlFlow::Continue(()))
                };
                let next_step = select! {
                    // Nothing more may go to the server after that.
                    biased;
                    () = self.gives_way() => {
                        // After the last change nothing changes there any more.
                        while answers.back().is_some_and(|(step, _)| !step.changes_files()) {
                            answers.pop_back();
                        }
                        ControlFlow::Break(Some(interruption()))
                    }
                    next_step = go_on => next_step?,
                };
                match next_step {
                    ControlFlow::Continue(()) => {}
                    ControlFlow::Break(None) => break,
                    ControlFlow::Break(Some(error)) => {
                        // This ends the thread at the next chunk of a file.
                        outgoing.close();
                        // The answers name the edits on the server that were overwritten.
                        let _ = self.take_answers(answers, failures, progress).await;
                        return Err(error);
                    }
                }
            }
            Ok(answers)
        };
        // An error drops the queue, which ends the thread that reads.
        tokio::try_join!(read, send)
    }

    /// Takes every answer that still comes, also after one that ends the flush, and returns the first error.
    async fn take_answers(
        &self,
        answers: Answers,
        failures: &mut Failures,
        progress: &mut Progress,
    ) -> Result<(), CliError> {
        let mut result = Ok(());
        for (step, mut pending) in answers {
            match pending.answer().await {
                Ok((reply, answer)) => {
                    let taken = self.take_answer(step, reply, answer.last, failures, progress);
                    result = result.and(taken);
                }
                Err(error) => {
                    let is_refused = error.code == ANSWER_TOO_LARGE;
                    result = result.and(Err(error));
                    if !is_refused {
                        // The others do not come either.
                        return result;
                    }
                }
            }
        }
        result
    }

    /// Takes the answer to a request that changes files.
    fn take_answer(
        &self,
        step: Step,
        reply: Reply,
        memory: Option<Reserved>,
        failures: &mut Failures,
        progress: &mut Progress,
    ) -> Result<(), CliError> {
        if let Step::StartFile(number) = step {
            failures.receiving = Some(number);
        }
        match reply {
            Reply::Changed {
                failed,
                overwritten,
            } => {
                let known = overwritten.into_iter().filter(|path| failures.knows(path));
                let restored_before = progress.restored.len();
                progress.restored.extend(known);
                let has_failed = !failed.is_empty();
                match (&failures.receiving, step) {
                    (_, Step::Change) if !has_failed => progress.change_count += 1,
                    (_, Step::Change) | (None, _) => {}
                    (Some(number), _) if has_failed => {
                        failures.refused.store(*number, Ordering::Relaxed);
                    }
                    // The server takes the end of a file that it has refused, and does nothing.
                    (Some(number), Step::EndFile(_))
                        if *number != failures.refused.load(Ordering::Relaxed) =>
                    {
                        progress.change_count += 1;
                    }
                    _ => {}
                }
                let has_added = failures.add(failed);
                // An answer that adds no path is gone after this.
                if progress.restored.len() > restored_before {
                    progress.memory.extend(memory);
                } else if has_added {
                    failures.memory.extend(memory);
                }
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
    /// There was no room for the answer to the oldest request. The others still come.
    Refused(CliError),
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
            match answered {
                Ok((reply, answer)) => Ok(Next::Answer(step, reply, answer)),
                Err(error) if error.code == ANSWER_TOO_LARGE => Ok(Next::Refused(error)),
                Err(error) => Err(error),
            }
        }
        next = outgoing.recv() => Ok(next.map_or(Next::End, Next::Request)),
        error = primary.ended() => Err(error),
    }
}

/// The requests of a round without an answer.
pub type Answers = VecDeque<(Step, Pending)>;

impl Round {
    fn new(
        expected: &ServerIndex,
        compared: Compared,
        failures: &mut Failures,
        unread: Vec<FailedPath>,
        describe: impl Fn(&FailedPathOnServer) -> FailedPath,
    ) -> Self {
        let Compared { drifted, index, .. } = compared;
        if index.is_none() && drifted.is_empty() {
            // The server has everything, whatever failed on the way.
            failures.paths.clear();
            return Self {
                index: expected.clone(),
                drifted,
                is_final: failures.has_skipped_all(&unread),
                is_outdated: false,
                failed: unread,
                more_failed: 0,
            };
        }
        let index = index.unwrap_or_else(|| expected.clone());
        // The rest decides about another round.
        let is_lasting = |path: &WirePath| failures.has_lasting(path);
        let is_final = failures.has_skipped_all(&unread)
            && drifted.iter().all(is_lasting)
            && expected
                .iter()
                .filter(|(path, entry)| index.get(path) != Some(entry))
                .all(|(path, _)| is_lasting(path))
            && index
                .keys()
                .filter(|path| !expected.contains_key(path))
                .all(is_lasting);
        let on_server = failures.first();
        let more_failed = failures.paths.len() - on_server.len();
        let on_server = on_server.iter().map(describe);
        Self {
            failed: on_server.chain(unread).collect(),
            more_failed,
            is_final,
            is_outdated: false,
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
struct Now {
    opener: RefCell<Opener>,
    /// The names in each directory that was listed. The root is an empty path.
    listed: RefCell<HashMap<String, HashSet<OsString>>>,
}

impl Now {
    fn new(root: &OpenDirectory) -> Self {
        Self {
            opener: RefCell::new(Opener::new(root.handle())),
            listed: RefCell::default(),
        }
    }
}

impl Client for Now {
    fn find(&self, path: &WirePath) -> Option<bool> {
        let mut opener = self.opener.borrow_mut();
        let is_directory = opener.is_directory(path).ok()?;
        // Some file systems, such as that of Windows, also find a file under another capitalisation or a
        // short name. Only the listing has the name itself.
        let parent = path.parent();
        let parent = parent.as_ref().map_or("", WirePath::as_str);
        let mut listed = self.listed.borrow_mut();
        if !listed.contains_key(parent) {
            let names = opener.names_beside(path).ok()?;
            listed.insert(parent.to_owned(), names.into_iter().collect());
        }
        let has_name = listed[parent].contains(OsStr::new(path.name()));
        has_name.then_some(is_directory)
    }

    fn has_other_name(&self, path: &WirePath) -> bool {
        let is_there = self.opener.borrow_mut().is_directory(path).is_ok();
        let mut parts = path.with_parents().map(str::to_owned);
        is_there
            && parts.any(|part| {
                let part = part.try_into();
                part.is_ok_and(|part| self.find(&part).is_none())
            })
    }

    fn read_error(&self, path: &WirePath) -> Option<String> {
        let opened = self.opener.borrow_mut().open(path);
        opened.err().map(|error| error.to_string())
    }
}

/// Why the server did not do what we asked at a path.
struct Failed {
    /// The place in the order in which the failures came.
    number: usize,
    reason: FailureReason,
    /// Whether another round of this flush cannot help. Only a person can change what is in the way, and space
    /// only comes when other files or flushes make some.
    is_lasting: bool,
}

/// The paths at which the server did not do what we asked.
#[derive(Default)]
struct Failures {
    /// All of them. Only the first [`MAX_FAILED`] have the text of the server.
    paths: HashMap<String, Failed>,
    /// The number of paths that were added so far, over all rounds.
    count: usize,
    /// The memory of the answers that named the paths.
    memory: Vec<Reserved>,
    /// The large files that changed while they were sent. An automatic flush does not try them again, whatever
    /// they have now, because it could send them in vain for ever. That of a command has a few rounds for them.
    changing: BTreeSet<WirePath>,
    /// Those in `changing` that this round would have to send.
    skipped: BTreeSet<WirePath>,
    /// The indexes of the client and of the server. A path in neither is none of ours.
    known: [ServerIndex; 2],
    /// The number of the last large file that the server refused, which the thread that reads also needs.
    refused: Arc<AtomicU64>,
    /// The number of the large file to which the next answers belong.
    receiving: Option<u64>,
    /// Whether the server has had its chance to copy files from other paths. What it lacks after that is sent.
    has_copied: bool,
}

impl Failures {
    /// Returns the paths that failed, for the next automatic flushes to leave out. They have no text, whose
    /// memory nobody would count.
    fn to_postpone(&self) -> Vec<FailedPathOnServer> {
        let mut all: Vec<_> = self.paths.iter().collect();
        // An automatic flush has nothing else to send for these, and no later one can do more.
        all.retain(|(_, failed)| failed.reason != FailureReason::NeedsNewFile);
        all.sort_unstable_by_key(|(_, failed)| failed.number);
        let all = all.into_iter().map(|(path, failed)| {
            let mut reason = failed.reason.clone();
            reason.forget_text();
            FailedPathOnServer {
                path: path.clone().try_into().expect("it was a `WirePath`"),
                reason,
            }
        });
        all.collect()
    }

    /// Adds the paths that failed in an earlier flush, if the client still has the same there.
    fn leave_out(&mut self, postponed: PostponedFiles, index: &Index) {
        self.changing.extend(postponed.changing);
        for (failed, entry) in postponed.refused {
            if index.get(&failed.path) == Some(&entry) {
                self.insert(failed, true);
            }
        }
    }

    /// Forgets the failures at which this round tries again, or that the user has undone. Takes the others out
    /// of the plan, with everything below them.
    fn start_round(&mut self, plan: &mut Plan, scan: &Scan, server: ServerIndex) {
        let known = [Arc::clone(&scan.index).into(), server];
        let [before, _] = std::mem::replace(&mut self.known, known);
        self.receiving = None;
        // Something else at the path is another file. The first round knows nothing from before.
        let is_same = |path: &str| {
            let path: WirePath = path.to_owned().try_into().expect("it was a `WirePath`");
            before.is_empty() || before.get(&path) == scan.index.get(&path)
        };
        self.paths.retain(|path, failed| {
            failed.is_lasting && failed.reason != FailureReason::NeedsNewFile && is_same(path)
        });
        if !self.paths.is_empty() {
            let planned = plan.puts.iter().flat_map(|put| put.path.with_parents());
            let planned: HashSet<_> = planned.collect();
            self.paths.retain(|path, _| planned.contains(&**path));
        }
        if self.paths.is_empty() {
            self.memory.clear();
        }
        plan.puts.retain(|put| !self.covers(&put.path));
        // A directory or a small file can have taken the place of one.
        let skipped = plan.puts.iter();
        let skipped = skipped.filter(|put| put.seen.is_some() && self.changing.contains(&put.path));
        self.skipped = skipped.map(|put| put.path.clone()).collect();
        // A scan can come to a file at a moment at which it changes, and then leaves it out.
        let is_unread = |path: &WirePath| {
            let mut left_out = scan.left_out.iter();
            left_out.any(|one| one.path == path.as_str() && one.reason.is_unread())
        };
        self.changing
            .retain(|path| self.skipped.contains(path) || is_unread(path));
        plan.puts.retain(|put| !self.skipped.contains(&put.path));
    }

    /// Whether another round cannot read more, because it skips these files too.
    fn has_skipped_all(&self, unread: &[FailedPath]) -> bool {
        let skipped = |one: &FailedPath| {
            let path = one.path.clone().try_into();
            path.is_ok_and(|path| self.skipped.contains(&path))
        };
        unread.iter().all(skipped)
    }

    /// Whether the path or a directory that holds it has failed.
    fn covers(&self, path: &WirePath) -> bool {
        !self.paths.is_empty()
            && path
                .with_parents()
                .any(|part| self.paths.contains_key(part))
    }

    /// Returns whether there is a new one.
    fn add(&mut self, failed: Vec<FailedPathOnServer>) -> bool {
        let count_before = self.count;
        for one in failed {
            // Each later message with something below a path that failed names the path again.
            if !self.knows(&one.path) || self.covers(&one.path) {
                continue;
            }
            let is_lasting = match one.reason {
                FailureReason::Blocked(_)
                | FailureReason::NeedsNewFile
                | FailureReason::NoRoom
                | FailureReason::DiskFull(_) => true,
                FailureReason::Failed(_) => false,
            };
            self.insert(one, is_lasting);
        }
        self.count > count_before
    }

    fn insert(&mut self, failed: FailedPathOnServer, is_lasting: bool) {
        let FailedPathOnServer { path, mut reason } = failed;
        // Nobody sees the texts of the others.
        if self.paths.len() >= MAX_FAILED {
            reason.forget_text();
        }
        let number = self.count;
        self.count += 1;
        let failed = Failed {
            number,
            reason,
            is_lasting,
        };
        self.paths.insert(path.into_string(), failed);
    }

    fn needing_new_file(&self) -> Vec<WirePath> {
        let paths = self.paths.iter();
        let paths = paths.filter(|(_, failed)| failed.reason == FailureReason::NeedsNewFile);
        paths
            .map(|(path, _)| path.clone().try_into().expect("it was a `WirePath`"))
            .collect()
    }

    /// Returns the first [`MAX_FAILED`], in the order in which they came. Those that wait for a command come
    /// last, because an automatic flush tries the others again.
    fn first(&self) -> Vec<FailedPathOnServer> {
        let mut all: Vec<_> = self.paths.iter().collect();
        all.sort_unstable_by_key(|(_, failed)| {
            (failed.reason == FailureReason::NeedsNewFile, failed.number)
        });
        all.into_iter()
            .take(MAX_FAILED)
            .map(|(path, failed)| FailedPathOnServer {
                path: path.clone().try_into().expect("it was a `WirePath`"),
                reason: failed.reason.clone(),
            })
            .collect()
    }

    fn knows(&self, path: &WirePath) -> bool {
        self.known.iter().any(|index| index.contains_key(path))
    }

    /// Whether another round cannot help the path or a directory that holds it.
    fn has_lasting(&self, path: &WirePath) -> bool {
        !self.paths.is_empty()
            && path.with_parents().any(|part| {
                let failed = self.paths.get(part);
                failed.is_some_and(|failed| failed.is_lasting)
            })
    }
}
