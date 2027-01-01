//! Bringing a sync's copy on one server up to date with the local directory.
//!
//! Each round scans the local directory, sends the differences, and immediately asks the server to
//! compare its state. A round succeeds only when the server confirms its index matches what we sent and,
//! when files are checked, that they match the index, so a wrong assumption only costs a round.

use std::{
    cell::RefCell,
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    ffi::{OsStr, OsString},
    future::pending,
    io,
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
    interruption, name_clashes,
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
        message::{DirectoryId, FileCheck, MAX_FINISHED_FILES, Reply, Request, SyncKey},
    },
    sync::{
        git,
        ignore::{IgnoreFile, IgnoreFileError},
        index::{Digest, Entry, Index},
        name::SyncName,
        path::WirePath,
        scan::{LeftOut, Reads, Scan},
        source::{Opener, is_gone},
    },
};

#[cfg(test)]
mod tests;

/// Maximum number of ordinary rounds per connection before giving up. Outdated rounds have a separate
/// limit of the same size, and the base-copy round does not count.
const MAX_ROUNDS: usize = 3;

/// Delay before the next round when a file could not be read, because programs such as virus scanners
/// briefly lock a file.
const UNREAD_DELAY: Duration = Duration::from_millis(200);

/// Maximum number of outgoing requests buffered between the reader thread and the connection.
const QUEUE_LENGTH: usize = 4;

/// Inputs and coordination handles for flushing one sync to one server.
pub struct Source<'a> {
    pub syncs: &'a Syncs,
    pub name: &'a SyncName,
    pub server: &'a ServerName,
    pub sync: &'a Sync,
    /// Open handle to the sync's local directory, used throughout the flush.
    pub root: &'a Arc<OpenDirectory>,
    pub caller: Caller,
    pub copy: &'a ServerCopy,
    /// Exclusive commands on this sync, which a flush yields to once no caller is waiting for it.
    pub lone_commands: &'a Claims,
    /// Cancelled when the waiting command stops waiting or the watch that triggered this flush ends.
    pub abandoned: &'a CancellationToken,
}

/// Waits until this flush must yield to an exclusive command on the sync. Without this, a server that
/// never finishes would hold up `yonder sync stop` indefinitely. An automatic flush also ends when its
/// watch stops, because only commands copy after that.
pub async fn gives_way(caller: Caller, abandoned: &CancellationToken, lone_commands: &Claims) {
    if caller.is_automatic() {
        select! {
            () = abandoned.cancelled() => {}
            () = lone_commands.any() => {}
        }
    } else {
        // Do not yield to an exclusive command while a caller is still waiting for this flush.
        abandoned.cancelled().await;
        lone_commands.any().await;
    }
}

/// Progress accumulated across rounds of a flush. Preserved across lost connections.
#[derive(Default)]
pub struct Progress {
    /// The server's index at the start of the flush.
    pub first: Option<ServerIndex>,

    /// Server index reported by the last completed round, or `None` while unknown.
    pub last: Option<ServerIndex>,

    /// Paths modified or deleted on the server outside Yonder that the server has now restored.
    pub restored: BTreeSet<WirePath>,

    pub forgotten: BTreeSet<WirePath>,

    /// What the last scan left out.
    pub left_out: Vec<LeftOut>,

    /// Why the last scan could not determine executable bits, or could not do so reliably.
    pub executable_problem: Option<git::Problem>,

    /// Per-path failures keeping the server out of date. Server-side failures come first (at most
    /// [`MAX_FAILED`] of them), followed by local unread paths.
    pub failed: Vec<FailedPath>,

    /// Count of additional server-side failed paths omitted from `failed`.
    pub more_failed: usize,

    /// Files whose executable bit the server can only update by replacing them. Later rounds send their
    /// content even though nothing has changed them on the server.
    needs_new_file: HashSet<WirePath>,

    /// Server index at the start of the last round.
    pub round_start: Option<ServerIndex>,

    /// Whether the flush has connected again after a lost connection.
    pub has_reconnected: bool,

    /// Whether the server has applied a request completely.
    pub has_changes: bool,

    /// The number of [`Changes`](crate::daemon::syncs::watch::changes::Changes) that the last scan found.
    pub scanned_changes: u64,

    pub sent: SentContent,

    /// Files that recently failed and are skipped by this flush (refused paths only while unchanged).
    pub postponed: PostponedFiles,

    /// Files for subsequent automatic flushes to skip, including those skipped by this flush.
    pub to_postpone: PostponedFiles,

    /// Identifier of the server directory whose files were compared at the end of the last round.
    pub directory: Option<DirectoryId>,

    /// Budget reservations for server replies whose paths are held in `restored`.
    memory: Vec<Reserved>,

    /// Base sync the server copies files from in the next round, used in at most one completed round.
    pub base: Option<SyncKey>,
}

/// Files and symlinks sent to the server, including those the server later refused.
#[derive(Default)]
pub struct SentContent {
    /// Each path appears once for every time it was sent.
    pub paths: Vec<String>,

    /// Compressed bytes sent to the server. Blocks that the server copies from its version of a large file
    /// are not counted.
    pub bytes: u64,

    /// Path of the most recently announced large file, held until a data part or `EndFile` is sent.
    announced: Option<String>,

    /// Whether this `SentContent` came from a `FileData` or `EndFile` request.
    continues: bool,
}

impl SentContent {
    /// Extracts the paths and compressed byte count sent by one request.
    fn of(request: &Request) -> Self {
        let mut content = Self::default();
        match request {
            Request::Apply { changes, .. } => {
                let sent_files = changes.puts.iter().filter(|put| {
                    let is_sent = matches!(put.source, ContentSource::Sent(_));
                    is_sent && put.entry != Entry::Directory
                });
                content.paths = sent_files.map(|put| put.path.as_str().to_owned()).collect();

                // Compressing an empty buffer still produces non-zero framing bytes.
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

/// Outcome of a single flush round.
struct Round {
    /// The server's index after the round.
    index: ServerIndex,

    /// Paths where the server's files differ from its index, or might differ.
    drifted: Counted<BTreeSet<WirePath>>,

    failed: Vec<FailedPath>,

    /// Additional server-side failed paths omitted from `failed`, as in [`Progress::more_failed`].
    more_failed: usize,

    /// Whether running another round cannot make further progress.
    is_final: bool,

    /// Whether the round stopped early because `.yonderignore` changed or could not be read since the
    /// scan.
    is_outdated: bool,
}

/// Runs flush rounds until the server is up to date or another round cannot help. `known` is the cached
/// server index if available. Per-path failure reasons are recorded in [`Progress::failed`].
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

        if primary.ignores_case {
            let (scanned, name) = (Arc::clone(&scanned), source.name.clone());
            let server = source.server.clone();
            blocking(move || name_clashes::refuse(&scanned.scan, &name, &server)).await?;
        }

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
                compared
                    .index
                    .unwrap_or_else(|| Arc::clone(&scanned.scan.index).into())
            }
        };

        // Everything from here on is about this server.
        let theirs = index.clone();
        let scanned = blocking(move || scanned.for_server(&theirs)).await;

        failures.leave_out(std::mem::take(&mut postponed), &scanned.scan.index);

        if source.check() == FileCheck::None {
            // With `FileCheck::None`, the server does not report deleted or replaced directories, yet
            // entries inside a missing directory cannot be updated. Mark needed parent directories as
            // drifted so the next round recreates them if the user has undone the change.
            drifted.extend(needed_directories(&scanned.scan.index, &index, &failures));
        }

        progress.first.get_or_insert_with(|| index.clone());
        progress.round_start = Some(index.clone());
        progress.last = None;
        progress.failed.clear();
        progress.more_failed = 0;

        failures.is_last_round = round == MAX_ROUNDS;
        let done = source
            .run_round(primary, &scanned, index, drifted, &mut failures, progress)
            .await?;

        progress.last = Some(done.index.clone());
        progress.failed = done.failed;
        progress.more_failed = done.more_failed;

        let needs_new_file = if source.caller.is_automatic() {
            // Replacing the file would undo edits on the server that an automatic flush was not asked to
            // check for.
            Vec::new()
        } else {
            failures.needing_new_file()
        };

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
            // A base-copy round does not send content for files missing from the base, so do not count it
            // against `MAX_ROUNDS`.
        } else if round == MAX_ROUNDS {
            if progress.failed.is_empty() {
                progress.failed = failure::changing_on_server(&done.drifted);
            }
            if progress.failed.is_empty() {
                let message = "the server's file list does not match what Yonder sent";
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

/// Returns local directories that contain entries the server does not have yet, when the directory or an
/// ancestor has a non-lasting failure that another round can retry. Removals do not need their parent
/// directories recreated.
fn needed_directories(ours: &Index, server: &Index, failures: &Failures) -> BTreeSet<WirePath> {
    if failures.paths.is_empty() {
        return BTreeSet::new();
    }

    let is_open = |path: &str| {
        failures
            .paths
            .get(path)
            .is_some_and(|failed| !failed.is_lasting)
    };
    let changed = ours
        .iter()
        .filter(|(path, entry)| server.get(path) != Some(entry));

    let mut needed = BTreeSet::new();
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
                self.syncs
                    .scan(self.name, self.sync, Reads::Changed)
                    .await?
            }
            Caller::Watcher => select! {
                scanned = self.syncs.scan_automatically(self.name, self.sync) => scanned?,
                () = self.gives_way_early() => return Err(interruption()),
            },
        };

        scanned.ok_or_else(|| self.syncs.root_missing(self.name, self.sync))
    }

    /// Waits until this flush must yield to an exclusive command, or until its watch stops.
    pub async fn gives_way(&self) {
        gives_way(self.caller, self.abandoned, self.lone_commands).await;
    }

    /// Like [`gives_way`](Self::gives_way), used before the flush has started work. An automatic flush
    /// also yields to an explicit command flushing the same copy, because that command flushes everything.
    pub async fn gives_way_early(&self) {
        match self.caller {
            Caller::Command | Caller::Viewer => self.gives_way().await,
            Caller::Watcher => select! {
                () = self.copy.commands.any() => {}
                () = self.gives_way() => {}
            },
        }
    }

    /// Returns the file check level to request from the server. Automatic flushes skip checking files on
    /// disk, leaving server-side edits alone unless they are in the way of a local change.
    fn check(&self) -> FileCheck {
        match self.caller {
            Caller::Command | Caller::Viewer => FileCheck::Changed,
            Caller::Watcher => FileCheck::None,
        }
    }

    /// Plans and sends differences from the server's `index` (plus paths in `drifted`), then compares the
    /// result with the server. `failures` carries failures from earlier rounds and is updated with this
    /// round's failures.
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
        let ignores_case = primary.ignores_case;
        let mut plan = blocking(move || {
            let mut plan = Plan::new(&scan.scan, &server, &drifted, &Now::new(&root));
            if ignores_case {
                plan.keep_shared_files(&server);
            }
            plan
        })
        .await;

        let changes = &self.syncs.turns.of(&self.sync.id).changes;
        let would_delete = plan
            .removals
            .iter()
            .any(|removal| matches!(removal, Removal::Remove(_)));
        if self.caller.is_automatic()
            && self.sync.keeps_remote
            && would_delete
            && !changes.has_settled_removals()
        {
            // The user may be deleting the whole directory, and the server has to keep its files then.
            plan.hold_removals();
            // Causes another flush after the rest from this one, also if nothing else changes.
            changes.add();
        }

        for put in &mut plan.puts {
            put.has_content &= !progress.needs_new_file.contains(&put.path);
            if failures.count > 0 {
                // The server may have refused a file because its version is not the one in its index.
                put.server_content = None;
            }
            if failures.has_copied || progress.base.is_some() {
                put.copied_from = None;
            }
        }

        for removal in &plan.removals {
            // Update `forgotten` for both variants because an earlier round can have recorded a different
            // decision without completing it.
            match removal {
                Removal::Forget(path) => progress.forgotten.insert(path.clone()),
                Removal::Remove(path) => progress.forgotten.remove(path),
            };
        }

        plan.base.clone_from(&progress.base);
        // A program on the server can rewrite a file so often that its blocks are never those of the list.
        plan.sends_whole_files = failures.is_last_round && failures.count > 0;
        // Finished files that wait for the others of their group need space, and a lost connection discards
        // them.
        let has_lacked_space = failures.paths.values().any(|failed| {
            matches!(failed.reason, FailureReason::DiskFull(_)) && !failed.is_lasting
        });
        plan.sends_files_alone = progress.has_reconnected || has_lacked_space;
        let kept = std::mem::take(&mut plan.kept);
        let held = std::mem::take(&mut plan.held);
        let unread = std::mem::take(&mut plan.unread);

        if !self.caller.is_automatic() {
            // Retry changing large files on explicit flushes, because the user can have saved the file once
            // and be waiting for the command to finish.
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
            let forgotten = self.syncs.forget_scanned(self.sync, other_content).await;
            forgotten.map_err(|error| scan_failed(self.name, self.sync, &error))?;
        }

        let skipped = failures
            .skipped
            .iter()
            .map(|path| (path.clone(), Unread::Changing));
        sent.unread.extend(skipped);

        failures.changing.extend(std::mem::take(&mut sent.given_up));
        let is_outdated = sent.is_outdated;

        let scan = Arc::clone(scanned);
        let server = index;
        let (expected, digest, unread) = blocking(move || {
            let Expectation { index, unread } =
                Expectation::new(&scan.scan, &server, &kept, &held, unread, sent);
            let (expected, digest) = match index {
                Some(index) => {
                    let digest = Digest::of(&index);
                    // This expected index is a separate allocation that can hold entries from `server`,
                    // so transfer `server`'s budget reservation to it.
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

        let refused = failures.to_read_again();
        if !refused.is_empty() {
            let forgotten = self.syncs.forget_scanned(self.sync, refused).await;
            forgotten.map_err(|error| scan_failed(self.name, self.sync, &error))?;
        }

        let refused = failures
            .to_postpone()
            .into_iter()
            .filter_map(|failed| {
                let entry = *scanned.scan.index.get(&failed.path)?;
                Some((failed, entry))
            })
            .collect();
        progress.to_postpone = PostponedFiles {
            refused,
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
        let (round, taken) = blocking(move || {
            let round = Round::new(&expected, compared, &mut taken, unread, describe);
            (round, taken)
        })
        .await;
        *failures = taken;

        Ok(Round {
            is_final: round.is_final && !is_outdated,
            is_outdated,
            ..round
        })
    }

    /// Sends everything in `plan`, returning what differed from the plan and any unanswered requests.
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

        // Dropping `block_answers` on error unblocks the reader thread. It cannot travel inside `queue`,
        // because a message already in `queue` when the queue closes stays buffered there. The channel has
        // room for all answers of a group, because the reader thread can still be asking when the first one
        // arrives.
        let (block_answers, awaited) = mpsc::channel(MAX_FINISHED_FILES);

        let sender = Sender::new(
            Arc::clone(self.root),
            ignore_file,
            self.syncs.seen(self.name, self.sync),
            self.key(),
            queue,
            Arc::clone(&primary.last_file),
            Arc::clone(&failures.refused),
            self.syncs.recent_lists.of(&self.sync.id),
            awaited,
        );

        let read = async {
            match blocking(move || sender.send(plan)).await {
                Ok(sent) => Ok(sent),
                Err(Interrupted::RootMissing) => Err(self.syncs.root_missing(self.name, self.sync)),
                // `send` closed the queue and returns the actual error, so pend until `try_join!` cancels
                // this future.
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
                        Next::Answer(Step::ListBlocks, Reply::Blocks(list), answer) => {
                            let memory = answer.last.expect("every last reply has a reservation");
                            let list = list.map(|list| Counted::new(Arc::new(list), memory));
                            // Ignore send errors if the reader thread has already exited.
                            let _ = block_answers.send(list).await;
                        }
                        Next::Answer(step, reply, answer) => {
                            if let Err(error) =
                                self.take_answer(step, reply, answer.last, failures, progress)
                            {
                                return Ok(ControlFlow::Break(Some(error)));
                            }
                        }
                        Next::Refused(error) => return Ok(ControlFlow::Break(Some(error))),
                        Next::End => return Ok(ControlFlow::Break(None)),
                    }
                    Ok::<_, CliError>(ControlFlow::Continue(()))
                };

                let next_step = select! {
                    // Check `gives_way` first so nothing more is sent to the server once we must yield.
                    biased;
                    () = self.gives_way() => {
                        // Drop trailing requests that cannot change visible files, because we only need
                        // answers that could report overwritten edits.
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
                        // Closing the receiver stops the reader thread at the next read or request.
                        outgoing.close();

                        // Drain pending answers so we record any server-side edits we already overwrote.
                        let _ = self.take_answers(answers, failures, progress).await;
                        return Err(error);
                    }
                }
            }

            Ok(answers)
        };

        // Returning on error drops `outgoing` and `block_answers`, stopping the reader thread.
        tokio::try_join!(read, send)
    }

    /// Processes remaining pending answers in order and returns the first error. Stops waiting if a request
    /// fails for any reason other than exceeding the answer budget.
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
                        // Do not keep waiting for later answers after a connection error or timeout.
                        return result;
                    }
                }
            }
        }

        result
    }

    /// Processes the server's reply to an outgoing flush request.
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
            } if step != Step::ListBlocks => {
                let restored = overwritten.into_iter().filter(|path| failures.knows(path));
                let restored_before = progress.restored.len();
                progress.restored.extend(restored);

                let has_failed = !failed.is_empty();
                progress.has_changes |= step.changes_files() && !has_failed;
                // Whether other large files take up space until they get into their places.
                let has_others = failures.finished_count > usize::from(step == Step::PlaceFiles);
                match (&failures.receiving, step) {
                    (_, Step::PlaceFiles) => failures.finished_count = 0,
                    (_, Step::Change) | (None, _) => {}
                    (Some(number), _) if has_failed => {
                        failures.refused.store(*number, Ordering::Relaxed);
                    }
                    // The server accepts `EndFile` for a refused file without keeping anything.
                    (Some(number), Step::EndFile)
                        if *number != failures.refused.load(Ordering::Relaxed) =>
                    {
                        failures.finished_count += 1;
                    }
                    _ => {}
                }

                let has_added = failures.add(failed, has_others);
                // Keep the reply's budget reservation only if we retained paths from it.
                if progress.restored.len() > restored_before {
                    progress.memory.extend(memory);
                } else if has_added {
                    failures.memory.extend(memory);
                }

                Ok(())
            }
            // Nobody waits for the blocks any more.
            Reply::Blocks(_) if step == Step::ListBlocks => Ok(()),
            Reply::IndexLost(reason) => Err(index_lost(self.name, &reason)),
            reply => Err(unexpected(&reply)),
        }
    }
}

/// Next event while streaming requests from the reader thread.
pub enum Next {
    Request(Outgoing),
    /// Reply to the oldest unanswered request, together with its preceding multi-part replies.
    Answer(Step, Reply, Answer),
    /// The oldest request's answer exceeded the memory budget. Subsequent answers still arrive.
    Refused(CliError),
    /// The reader thread finished queueing all requests.
    End,
}

/// Waits for the oldest pending answer, the next queued request, or the connection ending. The reader
/// thread can spend minutes reading a large file between requests, so we must notice an error or a
/// dropped connection immediately rather than waiting for the next request.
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

/// In-flight requests for a round that are still waiting for a reply, in send order.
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
            // The server matches `expected` with no drift, so any earlier server-side failures no longer
            // apply.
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

        // Mark the round as final if every unread path is already skipped and every remaining drifted or
        // mismatched path has a lasting failure.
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

        Self {
            failed: on_server.iter().map(describe).chain(unread).collect(),
            more_failed,
            is_final,
            is_outdated: false,
            index,
            drifted,
        }
    }
}

/// Expected server state after a round if no server-side change failed.
struct Expectation {
    /// `None` when the expected index is identical to the scan's index.
    index: Option<Index>,

    /// Covers every path where the expected index might not match the client, via that path itself, an
    /// ancestor directory, or a descendant path, except for the plan's `held` paths. When non-empty, the
    /// server is not up to date even if its index matches `index`.
    unread: Vec<FailedPath>,
}

impl Expectation {
    /// `server` is the server's index before the round. `kept`, `held` and `unread` come from the plan.
    fn new(
        scan: &Scan,
        server: &Index,
        kept: &[WirePath],
        held: &[WirePath],
        mut unread: Vec<(WirePath, Unread)>,
        sent: Sent,
    ) -> Self {
        let after_scan: Vec<_> = sent.unread.iter().map(|(path, _)| path.clone()).collect();
        unread.extend(sent.unread);
        let mut unread = failure::unread(&scan.left_out, unread);
        if unread.is_empty()
            && kept.is_empty()
            && held.is_empty()
            && sent.newer.is_empty()
            && sent.gone.is_empty()
        {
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

        // Ancestor directories of unread paths are kept only because of those children, so we do not need
        // to report them separately.
        let holds_named: HashSet<_> = unread
            .iter()
            .flat_map(|one| {
                let ends = one.path.match_indices('/');
                ends.map(|(end, _)| one.path[..end].to_owned())
            })
            .collect();

        // Every entry preserved from `server`'s index passes through here so it is guaranteed to be
        // covered by `unread`.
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
            // If `server` had a directory here, `plan.removals` already removed it before sending puts.
            let entry = server.get(path);
            take_from_server(path, entry.filter(|entry| **entry != Entry::Directory));
        }
        for path in kept {
            take_from_server(path, server.get(path));
        }
        for path in held {
            match server.get(path) {
                Some(entry) => index.insert(path.clone(), *entry),
                None => index.remove(path),
            };
        }

        Self {
            index: Some(index),
            unread,
        }
    }
}

/// Live view of the client's synced directory during planning.
struct Now {
    opener: RefCell<Opener>,
    /// Cached directory listings keyed by parent path, with `""` for the root.
    listed: RefCell<HashMap<String, HashSet<OsString>>>,
}

impl Now {
    fn new(root: &OpenDirectory) -> Self {
        Self {
            opener: RefCell::new(Opener::new(root.handle())),
            listed: RefCell::default(),
        }
    }

    /// Like [`find`](Client::find), but returns the error if `path` leads nowhere.
    fn look(&self, path: &WirePath) -> io::Result<Option<bool>> {
        let mut opener = self.opener.borrow_mut();
        let is_directory = opener.is_directory(path)?;

        // Some file systems, such as on Windows, resolve a path under a different capitalisation or a
        // short name, so check the parent directory's listing for the exact name.
        let parent = path.parent();
        let parent = parent.as_ref().map_or("", WirePath::as_str);

        let mut listed = self.listed.borrow_mut();
        if !listed.contains_key(parent) {
            let names = opener.names_beside(path)?;
            listed.insert(parent.to_owned(), names.into_iter().collect());
        }

        let has_name = listed[parent].contains(OsStr::new(path.name()));
        Ok(has_name.then_some(is_directory))
    }
}

impl Client for Now {
    fn find(&self, path: &WirePath) -> io::Result<Option<bool>> {
        match self.look(path) {
            Err(error) if is_gone(&error) => Ok(None),
            found => found,
        }
    }
}

/// Recorded server-side failure for one path.
struct Failed {
    /// Insertion order of this failure across the flush.
    number: usize,

    reason: FailureReason,

    /// Whether another round of this flush cannot fix the failure. A blocking entry needs user action,
    /// and disk space only frees up when other files or flushes finish.
    is_lasting: bool,
}

/// Server-side failures and skipped changing files tracked across rounds of a flush.
#[derive(Default)]
struct Failures {
    /// Failures still tracked in this round. Only the first [`MAX_FAILED`] keep the server's error text.
    paths: HashMap<String, Failed>,

    /// Total number of failures inserted across all rounds, used to preserve arrival order.
    count: usize,

    /// Budget reservations for server replies that contributed entries to `paths`.
    memory: Vec<Reserved>,

    /// Large files that changed while being sent. Automatic flushes skip them regardless of their
    /// current content so they are not re-sent in vain indefinitely, whereas a command flush retries them
    /// for a few rounds.
    changing: BTreeSet<WirePath>,

    /// Large files from `changing` that this round would otherwise have sent.
    skipped: BTreeSet<WirePath>,

    /// Client and server indexes for the current round. Any path in neither index does not belong to
    /// this round.
    known: [ServerIndex; 2],

    /// Sequence number of the last large file refused by the server, shared with the reader thread.
    refused: Arc<AtomicU64>,

    /// Sequence number of the large file currently being answered by the server.
    receiving: Option<u64>,

    /// Number of finished files that the server has not put into place yet.
    finished_count: usize,

    is_last_round: bool,

    /// Whether a completed round has already offered server-side copies. Any files still missing
    /// afterwards are sent normally.
    has_copied: bool,
}

impl Failures {
    /// Returns failed paths for subsequent automatic flushes to skip. Error text is stripped because
    /// postponed failures are not tracked in the memory budget.
    fn to_postpone(&self) -> Vec<FailedPathOnServer> {
        let mut all: Vec<_> = self.paths.iter().collect();
        // Automatic flushes send no content for `NeedsNewFile` and no later automatic flush can resolve
        // it, so there is nothing to postpone.
        all.retain(|(_, failed)| failed.reason != FailureReason::NeedsNewFile);
        all.sort_unstable_by_key(|(_, failed)| failed.number);

        all.into_iter()
            .map(|(path, failed)| {
                let mut reason = failed.reason.clone();
                reason.forget_text();
                FailedPathOnServer {
                    path: path.clone().try_into().expect("it was a `WirePath`"),
                    reason,
                }
            })
            .collect()
    }

    /// Seeds failures from postponed files of an earlier flush: `changing` files unconditionally, and
    /// `refused` paths while the client still has the same entry there.
    fn leave_out(&mut self, postponed: PostponedFiles, index: &Index) {
        self.changing.extend(postponed.changing);
        for (failed, entry) in postponed.refused {
            if index.get(&failed.path) == Some(&entry) {
                self.insert(failed, true);
            }
        }
    }

    /// Drops failures that this round will retry or that the local directory has moved past, and removes
    /// puts for the remaining failed paths, their descendants, and skipped changing files from `plan`.
    fn start_round(&mut self, plan: &mut Plan, scan: &Scan, server: ServerIndex) {
        let known = [Arc::clone(&scan.index).into(), server];
        let [before, _] = std::mem::replace(&mut self.known, known);
        self.receiving = None;
        self.finished_count = 0;

        // Retry if the local entry changed since the last round. On the first round `before` is empty
        // (postponed paths were already checked in `leave_out`).
        let is_unchanged = |path: &str| {
            let path: WirePath = path.to_owned().try_into().expect("it was a `WirePath`");
            before.is_empty() || before.get(&path) == scan.index.get(&path)
        };

        self.paths.retain(|path, failed| {
            failed.is_lasting && failed.reason != FailureReason::NeedsNewFile && is_unchanged(path)
        });

        if !self.paths.is_empty() {
            let planned: HashSet<_> = plan
                .puts
                .iter()
                .flat_map(|put| put.path.with_parents())
                .collect();
            self.paths.retain(|path, _| planned.contains(&**path));
        }

        if self.paths.is_empty() {
            self.memory.clear();
        }

        plan.puts.retain(|put| !self.covers(&put.path));

        // Only skip paths that are still large files (`seen.is_some()`), because a directory, symlink or
        // small file can have replaced the changing file.
        self.skipped = plan
            .puts
            .iter()
            .filter(|put| put.seen.is_some() && self.changing.contains(&put.path))
            .map(|put| put.path.clone())
            .collect();

        // Keep a changing file tracked even when the scan left it out as unread, because the scan can
        // have hit the file mid-change so it is absent from `plan.puts`.
        let is_unread = |path: &WirePath| {
            scan.left_out
                .iter()
                .any(|one| one.path == path.as_str() && one.reason.is_unread())
        };

        self.changing
            .retain(|path| self.skipped.contains(path) || is_unread(path));
        plan.puts.retain(|put| !self.skipped.contains(&put.path));
    }

    /// Returns whether every path in `unread` is already in `skipped`, so another round cannot read any
    /// more of them.
    fn has_skipped_all(&self, unread: &[FailedPath]) -> bool {
        let is_skipped = |one: &FailedPath| {
            let path = one.path.clone().try_into();
            path.is_ok_and(|path| self.skipped.contains(&path))
        };
        unread.iter().all(is_skipped)
    }

    /// Returns whether `path` or any ancestor directory of it is already in `paths`.
    fn covers(&self, path: &WirePath) -> bool {
        !self.paths.is_empty()
            && path
                .with_parents()
                .any(|part| self.paths.contains_key(part))
    }

    /// Records newly failed paths from a server reply, returning whether any new failure was added.
    /// `has_others` is whether the server had other finished files that were not in their places yet.
    fn add(&mut self, failed: Vec<FailedPathOnServer>, has_others: bool) -> bool {
        let count_before = self.count;
        for one in failed {
            // Later requests with entries beneath a failed directory report that path again, so ignore
            // paths we do not track or already cover.
            if !self.knows(&one.path) || self.covers(&one.path) {
                continue;
            }

            let is_lasting = match one.reason {
                FailureReason::Blocked(_) | FailureReason::NeedsNewFile => true,
                // The next round puts each file into place before the next one starts, which frees the space
                // of the old version.
                FailureReason::DiskFull(_) => !has_others,
                FailureReason::Failed(_) => false,
            };
            self.insert(one, is_lasting);
        }

        self.count > count_before
    }

    fn insert(&mut self, failed: FailedPathOnServer, is_lasting: bool) {
        let FailedPathOnServer { path, mut reason } = failed;

        // Drop the server's error text once we already have `MAX_FAILED` entries for the report.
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
        self.paths
            .iter()
            .filter(|(_, failed)| failed.reason == FailureReason::NeedsNewFile)
            .map(|(path, _)| path.clone().try_into().expect("it was a `WirePath`"))
            .collect()
    }

    /// Returns up to [`MAX_FAILED`] failed paths in arrival order. `NeedsNewFile` failures come last
    /// because they wait for a command, whereas an automatic flush retries the other failures.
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

    /// Returns the paths that the next round tries again. The server can have refused a file whose content is
    /// not what the scan saw, although its size and modification time are.
    fn to_read_again(&self) -> Vec<WirePath> {
        self.paths
            .iter()
            .filter(|(_, failed)| matches!(failed.reason, FailureReason::Failed(_)))
            .map(|(path, _)| path.clone().try_into().expect("it was a `WirePath`"))
            .collect()
    }

    fn knows(&self, path: &WirePath) -> bool {
        self.known.iter().any(|index| index.contains_key(path))
    }

    /// Returns whether `path` or any ancestor directory has a lasting failure that another round cannot fix.
    fn has_lasting(&self, path: &WirePath) -> bool {
        !self.paths.is_empty()
            && path
                .with_parents()
                .any(|part| self.paths.get(part).is_some_and(|failed| failed.is_lasting))
    }
}
