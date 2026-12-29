//! Flushes, which make the copies on the servers equal to the directory on the client. `yonder flush` asks
//! for them, and the daemon runs them by itself for a sync that it watches.

use std::{
    collections::{BTreeSet, HashSet},
    sync::{Arc, Weak},
    time::Duration,
};

use tokio::{
    select,
    time::{Instant, sleep, timeout_at},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

use super::{Syncs, blocking, not_created, refuse_other_server, scan::scan_failed};
use crate::{
    advice::how_to_start,
    config::ServerName,
    daemon::{
        local::OpenDirectory,
        primary::{CONNECTION_LOST, Primary, ROOT_REPLACED, SERVER_FAILED},
        registry::{Registry, Sync, SyncState},
        servers::{Caller, NOT_USED},
    },
    error::CliError,
    ipc::{
        flush::{CopyChanges, FlushReport, FlushedCopy, FlushedSync, PathList},
        sync::FlushedSyncs,
    },
    protocol::{
        exec::FlushedDirectory,
        message::{RecordState, ServerSync, SyncKey},
    },
    sync::{
        compare::{Absence, compare},
        index::{Entry, Executable, Index},
        name::SyncName,
        path::WirePath,
    },
    transport::escape_controls,
};
use failure::EXECUTABLE_BIT_NOT_SET;
use rounds::{Progress, SentContent, Source};

pub mod failure;
mod outgoing;
mod plan;
pub mod postponed;
mod rounds;
#[cfg(test)]
mod tests;
mod unfinished;

/// The code of the error for an automatic flush that gave way to a command. Nobody gets to see it.
pub const INTERRUPTED: &str = "flush-interrupted";

/// How long an automatic flush can wait for the last answers when it gives way to a command.
pub const INTERRUPTION_LIMIT: Duration = Duration::from_secs(60);

/// How often a flush connects again when nothing changes on the server in between.
const MAX_RECONNECTIONS: usize = 2;

/// What a flush did, what it sent, and where every file is now.
type CopyResult = (FlushedCopy, SentContent, Result<Flushed, CliError>);

/// Where a sync has every file now.
pub struct Flushed {
    /// `None` after an automatic flush, which does not look at the files there, and on a server that hides its
    /// boot ID.
    pub directory: Option<FlushedDirectory>,
    /// The connection over which the flush has ended.
    pub primary: Weak<Primary>,
}

impl Syncs {
    /// Flushes syncs to several servers at the same time. A server that is not up to date afterwards has
    /// an error in the report. After `time_limit`, the flush goes on without the caller, until a command needs
    /// the sync alone.
    pub(super) async fn flush(
        self: &Arc<Self>,
        syncs: FlushedSyncs,
        servers: BTreeSet<ServerName>,
        time_limit: Option<Duration>,
    ) -> Result<FlushReport, CliError> {
        let deadline = time_limit.map(|limit| (Instant::now() + limit, limit));
        let (selected, skipped) = self.select(syncs, &servers).await?;

        let mut running = Vec::new();
        for (key, sync) in selected {
            let on_servers: Vec<_> = sync
                .servers
                .iter()
                .filter(|server| servers.is_empty() || servers.contains(server))
                .map(|server| (server.clone(), self.start_flush(&key, server)))
                .collect();
            running.push((key.name, sync, on_servers));
        }

        let mut flushed = Vec::new();
        for (name, sync, on_servers) in running {
            let mut copies = Vec::new();
            for (server, flush) in on_servers {
                let done = match deadline {
                    None => Ok(flush.await),
                    Some((deadline, limit)) => timeout_at(deadline, flush).await.map_err(|_| limit),
                };
                copies.push(match done {
                    Ok((done, ..)) => done,
                    Err(limit) => failed(server.clone(), timed_out(&name, &server, limit)),
                });
            }
            flushed.push(FlushedSync {
                name,
                id: sync.id,
                directory: sync.directory.display_path(),
                servers: copies,
            });
        }
        Ok(FlushReport {
            syncs: flushed,
            skipped,
        })
    }

    /// Starts a flush for a command. It goes on after the result is dropped, and then gives way to a command
    /// that needs the sync alone.
    pub(super) fn start_flush(
        self: &Arc<Self>,
        key: &SyncKey,
        server: &ServerName,
    ) -> impl Future<Output = CopyResult> + use<> {
        let abandoned = CancellationToken::new();
        let caller_waits = abandoned.clone().drop_guard();
        let flush = tokio::spawn({
            let (syncs, key, server) = (Arc::clone(self), key.clone(), server.clone());
            async move {
                let flush = syncs.flush_copy(&key, &server, Caller::Command, &abandoned);
                flush.await
            }
        });
        async move {
            let _caller_waits = caller_waits;
            flush.await.expect("a flush does not panic")
        }
    }

    /// Forgets the restored paths in a report that a command has. Without this, the next flush names them
    /// again.
    pub async fn confirm(&self, report: &FlushReport) {
        for sync in &report.syncs {
            for shown in &sync.servers {
                let Some(CopyChanges { restored, .. }) = &shown.changes else {
                    continue;
                };
                if restored.count == 0 {
                    continue;
                }
                let (id, server, restored) =
                    (sync.id.clone(), shown.server.clone(), restored.clone());
                let forget = self.change(move |content| {
                    let sync = content.syncs.values_mut().find(|sync| sync.id == id);
                    if let Some(unseen) = sync.and_then(|sync| sync.unseen.get_mut(&server)) {
                        unseen.remove(&restored);
                    }
                });
                // After an error, the next flush only names them again.
                let _ = forget.await;
            }
        }
    }

    /// Returns the syncs to flush, and those that a flush of all leaves out.
    async fn select(
        &self,
        wanted: FlushedSyncs,
        servers: &BTreeSet<ServerName>,
    ) -> Result<(Vec<(SyncKey, Sync)>, Vec<SyncName>), CliError> {
        let goes_without_ignore_file = matches!(wanted, FlushedSyncs::WithoutIgnoreFile(_));
        let mut keys = Vec::new();
        match wanted {
            FlushedSyncs::WithoutIgnoreFile(name) => keys.push(self.find(&name).await?),
            FlushedSyncs::Named(names) => {
                for name in names {
                    keys.push(self.find(&name).await?);
                }
            }
            FlushedSyncs::Around(directory) => {
                let known = self.registry.lock().await.syncs().clone();
                let shown = escape_controls(&directory.display().to_string());
                let found = blocking(move || {
                    let mut known = known.into_iter();
                    known.find(|(_, sync)| sync.directory.holds(&directory))
                });
                let (name, sync) = found.await.ok_or_else(|| {
                    CliError::new(
                        "sync-not-found",
                        3,
                        format!("no sync has the current directory `{shown}`"),
                        "Name a sync, or change to its directory first. `yonder sync list` shows both."
                            .to_owned(),
                    )
                })?;
                keys.push(sync.key(&name));
            }
            FlushedSyncs::All => {
                self.check_configured(servers).await?;
                let known = self.registry.lock().await.syncs().clone();
                let (started, others): (Vec<_>, Vec<_>) = known
                    .into_iter()
                    .filter(|(_, sync)| servers.is_empty() || !servers.is_disjoint(&sync.servers))
                    .partition(|(_, sync)| sync.state.is_started());
                let started = started
                    .into_iter()
                    .map(|(name, sync)| (sync.key(&name), sync));
                let others = others.into_iter().map(|(name, _)| name);
                return Ok((started.collect(), others.collect()));
            }
        }
        self.check_configured(servers).await?;
        let mut selected = Vec::new();
        for key in keys {
            let sync = self.sync(&key).await?;
            for server in servers {
                refuse_other_server(&key.name, &sync, server)?;
            }
            if goes_without_ignore_file {
                // The choice would otherwise have an effect when the sync starts again.
                if sync.state == SyncState::Stopped {
                    return Err(stopped(&key.name));
                }
                self.accept_missing_ignore_file(&key, &sync).await?;
            }
            selected.push((key, sync));
        }
        Ok((selected, Vec::new()))
    }

    async fn check_configured(&self, servers: &BTreeSet<ServerName>) -> Result<(), CliError> {
        let config = self.config().await?;
        for server in servers {
            config.server(server)?;
        }
        Ok(())
    }

    /// Opens the directory of a sync, and says whether there is a `.yonderignore`. This also notes the file,
    /// because it can be gone before a server answers and the flush scans.
    async fn open_root(
        &self,
        name: &SyncName,
        sync: &Sync,
    ) -> Result<(OpenDirectory, bool), CliError> {
        let (turns, seen) = (self.turns.of(&sync.id), self.seen(name, sync));
        let directory = sync.directory.clone();
        let opened = blocking(move || {
            let Some(root) = turns.open_root(&directory)? else {
                return Ok(None);
            };
            let is_there = seen.look(&root)?;
            Ok(Some((root, is_there)))
        });
        let opened = opened
            .await
            .map_err(|error| scan_failed(name, sync, &error))?;
        opened.ok_or_else(|| self.root_missing(name, sync))
    }

    /// Notes that the user wants to have the files copied that a missing `.yonderignore` left out.
    pub(super) async fn accept_missing_ignore_file(
        &self,
        key: &SyncKey,
        sync: &Sync,
    ) -> Result<(), CliError> {
        let (_, is_there) = self.open_root(&key.name, sync).await?;
        if is_there {
            return Err(CliError::new(
                "ignore-file-exists",
                2,
                format!(
                    "`.yonderignore` is there in `{}`, so `--without-ignore-file` has nothing to do",
                    sync.directory
                ),
                format!(
                    "Run `yonder flush {}`, which leaves out what the file says. If nobody needs the file \
                     any more, delete it before you use the option.",
                    key.name
                ),
            ));
        }
        let accepted = key.clone();
        let accept = self.change(move |content| {
            if let Some(sync) = content.sync_mut(&accepted) {
                sync.has_seen_ignore_file = false;
            }
        });
        accept.await?;
        // The command can leave out a server or fail, and nothing else wakes the automatic flushes.
        self.turns.of(&key.id).changes.add();
        Ok(())
    }

    /// Flushes one sync to one server after the flushes before. An automatic flush does not look at the
    /// files on the server, and ends early when a command needs the sync. The second value has what was sent.
    /// The third one is where every file is now.
    ///
    /// `abandoned` is cancelled when the command that waited for the flush or the watch that caused it has gone.
    pub(super) async fn flush_copy(
        &self,
        key: &SyncKey,
        server: &ServerName,
        caller: Caller,
        abandoned: &CancellationToken,
    ) -> CopyResult {
        let name = &key.name;
        let turns = self.turns.of(&key.id);
        let server_copy = turns.copy(server);
        let _flushing = server_copy.start_flush();
        let _claim = (caller == Caller::Command).then(|| server_copy.commands.claim());
        let end = self.commands.add(&key.id);
        let _turn = turns.shared().await;
        let mut known = server_copy.known.lock().await;

        let started = Instant::now();
        let mut progress = Progress::default();
        if caller.is_automatic() {
            progress.postponed = server_copy.postponed.lock().unwrap().files();
        }
        let has_tried_all = progress.postponed.is_empty();
        let flush = async {
            // Another command can have changed it while this one waited.
            let sync = self.sync(key).await?;
            // The user can have started the sync again already, and edited files in between.
            if sync.state == SyncState::Stopped || end.is_stopped() {
                return Err(stopped(name));
            }
            let (root, _) = self.open_root(name, &sync).await?;
            let root = Arc::new(root);
            progress.base = sync.base_on(server).cloned();
            let source = Source {
                syncs: self,
                name,
                server,
                sync: &sync,
                root: &root,
                caller,
                copy: &server_copy,
                lone_commands: &turns.lone_commands,
                abandoned,
            };
            if caller == Caller::Command {
                self.servers.wait_after_watcher(server).await;
            }
            let mut reconnections = 0;
            loop {
                let primary = select! {
                    primary = self.primary(server, caller) => primary?,
                    () = source.gives_way() => return Err(interruption()),
                };
                let index = known.take().and_then(|known| known.from(&primary));
                let change_count = progress.change_count;
                let result = {
                    // It comes after the turns of the sync, and nothing that has a place waits for a turn.
                    let place = select! {
                        place = primary.place_for_flush(caller.is_automatic()) => place,
                        () = source.gives_way_early() => return Err(interruption()),
                    };
                    match place {
                        Ok(_place) => rounds::run(&source, &primary, index, &mut progress).await,
                        Err(error) => Err(error),
                    }
                };
                if let Some(index) = &progress.last {
                    let index = index.clone();
                    let is_watched = sync.state == SyncState::Started;
                    self.turns
                        .keep(&server_copy, &mut known, &primary, index, is_watched);
                }
                let error = match result {
                    Ok(()) => {
                        let root = Arc::clone(&root);
                        // Otherwise the directory that is there now has something else.
                        if !blocking(move || root.is_in_place()).await {
                            turns.changes.report_missing_root();
                            return Err(self.root_missing(name, &sync));
                        }
                        // Programs can run from now on. If they have made something from a file, a later version
                        // of that file must not come with the old time of the base.
                        if progress.failed.is_empty() && sync.base_on(server).is_some() {
                            self.finish_base(key, server).await?;
                        }
                        return Ok(primary);
                    }
                    Err(error) => error,
                };
                if progress.change_count > change_count {
                    reconnections = 0;
                }
                if error.code == SERVER_FAILED {
                    return Err(self.explain(server, &source, error).await);
                }
                if ![CONNECTION_LOST, ROOT_REPLACED].contains(&&*error.code)
                    || reconnections == MAX_RECONNECTIONS
                {
                    return Err(error);
                }
                info!(
                    "connecting to {server} again to flush {name}: {}",
                    error.message
                );
                reconnections += 1;
            }
        };
        let interrupted = async {
            rounds::gives_way(caller, abandoned, &turns.lone_commands).await;
            sleep(INTERRUPTION_LIMIT).await;
        };
        let result = select! {
            result = flush => result,
            () = interrupted => Err(interruption()),
        };

        let to_postpone = std::mem::take(&mut progress.to_postpone);
        if result.is_ok() || !to_postpone.is_empty() {
            let mut postponed = server_copy.postponed.lock().unwrap();
            postponed.update(to_postpone, has_tried_all);
        }
        let flushed = result.and_then(|primary| {
            let error = failure::error(name, server, &progress.failed, progress.more_failed);
            // Another automatic flush could not do more until something changes.
            if error
                .as_ref()
                .is_none_or(|error| error.code == EXECUTABLE_BIT_NOT_SET)
            {
                server_copy.has_copied(progress.scanned_changes, &primary);
            }
            if let Some(error) = error {
                return Err(error);
            }
            let boot_id = primary.boot_id.clone();
            let directory = boot_id.zip(progress.directory);
            Ok(Flushed {
                directory: directory.map(|(boot_id, id)| FlushedDirectory { boot_id, id }),
                primary: Arc::downgrade(&primary),
            })
        });
        let error = flushed.as_ref().err().cloned();
        if error.is_none() && caller == Caller::Command {
            server_copy.automatic.lock().unwrap().forget_failure();
        }
        // The server has every file then. Another automatic flush could not do more until something changes, so
        // only a command says it.
        let error = error.or_else(|| {
            let problem = progress.executable_problem.as_ref();
            failure::executable_bits(name, server, problem.filter(|_| !caller.is_automatic()))
        });
        match &error {
            // A build can cause many of these, and each one would take space in the log.
            None if caller.is_automatic() && progress.change_count == 0 => {
                debug!("nothing of {name} was new for {server}");
            }
            None => info!("flushed {name} to {server} in {:?}", started.elapsed()),
            Some(error) if [INTERRUPTED, NOT_USED].contains(&&*error.code) => {}
            Some(error) => info!("could not flush {name} to {server}: {}", error.message),
        }
        let copy = FlushedCopy {
            server: server.clone(),
            up_to_date: error.is_none(),
            changes: None,
            left_out: Vec::new(),
            failed: Vec::new(),
            error,
        };
        let sent = std::mem::take(&mut progress.sent);
        let (registry, key) = (Arc::clone(&self.registry), key.clone());
        let copy = blocking(move || finish(copy, progress, &key, &registry)).await;
        (copy, sent, flushed)
    }

    /// Notes that a flush to a server has succeeded, so that it takes nothing from the base any more.
    async fn finish_base(&self, key: &SyncKey, server: &ServerName) -> Result<(), CliError> {
        let (key, server) = (key.clone(), server.clone());
        let finish = self.change(move |content| {
            let Some(sync) = content.sync_mut(&key) else {
                return;
            };
            if let Some(base) = &mut sync.base {
                base.servers.remove(&server);
            }
            sync.base.take_if(|base| base.servers.is_empty());
        });
        finish.await
    }

    /// Finds out whether a server failed because it does not have the sync any more.
    async fn explain(&self, server: &ServerName, source: &Source<'_>, error: CliError) -> CliError {
        let primary = self.primary(server, source.caller).await;
        let Ok(primary) = primary else {
            return error;
        };
        let created = ServerSync {
            key: source.key(),
            state: RecordState::Created,
        };
        match primary.list_syncs().await {
            Ok(syncs) if !syncs.contains(&created) => not_created(source.name, source.sync, server),
            _ => error,
        }
    }
}

/// Adds what the flush did to the result.
fn finish(
    copy: FlushedCopy,
    mut progress: Progress,
    key: &SyncKey,
    registry: &tokio::sync::Mutex<Registry>,
) -> FlushedCopy {
    let empty = Arc::default();
    let index = progress.last.as_ref().or(progress.first.as_ref());
    let index = index.unwrap_or(&empty);
    let failed = progress.failed.iter().map(|one| one.path.as_str());
    let failed: HashSet<_> = failed.collect();
    let sent_again = progress.sent_again.iter();
    let sent_again = sent_again.filter(|path| {
        !progress.failed_again.contains(path)
            && !path.with_parents().any(|part| failed.contains(part))
    });
    let restored: BTreeSet<_> = progress
        .restored
        .iter()
        .chain(sent_again)
        .cloned()
        .collect();
    let restored = texts(restored, index);
    let restored = registry
        .blocking_lock()
        .add_unseen(key, &copy.server, restored);
    let changes = progress.first.as_ref().zip(progress.last.as_ref());
    let left_out = progress.left_out.iter();
    progress.failed.truncate(failure::MAX_FAILED);
    FlushedCopy {
        changes: changes
            .map(|(first, last)| changes_between(first, last, &progress.forgotten, restored)),
        left_out: left_out
            .filter(|one| !one.reason.is_unread())
            .cloned()
            .collect(),
        failed: progress.failed,
        ..copy
    }
}

/// Works out what a flush did from the server's index before and after it.
fn changes_between(
    first: &Index,
    last: &Index,
    forgotten: &BTreeSet<WirePath>,
    restored: PathList,
) -> CopyChanges {
    let mut differences = compare(last, first, |path, _| {
        if forgotten.contains(path) {
            Absence::LeftOut
        } else {
            Absence::Gone
        }
    });
    // The server has made a file without the bit when nobody knew it. If someone has set it meanwhile, the path
    // is in `restored`.
    differences.change.retain(|path| {
        !first[path].looks_like(&last[path]) || last[path].executable() == Executable::Yes
    });
    CopyChanges {
        copied: texts(differences.create, last).into(),
        changed: texts(differences.change, last).into(),
        removed: texts(differences.remove, first).into(),
        restored,
        kept: texts(differences.forget, first).into(),
    }
}

/// Writes paths for the user. Those of directories in the index end with `/`.
pub(super) fn texts(paths: impl IntoIterator<Item = WirePath>, index: &Index) -> Vec<String> {
    let texts = paths.into_iter().map(|path| match index.get(&path) {
        Some(Entry::Directory) => format!("{}/", path.as_str()),
        _ => path.as_str().to_owned(),
    });
    texts.collect()
}

fn failed(server: ServerName, error: CliError) -> FlushedCopy {
    FlushedCopy {
        server,
        up_to_date: false,
        changes: None,
        left_out: Vec::new(),
        failed: Vec::new(),
        error: Some(error),
    }
}

pub(super) fn interruption() -> CliError {
    let message = "a command needed the sync".to_owned();
    CliError::unexpected(INTERRUPTED, message)
}

pub(super) fn stopped(name: &SyncName) -> CliError {
    CliError::new(
        "sync-stopped",
        6,
        format!("`{name}` is stopped, so nothing was copied"),
        format!("{} Run the command again after that.", how_to_start(name)),
    )
}

fn timed_out(name: &SyncName, server: &ServerName, limit: Duration) -> CliError {
    CliError::new(
        "flush-timed-out",
        5,
        format!(
            "the flush of `{name}` to {server} has not finished within {} seconds. It goes on in the \
             background",
            limit.as_secs()
        ),
        "Run the same command again to wait for it. The result then also has the files that this flush \
         restores. `yonder sync list` shows `flushing` until it ends. If it never does, `yonder daemon \
         restart` ends it, and everything else that the daemon does."
            .to_owned(),
    )
}
