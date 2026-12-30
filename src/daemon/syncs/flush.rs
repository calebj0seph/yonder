//! Flushes, which bring each server's copy up to date with the local directory, either for a command or
//! automatically for a watched sync.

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
        registry::{LocalKey, Registry, Sync, SyncState},
        servers::{Caller, NOT_USED},
    },
    error::CliError,
    ipc::{
        flush::{CopyChanges, FlushReport, FlushedCopy, FlushedSync, PathList},
        sync::FlushedSyncs,
    },
    protocol::{
        exec::FlushedDirectory,
        message::{RecordState, ServerSync},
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
mod name_clashes;
mod outgoing;
mod plan;
pub mod postponed;
mod rounds;
#[cfg(test)]
pub mod tests;
mod unfinished;

/// Error code for a flush that yielded to a command or whose watch ended. No caller is waiting to see it.
pub const INTERRUPTED: &str = "flush-interrupted";

/// Maximum time a yielding flush can wait for pending replies, and that `stop` or `start` waits for
/// in-flight server changes.
pub const INTERRUPTION_LIMIT: Duration = Duration::from_secs(60);

/// Maximum number of reconnections a flush makes without applying any changes on the server.
const MAX_RECONNECTIONS: usize = 2;

/// Result of flushing one copy: the report for the caller, what was sent, and the flushed state.
type CopyResult = (FlushedCopy, SentContent, Result<Flushed, CliError>);

/// Server location confirmed to hold the flushed files.
pub struct Flushed {
    /// Directory identity confirmed by the flush, or `None` after an automatic flush (which does not check
    /// files on disk) or when the server hides its boot ID.
    pub directory: Option<FlushedDirectory>,

    /// Primary connection on which the flush finished.
    pub primary: Weak<Primary>,
}

impl Syncs {
    /// Flushes the selected syncs to their servers concurrently, recording an error in the report for any
    /// server not left up to date. After `time_limit`, the flush continues in the background without the
    /// caller until an exclusive command needs the sync.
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
            let flushes: Vec<_> = sync
                .servers
                .keys()
                .filter(|server| servers.is_empty() || servers.contains(server))
                .map(|server| (server.clone(), self.start_flush(&key, server)))
                .collect();
            running.push((key.name, sync, flushes));
        }

        let mut flushed = Vec::new();
        for (name, sync, flushes) in running {
            let mut copies = Vec::new();
            for (server, flush) in flushes {
                let finished = match deadline {
                    None => Ok(flush.await),
                    Some((deadline, limit)) => timeout_at(deadline, flush).await.map_err(|_| limit),
                };
                copies.push(match finished {
                    Ok((copy, ..)) => copy,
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

    /// Starts a command flush in a background task. If the returned future is dropped, the flush continues
    /// until an exclusive command needs the sync.
    pub(super) fn start_flush(
        self: &Arc<Self>,
        key: &LocalKey,
        server: &ServerName,
    ) -> impl Future<Output = CopyResult> + use<> {
        let abandoned = CancellationToken::new();
        let caller_waits = abandoned.clone().drop_guard();

        let flush = tokio::spawn({
            let (syncs, key, server) = (Arc::clone(self), key.clone(), server.clone());
            async move {
                syncs
                    .flush_copy(&key, &server, Caller::Command, &abandoned)
                    .await
            }
        });

        async move {
            let _caller_waits = caller_waits;
            flush.await.expect("a flush does not panic")
        }
    }

    /// Clears the restored paths in `report` from the registry's unseen list once the command has received
    /// them. Otherwise the next flush reports them again.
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
                // If saving fails, the next flush will report the restored paths again.
                let _ = forget.await;
            }
        }
    }

    /// Returns the syncs to flush and the names of stopped syncs skipped by a flush of all syncs.
    async fn select(
        &self,
        wanted: FlushedSyncs,
        servers: &BTreeSet<ServerName>,
    ) -> Result<(Vec<(LocalKey, Sync)>, Vec<SyncName>), CliError> {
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
                    known
                        .into_iter()
                        .find(|(_, sync)| sync.directory.holds(&directory))
                });
                let (name, sync) = found.await.ok_or_else(|| {
                    CliError::new(
                        "sync-not-found",
                        3,
                        format!("the current directory `{shown}` does not belong to any sync"),
                        "Pass a sync name, or change into a synced directory first. Run `yonder \
                         sync list` to see your syncs and their directories."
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
                    .filter(|(_, sync)| {
                        servers.is_empty() || sync.servers.keys().any(|on| servers.contains(on))
                    })
                    .partition(|(_, sync)| sync.state.is_started());

                let selected = started
                    .into_iter()
                    .map(|(name, sync)| (sync.key(&name), sync))
                    .collect();
                let skipped = others.into_iter().map(|(name, _)| name).collect();
                return Ok((selected, skipped));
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
                // Reject stopped syncs before clearing `has_seen_ignore_file`, or `--without-ignore-file`
                // would still take effect when the sync is started later.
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

    /// Opens a sync's local directory and reports whether `.yonderignore` exists there. Records a sighting
    /// in the registry immediately, because `.yonderignore` can be deleted before a server replies and the
    /// flush scans.
    async fn open_root(
        &self,
        name: &SyncName,
        sync: &Sync,
    ) -> Result<(OpenDirectory, bool), CliError> {
        let (turns, seen) = (self.turns.of(&sync.id), self.seen(name, sync));
        let directory = sync.directory.clone();
        let opening = blocking(move || {
            let Some(root) = turns.open_root(&directory)? else {
                return Ok(None);
            };
            let is_there = seen.look(&root)?;
            Ok(Some((root, is_there)))
        });

        let opened = opening
            .await
            .map_err(|error| scan_failed(name, sync, &error))?;
        opened.ok_or_else(|| self.root_missing(name, sync))
    }

    /// Clears `has_seen_ignore_file` so flushes can copy files previously excluded by a now-missing
    /// `.yonderignore`.
    pub(super) async fn accept_missing_ignore_file(
        &self,
        key: &LocalKey,
        sync: &Sync,
    ) -> Result<(), CliError> {
        let (_, is_there) = self.open_root(&key.name, sync).await?;
        if is_there {
            return Err(CliError::new(
                "ignore-file-exists",
                2,
                format!(
                    "`.yonderignore` exists in `{}`, so `--without-ignore-file` does not apply",
                    sync.directory
                ),
                format!(
                    "To flush without what `.yonderignore` lists, run the same command without \
                     `--without-ignore-file`. If `{}` no longer needs `.yonderignore`, delete the file \
                     first.",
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

        // Wake automatic flushes, because this command may target only some servers or fail before flushing.
        self.turns.of(&key.id).changes.add();
        Ok(())
    }

    /// Flushes one sync to one server, waiting for earlier flushes to that copy first. An automatic flush
    /// skips checking files on disk on the server and yields when a command needs the sync.
    ///
    /// `abandoned` is cancelled when the waiting command stops waiting or the watch that started this flush
    /// ends.
    pub(super) async fn flush_copy(
        &self,
        key: &LocalKey,
        server: &ServerName,
        caller: Caller,
        abandoned: &CancellationToken,
    ) -> CopyResult {
        let name = &key.name;
        let turns = self.turns.of(&key.id);
        let server_copy = turns.copy(server);

        let _flushing = server_copy.start_flush();
        let _claim = (caller == Caller::Command).then(|| server_copy.commands.claim());
        let end = self.commands.add(&key.id, server);
        let _turn = turns.shared().await;
        let mut known = server_copy.known.lock().await;

        let started = Instant::now();
        let mut progress = Progress::default();
        if caller.is_automatic() {
            progress.postponed = server_copy.postponed.lock().unwrap().files();
        }
        let has_tried_all = progress.postponed.is_empty();

        let flush = async {
            // Another command may have changed the sync while this flush waited for its turn.
            let sync = self.sync(key).await?;
            refuse_other_server(name, &sync, server)?;

            // Check `end.is_stopped()` too, because the user may have stopped, edited files and restarted
            // the sync while this flush waited.
            if sync.state == SyncState::Stopped || end.is_stopped() {
                return Err(stopped(name));
            }

            let (root, _) = self.open_root(name, &sync).await?;
            let root = Arc::new(root);

            progress.base = sync.base.get(server).cloned();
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
                let change_count_before = progress.change_count;
                let result = {
                    // Lock order: acquire a flush place only after holding the sync's turn, and never wait
                    // for a sync turn while holding a flush place.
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
                        // Confirm the path still leads to the directory we flushed before reporting the copy
                        // as up to date.
                        if !blocking(move || root.is_in_place()).await {
                            turns.changes.report_missing_root();
                            return Err(self.root_missing(name, &sync));
                        }

                        // Programs can run from now on. If they build output from a file, a later flush
                        // must not copy a replacement from the base with the base's older modification time.
                        if progress.failed.is_empty() && sync.base.contains_key(server) {
                            self.finish_base(key, server).await?;
                        }

                        return Ok(primary);
                    }
                    Err(error) => error,
                };

                if progress.change_count > change_count_before {
                    reconnections = 0;
                }

                if error.code == SERVER_FAILED {
                    return Err(self.explain(name, &sync, server, caller, error).await);
                }

                let is_worth_reconnecting =
                    [CONNECTION_LOST, ROOT_REPLACED].contains(&&*error.code);
                if !is_worth_reconnecting || reconnections == MAX_RECONNECTIONS {
                    return Err(error);
                }

                info!(
                    "reconnecting to {server} to flush {name}: {}",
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
            // Record progress even when `EXECUTABLE_BIT_NOT_SET` remains, because another automatic flush
            // cannot do more until something changes.
            if error
                .as_ref()
                .is_none_or(|error| error.code == EXECUTABLE_BIT_NOT_SET)
            {
                server_copy.has_copied(progress.scanned_changes, &primary);
            }

            if let Some(error) = error {
                return Err(error);
            }

            let directory = primary
                .boot_id
                .clone()
                .zip(progress.directory)
                .map(|(boot_id, id)| FlushedDirectory { boot_id, id });
            Ok(Flushed {
                directory,
                primary: Arc::downgrade(&primary),
            })
        });

        let flush_error = flushed.as_ref().err().cloned();
        if flush_error.is_none() && caller == Caller::Command {
            server_copy.automatic.lock().unwrap().forget_failure();
        }

        // Only report unclear executable bits to a command. The server already has every file, and another
        // automatic flush could not do more until something changes.
        let error = flush_error.or_else(|| {
            let problem = progress
                .executable_problem
                .as_ref()
                .filter(|_| !caller.is_automatic());
            failure::executable_bits(name, server, problem)
        });

        match &error {
            // A build can trigger many no-op automatic flushes, which would otherwise fill the log.
            None if caller.is_automatic() && progress.change_count == 0 => {
                debug!("{name} has no new changes for {server}");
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
            connections_error: self.servers.bulk_failure(server),
        };

        let sent = std::mem::take(&mut progress.sent);
        let (registry, key) = (Arc::clone(&self.registry), key.clone());
        let copy = blocking(move || finish(copy, progress, &key, &registry)).await;
        (copy, sent, flushed)
    }

    /// Removes `server` from the sync's base map after a flush succeeds, so later flushes stop copying
    /// files from the base.
    async fn finish_base(&self, key: &LocalKey, server: &ServerName) -> Result<(), CliError> {
        let (key, server) = (key.clone(), server.clone());
        let finish = self.change(move |content| {
            if let Some(sync) = content.sync_mut(&key) {
                sync.base.remove(&server);
            }
        });
        finish.await
    }

    /// Checks whether a server failure happened because the server no longer has the sync, returning
    /// `not_created` if so.
    pub(super) async fn explain(
        &self,
        name: &SyncName,
        sync: &Sync,
        server: &ServerName,
        caller: Caller,
        error: CliError,
    ) -> CliError {
        let Ok(primary) = self.primary(server, caller).await else {
            return error;
        };

        let created = ServerSync {
            key: sync.copy(name, server),
            state: RecordState::Created,
        };
        match primary.list_syncs().await {
            Ok(syncs) if !syncs.contains(&created) => not_created(name, sync, server),
            _ => error,
        }
    }
}

/// Populates `copy` with the flush's changes, left-out paths and failures, and records unseen restorations.
fn finish(
    copy: FlushedCopy,
    mut progress: Progress,
    key: &LocalKey,
    registry: &tokio::sync::Mutex<Registry>,
) -> FlushedCopy {
    let empty = Arc::default();
    let index = progress
        .last
        .as_ref()
        .or(progress.first.as_ref())
        .unwrap_or(&empty);

    let failed_paths: HashSet<_> = progress
        .failed
        .iter()
        .map(|one| one.path.as_str())
        .collect();
    let maybe_restored = progress.sent_again.iter().filter(|path| {
        !progress.failed_again.contains(path)
            && !path.with_parents().any(|part| failed_paths.contains(part))
    });

    let restored_paths: BTreeSet<_> = progress
        .restored
        .iter()
        .chain(maybe_restored)
        .cloned()
        .collect();
    let restored_texts = texts(restored_paths, index);
    let restored = registry
        .blocking_lock()
        .add_unseen(key, &copy.server, restored_texts);

    let changes = progress
        .first
        .as_ref()
        .zip(progress.last.as_ref())
        .map(|(first, last)| changes_between(first, last, &progress.forgotten, restored));
    let left_out = progress
        .left_out
        .iter()
        .filter(|one| !one.reason.is_unread())
        .cloned()
        .collect();
    progress.failed.truncate(failure::MAX_FAILED);

    FlushedCopy {
        changes,
        left_out,
        failed: progress.failed,
        ..copy
    }
}

/// Computes the user-visible changes of a flush from the server's index before and after it.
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

    // A file created with an unspecified executable bit starts non-executable on the server, so recording
    // `Executable::No` does not change it unless someone set the bit on the server (in which case it is in
    // `restored`).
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

/// Formats paths for display, appending `/` to directories present in `index`.
pub(super) fn texts(paths: impl IntoIterator<Item = WirePath>, index: &Index) -> Vec<String> {
    paths
        .into_iter()
        .map(|path| match index.get(&path) {
            Some(Entry::Directory) => format!("{}/", path.as_str()),
            _ => path.as_str().to_owned(),
        })
        .collect()
}

fn failed(server: ServerName, error: CliError) -> FlushedCopy {
    FlushedCopy {
        server,
        up_to_date: false,
        changes: None,
        left_out: Vec::new(),
        failed: Vec::new(),
        error: Some(error),
        connections_error: None,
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
            "the flush of `{name}` to {server} did not finish within {} seconds, and continues in \
             the background",
            limit.as_secs()
        ),
        "Run the same command again to keep waiting, and to copy later changes too. If the flush never \
         finishes, run \
         `yonder daemon restart`, which stops every running flush and every program started by \
         `yonder exec`."
            .to_owned(),
    )
}
