//! `yonder flush`, which makes the copies on the servers equal to the directory on the client.

use std::{
    collections::{BTreeSet, HashSet},
    sync::Arc,
    time::Duration,
};

use tokio::time::{Instant, timeout_at};
use tracing::info;

use super::{
    Syncs, blocking, not_created, refuse_other_server, refuse_while_deleting, turns::ServerCopy,
};
use crate::{
    config::{Config, ServerName},
    daemon::{
        primary::{CONNECTION_LOST, ROOT_REPLACED, SERVER_FAILED},
        registry::{Sync, SyncState},
    },
    error::CliError,
    ipc::{
        flush::{CopyChanges, FlushReport, FlushedCopy, FlushedSync, PathList},
        sync::FlushedSyncs,
    },
    protocol::message::{RecordState, ServerSync},
    sync::{
        compare::{Absence, compare},
        index::{Entry, Index},
        name::SyncName,
        path::WirePath,
    },
};
use rounds::{Progress, Source};

mod failure;
mod outgoing;
mod plan;
mod rounds;
#[cfg(test)]
mod tests;
mod unfinished;

/// How often a flush connects again when nothing changes on the server in between.
const MAX_RECONNECTIONS: usize = 2;

impl Syncs {
    /// Flushes syncs to several servers at the same time. A server that is not up to date afterwards has
    /// an error in the report. After `time_limit`, the flush goes on without the caller.
    pub(super) async fn flush(
        self: &Arc<Self>,
        syncs: FlushedSyncs,
        servers: BTreeSet<ServerName>,
        time_limit: Option<Duration>,
    ) -> Result<FlushReport, CliError> {
        let deadline = time_limit.map(|limit| (Instant::now() + limit, limit));
        let (selected, skipped) = self.select(syncs, &servers).await?;

        let mut running = Vec::new();
        for (name, sync) in selected {
            let on_servers: Vec<_> = sync
                .servers
                .iter()
                .filter(|server| servers.is_empty() || servers.contains(server))
                .map(|server| {
                    let (syncs, name) = (Arc::clone(self), name.clone());
                    let flush = {
                        let server = server.clone();
                        async move { syncs.flush_copy(&name, &server).await }
                    };
                    (server.clone(), tokio::spawn(flush))
                })
                .collect();
            running.push((name, sync, on_servers));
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
                    Ok(done) => done.expect("a flush does not panic"),
                    Err(limit) => failed(server.clone(), timed_out(&name, &server, limit)),
                });
            }
            flushed.push(FlushedSync {
                name,
                directory: sync.directory.display_path(),
                servers: copies,
            });
        }
        Ok(FlushReport {
            syncs: flushed,
            skipped,
        })
    }

    /// Forgets the restored paths in a report that a command has. Without this, the next flush names them
    /// again.
    pub fn confirm(&self, report: &FlushReport) {
        for sync in &report.syncs {
            for shown in &sync.servers {
                if let Some(changes) = &shown.changes {
                    let copy = self.turns.of(&sync.name).copy(&shown.server);
                    copy.unseen.lock().unwrap().remove(&changes.restored);
                }
            }
        }
    }

    /// Returns the syncs to flush, and those that a flush of all leaves out.
    async fn select(
        &self,
        wanted: FlushedSyncs,
        servers: &BTreeSet<ServerName>,
    ) -> Result<(Vec<(SyncName, Sync)>, Vec<SyncName>), CliError> {
        let config = self.config()?;
        for server in servers {
            config.server(server)?;
        }
        let names = match wanted {
            FlushedSyncs::Named(names) => names.into_iter().collect(),
            FlushedSyncs::Around(directory) => {
                let known = self.registry.lock().await.syncs().clone();
                let shown = directory.display().to_string();
                let found = blocking(move || {
                    let mut known = known.into_iter();
                    known.find(|(_, sync)| sync.directory.holds(&directory))
                });
                let (name, _) = found.await.ok_or_else(|| {
                    CliError::new(
                        "sync-not-found",
                        3,
                        format!("no sync has the current directory `{shown}`"),
                        "Name a sync, or change to its directory first. `yonder sync list` shows both."
                            .to_owned(),
                    )
                })?;
                vec![name]
            }
            FlushedSyncs::All => {
                let known = self.registry.lock().await.syncs().clone();
                let (started, others): (Vec<_>, Vec<_>) = known
                    .into_iter()
                    .filter(|(_, sync)| servers.is_empty() || !servers.is_disjoint(&sync.servers))
                    .partition(|(_, sync)| sync.state == SyncState::Started);
                let others = others.into_iter().map(|(name, _)| name);
                return Ok((started, others.collect()));
            }
        };
        let mut selected = Vec::new();
        for name in names {
            let sync = self.sync(&name).await?;
            for server in servers {
                refuse_other_server(&name, &sync, server)?;
            }
            selected.push((name, sync));
        }
        Ok((selected, Vec::new()))
    }

    /// Flushes one sync to one server after the flushes before.
    async fn flush_copy(&self, name: &SyncName, server: &ServerName) -> FlushedCopy {
        let turns = self.turns.of(name);
        let server_copy = turns.copy(server);
        let _flushing = server_copy.start_flush();
        let _turn = turns.shared().await;
        let mut known = server_copy.known.lock().await;

        let started = Instant::now();
        let mut progress = Progress::default();
        let result = async {
            // Another command can have changed both while this one waited.
            let config = self.config()?;
            let sync = self.sync(name).await?;
            refuse_while_deleting(name, &sync)?;
            if sync.state == SyncState::Stopped {
                return Err(stopped(name));
            }
            let source = Source {
                syncs: self,
                name,
                server,
                sync: &sync,
            };
            let mut reconnections = 0;
            loop {
                let primary = self.primary(&config, server).await?;
                // It comes after the turns of the sync, and nothing that has a place waits for a turn.
                let place = primary.place_for_flush().await;
                let index = known.take().and_then(|known| known.from(&primary));
                let change_count = progress.change_count;
                let result = match place {
                    Ok(_place) => rounds::run(&source, &primary, index, &mut progress).await,
                    Err(error) => Err(error),
                };
                if let Some(index) = &progress.last {
                    self.turns
                        .keep(&server_copy, &mut known, &primary, Arc::clone(index));
                }
                let error = match result {
                    Ok(()) => return Ok(()),
                    Err(error) => error,
                };
                if progress.change_count > change_count {
                    reconnections = 0;
                }
                if error.code == SERVER_FAILED {
                    return Err(self.explain(&config, server, &source, error).await);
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
        }
        .await;

        let error = result
            .err()
            .or_else(|| failure::error(name, server, &progress.failed));
        match &error {
            None => info!("flushed {name} to {server} in {:?}", started.elapsed()),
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
        let server_copy = Arc::clone(&server_copy);
        blocking(move || finish(copy, progress, &server_copy)).await
    }

    /// Finds out whether a server failed because it does not have the sync any more.
    async fn explain(
        &self,
        config: &Config,
        server: &ServerName,
        source: &Source<'_>,
        error: CliError,
    ) -> CliError {
        let primary = self.primary(config, server).await;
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
fn finish(copy: FlushedCopy, progress: Progress, server_copy: &ServerCopy) -> FlushedCopy {
    let empty = Arc::default();
    let index = progress.last.as_ref().or(progress.first.as_ref());
    let index = index.unwrap_or(&empty);
    let failed = progress.failed.iter().map(|one| one.path.as_str());
    let failed: HashSet<_> = failed.collect();
    let sent_again = progress.sent_again.iter();
    let sent_again =
        sent_again.filter(|path| !path.with_parents().any(|part| failed.contains(part)));
    let restored: BTreeSet<_> = progress
        .restored
        .iter()
        .chain(sent_again)
        .cloned()
        .collect();
    let restored = {
        let mut unseen = server_copy.unseen.lock().unwrap();
        unseen.add(texts(restored, index));
        unseen.list()
    };
    let changes = progress.first.as_ref().zip(progress.last.as_ref());
    let left_out = progress.left_out.iter();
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
    let differences = compare(last, first, |path, _| {
        if forgotten.contains(path) {
            Absence::LeftOut
        } else {
            Absence::Gone
        }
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

fn stopped(name: &SyncName) -> CliError {
    CliError::new(
        "sync-stopped",
        6,
        format!("`{name}` is stopped, so nothing was copied"),
        format!("Start it with `yonder sync start {name}`, and run the command again."),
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
