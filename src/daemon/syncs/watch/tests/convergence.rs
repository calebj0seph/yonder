//! Tests that watched syncs reach their servers without a command regardless of prior connection faults or
//! commands, that stopped syncs stay unchanged on servers, and that a server copy is deleted when, and only
//! when, the user deletes the sync itself, removes the server from the sync, or deletes the local directory
//! of a watched sync without `keeps_remote`.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime},
};

use proptest::{array::uniform4, collection::vec, option, prelude::*, sample::select};
use tokio::time::{Instant, sleep, timeout};

use super::{key, name, server};
use crate::{
    config::ServerName,
    daemon::{
        fake::{Condition, Network},
        registry::{Sync, SyncState},
        syncs::{Syncs, watch::schedule},
        watcher::{ChangeKind, Notice, WatchError},
    },
    error::CliError,
    ipc::{
        flush::FlushReport,
        sync::{FlushedSyncs, NewSync, State as Reported, Watching},
    },
    protocol::message::Request,
    sync::{id::Id, ignore::IGNORE_FILE, scan::Reads},
    test_directory::TestDirectory,
    transport::CONNECT_TIME_LIMIT,
};

/// Another host that a server entry in the configuration can temporarily point to.
const SPARE: &str = "spare";

const SYNCS: [&str; 2] = ["one", "two"];
const SERVERS: [&str; 2] = ["buildbox", "devbox"];
const FILES: [&str; 3] = ["a", "b", IGNORED];

/// Name excluded by [`PATTERNS`] only when it is a directory.
const IGNORED: &str = "c";

/// File excluded by [`PATTERNS`].
const SECRET: &str = "secret";

const PATTERNS: &str = "c/\nsecret\n";

const NESTED: &str = "nested/file";

#[derive(Clone, Debug)]
enum Step {
    /// Writes a file, or deletes it.
    Edit(&'static str, &'static str, Option<u8>),

    /// Writes four versions of a file, which have the same old time as if they came from archives, or deletes
    /// the file. Before each, automatic flushes can have the given time, and a scan runs for a command such as
    /// `sync status`.
    Unpack(&'static str, &'static str, [(Option<u8>, Duration); 4]),

    /// Replaces the file [`IGNORED`] with a directory, if it currently exists as a file.
    Replace(&'static str),

    /// Deletes `nested` on a server, then edits a file inside it on the client.
    LoseDirectory(&'static str, &'static str),

    /// Creates a sync, optionally using the other sync as its base (even if that base is stopped, deleted
    /// or missing), with or without `keeps_remote`.
    Create(&'static str, bool, bool, bool),

    /// Starts a sync, optionally changing its `keeps_remote`.
    Start(&'static str, bool, Option<bool>),

    Stop(&'static str),

    /// Writes a file, then stops the sync while an automatic flush is sending it.
    StopFlush(&'static str, u8),

    Delete(&'static str),

    /// Removes one server from a sync while keeping its copy on the other server.
    RemoveServer(&'static str, &'static str),

    /// Deletes a sync's local directory, then recreates both the directory and the sync after the given
    /// delay, the sync with or without `keeps_remote`. The watcher reports the removal of a file inside the
    /// directory, and may also report that of the directory.
    DeleteDirectory(&'static str, bool, Duration, bool),

    /// Temporarily renames a sync's local directory away for the given duration.
    RenameDirectory(&'static str, bool, Duration),

    Flush(&'static str, &'static str),

    /// Flushes with `--without-ignore-file`.
    GoOnWithoutIgnoreFile(&'static str, &'static str),

    /// Flushes repeatedly to one server of a sync.
    FlushOften(&'static str, &'static str),

    /// Starts `sync list` and cancels it if it takes longer than this.
    CancelledList(Duration),

    /// Changes a server's `remote_command` in the configuration and notifies the daemon of server changes.
    ChangeCommand(&'static str),

    /// Runs [`ChangeCommand`](Self::ChangeCommand) while a `status` command is waiting on the other server.
    ChangeDuringStatus(&'static str, &'static str),

    RemoveIgnoreFile(&'static str),
    RestoreIgnoreFile(&'static str),

    /// Replaces the `nested` directory on a server with a file, edits a file inside `nested` on the client,
    /// and reverts that edit while the automatic flush is in flight.
    UndoEdit(&'static str, &'static str),

    /// Deletes a sync's copy on a server either before or during recreating the sync.
    LoseCopy(&'static str, &'static str, bool),

    /// Leaves automatic flushes failing for an hour until the user fixes the cause.
    Mend(&'static str, &'static str, Damage),

    /// Points a server's configuration at [`SPARE`] and back again while a slow `list` command is using it.
    Detour(&'static str, &'static str),

    /// Moves a server's entire data root aside, creates an empty one, and recreates every sync. Does
    /// nothing on Windows, where no server runs.
    ReplaceRoot(&'static str),

    Restart,

    /// Verifies a sync as the first command after a restart.
    VerifyFirst(&'static str),

    Set(&'static str, State),
    Cut(&'static str),
    Delay(&'static str, Duration),
    Wait(Duration),
}

#[derive(Clone, Copy, Debug)]
enum Damage {
    LostCopy,
    /// The server is not in the configuration.
    Unconfigured,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Up,
    Down,
    Hangs,
}

fn step() -> impl Strategy<Value = Step> {
    let sync = || select(&SYNCS[..]);
    let on = || select(&SERVERS[..]);

    let edit = (
        sync(),
        select(&FILES[..]),
        option::weighted(0.8, any::<u8>()),
    );

    let versions = uniform4((
        option::weighted(0.7, any::<u8>()),
        select(vec![Duration::ZERO, Duration::from_secs(3)]),
    ));

    let is_watched = || prop::bool::weighted(0.8);
    let states = vec![State::Up, State::Down, State::Hangs];
    let delay = select(vec![0, 8, 70]).prop_map(Duration::from_secs);
    let absence = || select(vec![0, 3, 600]).prop_map(Duration::from_secs);

    prop_oneof![
        6 => edit.prop_map(|(sync, file, content)| Step::Edit(sync, file, content)),
        4 => (sync(), select(&FILES[..2]), versions)
            .prop_map(|(sync, file, versions)| Step::Unpack(sync, file, versions)),
        2 => sync().prop_map(Step::Replace),
        1 => (sync(), on()).prop_map(|(sync, on)| Step::LoseDirectory(sync, on)),
        2 => (sync(), is_watched(), any::<bool>(), any::<bool>())
            .prop_map(|(sync, watched, has_base, keeps)| Step::Create(sync, watched, has_base, keeps)),
        2 => (sync(), is_watched(), any::<Option<bool>>())
            .prop_map(|(sync, watched, keeps)| Step::Start(sync, watched, keeps)),
        2 => sync().prop_map(Step::Stop),
        2 => (sync(), any::<u8>()).prop_map(|(sync, content)| Step::StopFlush(sync, content)),
        1 => sync().prop_map(Step::Delete),
        2 => (sync(), on()).prop_map(|(sync, on)| Step::RemoveServer(sync, on)),
        3 => (sync(), any::<bool>(), absence(), any::<bool>())
            .prop_map(|(sync, is_reported, time, keeps)| {
                Step::DeleteDirectory(sync, is_reported, time, keeps)
            }),
        1 => (sync(), any::<bool>(), absence())
            .prop_map(|(sync, is_reported, time)| Step::RenameDirectory(sync, is_reported, time)),
        2 => (sync(), on()).prop_map(|(sync, on)| Step::Flush(sync, on)),
        1 => (sync(), on()).prop_map(|(sync, on)| Step::GoOnWithoutIgnoreFile(sync, on)),
        1 => (sync(), on()).prop_map(|(sync, on)| Step::FlushOften(sync, on)),
        2 => select(vec![0, 1, 20_000])
            .prop_map(|time| Step::CancelledList(Duration::from_millis(time))),
        1 => on().prop_map(Step::ChangeCommand),
        1 => (sync(), on()).prop_map(|(sync, on)| Step::ChangeDuringStatus(sync, on)),
        2 => sync().prop_map(Step::RemoveIgnoreFile),
        1 => sync().prop_map(Step::RestoreIgnoreFile),
        1 => (sync(), on()).prop_map(|(sync, on)| Step::UndoEdit(sync, on)),
        1 => (sync(), on(), any::<bool>())
            .prop_map(|(sync, on, is_late)| Step::LoseCopy(sync, on, is_late)),
        1 => (sync(), on(), select(vec![Damage::LostCopy, Damage::Unconfigured]))
            .prop_map(|(sync, on, damage)| Step::Mend(sync, on, damage)),
        1 => (sync(), on()).prop_map(|(sync, on)| Step::Detour(sync, on)),
        1 => on().prop_map(Step::ReplaceRoot),
        1 => Just(Step::Restart),
        1 => sync().prop_map(Step::VerifyFirst),
        3 => (on(), select(states)).prop_map(|(on, state)| Step::Set(on, state)),
        2 => on().prop_map(Step::Cut),
        2 => (on(), delay).prop_map(|(on, delay)| Step::Delay(on, delay)),
        // A flush starts 500 ms after an edit.
        5 => select(vec![1, 500, 501, 600, 3_000, 20_000])
            .prop_map(|time| Step::Wait(Duration::from_millis(time))),
    ]
}

/// Error codes returned by commands that fail locally before trying to reach a server.
const LOCAL_ERRORS: [&str; 5] = [
    "local-root-missing",
    "sync-exists",
    "sync-not-found",
    "sync-stopped",
    "usage",
];

/// The content of each file.
type Files = BTreeMap<String, Vec<u8>>;

struct World {
    network: Network,
    syncs: Arc<Syncs>,

    /// The servers that a command has tried to reach since the daemon started.
    tried: BTreeSet<&'static str>,

    states: BTreeMap<&'static str, State>,

    /// Counter used to give edits and moved directories distinct contents or names.
    change_count: usize,

    /// Syncs whose `.yonderignore` was removed, and whether the user has accepted continuing without it.
    without_patterns: BTreeMap<&'static str, bool>,

    /// Syncs created or flushed without `.yonderignore`, so servers may hold [`SECRET`].
    exposed: BTreeSet<&'static str>,

    /// Server file contents recorded when `stop` returned without warning of unfinished work on that
    /// server.
    stopped: BTreeMap<(&'static str, &'static str), Files>,

    /// Syncs that every server must have, because nothing has deleted a copy since `create` succeeded.
    complete: BTreeSet<&'static str>,

    /// Sync copies whose local directory was deleted while watched, paired with each server that must
    /// delete its copy. Cleared whenever a step rewrites the configuration, since a server may now point
    /// elsewhere.
    deleted: BTreeSet<(Id, &'static str)>,
}

/// Populates a new sync directory with its initial files and `.yonderignore`.
fn fill(root: &Path) {
    fs::create_dir_all(root.join("nested/empty")).unwrap();
    fs::write(root.join("nested/file"), "").unwrap();
    fs::write(root.join(SECRET), "").unwrap();
    fs::write(root.join(IGNORE_FILE), PATTERNS).unwrap();
}

impl World {
    async fn new() -> Self {
        let network = Network::new(&[SERVERS[0], SERVERS[1], SPARE]);
        network.configure(&SERVERS);

        for sync in SYNCS {
            fill(&network.path(sync));
        }

        let mut world = Self {
            syncs: network.syncs(),
            network,
            tried: BTreeSet::new(),
            states: SERVERS.map(|server| (server, State::Up)).into(),
            change_count: 0,
            without_patterns: BTreeMap::new(),
            exposed: BTreeSet::new(),
            stopped: BTreeMap::new(),
            complete: BTreeSet::new(),
            deleted: BTreeSet::new(),
        };

        for (sync, keeps_remote) in SYNCS.into_iter().zip([false, true]) {
            world.create(sync, true, false, keeps_remote).await;
        }

        world
    }

    /// Returns the files in `directory` (including `nested/file`), excluding [`SECRET`].
    fn files(&self, directory: &str) -> Files {
        let root = self.network.path(directory);
        let Ok(entries) = fs::read_dir(&root) else {
            return Files::new();
        };

        entries
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name != SECRET)
            .chain([NESTED.to_owned()])
            .filter(|name| root.join(name).is_file())
            .map(|name| (name.clone(), fs::read(root.join(name)).unwrap()))
            .collect()
    }

    fn copy(&self, sync: &str, on: &str) -> Files {
        self.files(&format!("{on}/{sync}"))
    }

    /// Clears any stopped-state snapshots for `sync`, allowing its server copies to change again.
    fn release(&mut self, sync: &str) {
        self.stopped.retain(|(stopped, _), _| *stopped != sync);
    }

    async fn sync(&self, sync: &str) -> Option<Sync> {
        self.syncs.sync(&key(&self.syncs, sync).await?).await.ok()
    }

    async fn state(&self, sync: &str) -> Option<SyncState> {
        Some(self.sync(sync).await?.state)
    }

    /// Returns the number of automatic flushes of a sync to a server.
    async fn attempts(&self, sync: &str, on: &str) -> u64 {
        let Some(key) = key(&self.syncs, sync).await else {
            return 0;
        };

        let copy = self.syncs.turns.of(&key.id).copy(&server(on));
        let report = copy.automatic.lock().unwrap().report();
        report.map_or(0, |report| report.flush_count)
    }

    /// Records that a command tried to reach `on`, unless `error` indicates a local failure before
    /// connecting.
    fn note_try(&mut self, on: &'static str, error: Option<&CliError>) {
        if error.is_none_or(|error| !LOCAL_ERRORS.contains(&&*error.code)) {
            self.tried.insert(on);
        }
    }

    async fn flush(&mut self, sync: &'static str, on: &'static str) {
        let names = FlushedSyncs::Named([name(sync)].into());
        let flushed = self.syncs.flush(names, [server(on)].into(), None).await;
        self.note_flush(on, &flushed);
    }

    fn note_flush(&mut self, on: &'static str, flushed: &Result<FlushReport, CliError>) {
        let error = match flushed {
            Ok(report) => report.syncs[0].servers[0].error.as_ref(),
            Err(error) => Some(error),
        };
        self.note_try(on, error);
    }

    async fn go_on_without_ignore_file(&mut self, sync: &'static str, on: &'static str) {
        let wanted = FlushedSyncs::WithoutIgnoreFile(name(sync));
        let flushed = self.syncs.flush(wanted, [server(on)].into(), None).await;

        // While `.yonderignore` still exists, `--without-ignore-file` fails locally before reaching a server.
        if flushed.is_ok() {
            self.note_flush(on, &flushed);
            let is_accepted = self
                .without_patterns
                .get_mut(sync)
                .expect("the option needs a missing file");
            *is_accepted = true;
            self.exposed.insert(sync);
        }
    }

    async fn create(
        &mut self,
        sync: &'static str,
        is_watched: bool,
        has_base: bool,
        keeps_remote: bool,
    ) {
        self.release(sync);
        let is_new = self.state(sync).await.is_none();

        if is_new && let Some(is_accepted) = self.without_patterns.get_mut(sync) {
            // A new sync has never had a `.yonderignore`, so it does not require `--without-ignore-file`.
            *is_accepted = true;
            self.exposed.insert(sync);
        }

        let servers: BTreeSet<ServerName> = SERVERS.map(server).into();
        let directory = self.network.path(sync);
        let other = SYNCS.into_iter().find(|other| *other != sync);
        let base = other.filter(|_| has_base).map(name);

        let create = |base| {
            let (directory, servers) = (directory.clone(), servers.clone());
            let syncs = &self.syncs;
            syncs.create(NewSync {
                name: name(sync),
                directory,
                servers,
                is_watched,
                keeps_remote,
                base,
                skipped: None,
            })
        };

        if !is_new && self.servers_of(sync).await != SERVERS {
            // Adding a server does not touch the existing one, so only a second `create` recreates a copy
            // missing from the existing server.
            let _ = create(None).await;
        }

        let servers_before = self.servers_of(sync).await;
        let created = create(base).await;
        if created.is_ok() && (is_new || servers_before == SERVERS) {
            self.complete.insert(sync);
        }

        for on in SERVERS {
            // When adding a new server fails, the command never tried to reach the existing server.
            if is_new || servers_before == SERVERS || !servers_before.contains(&on) {
                self.note_try(on, created.as_ref().err());
            }
        }

        // Running `status` scans the directory so the daemon records that `.yonderignore` exists.
        let _ = self.syncs.status(name(sync)).await;
    }

    /// Returns a closure that removes `directory` on server `on` and reports whether it succeeded. Renaming
    /// first makes the removal atomic, because Windows refuses to remove a directory while the server has a
    /// file open inside it and a partial removal would look like individual file deletions.
    fn lose(&self, on: &str, directory: &str) -> impl FnOnce() -> bool + Send + use<> {
        let theirs = self.network.path(on).join(directory);
        let lost = self.network.path("lost");

        move || {
            let is_lost = fs::rename(theirs, &lost).is_ok();
            // A request that opened the directory before the rename may still be writing files into it.
            while lost.exists() {
                let _ = fs::remove_dir_all(&lost);
            }
            is_lost
        }
    }

    /// Recreates `sync` with its current watch state, if it still exists.
    async fn create_again(&mut self, sync: &'static str) {
        if let Some(ours) = self.sync(sync).await {
            let is_watched = ours.state == SyncState::Started;
            self.create(sync, is_watched, false, ours.keeps_remote)
                .await;
        }
    }

    async fn change_command(&mut self, on: &str) {
        self.deleted.clear();
        self.change_count += 1;
        let command = format!("remote_command = \"yonder-{}\"\n", self.change_count);
        self.lead(on, on, &command).await;

        for name in SERVERS {
            self.tried.insert(name);
            self.syncs.server_changed(&server(name)).await.unwrap();
        }
    }

    /// Rewrites the configuration so server `on` points to `machine` (with `command`), then notifies the
    /// daemon.
    async fn lead(&self, on: &str, machine: &str, command: &str) {
        let servers = SERVERS.map(|name| {
            let (machine, command) = if name == on {
                (machine, command)
            } else {
                (name, "")
            };
            format!(
                "[servers.{name}]\ndestination = \"{machine}\"\nroot = \"/srv/yonder\"\n{command}"
            )
        });

        fs::write(self.network.config_path(), servers.concat()).unwrap();
        self.syncs.server_changed(&server(on)).await.unwrap();
    }

    /// Deletes `sync` as the CLI command does.
    async fn delete(&mut self, sync: &'static str) {
        self.release(sync);
        self.complete.remove(sync);
        self.tried.extend(self.servers_of(sync).await);
        let _ = self.syncs.delete(name(sync), false, true).await;
    }

    async fn remove_server(&mut self, sync: &'static str, on: &'static str) {
        self.release(sync);
        self.complete.remove(sync);

        let other = SERVERS.into_iter().find(|other| *other != on).unwrap();

        if self.servers_of(sync).await == SERVERS {
            self.tried.insert(on);
        }

        let has_other = self.has_copy(sync, other).await;
        let servers = [server(on)].into();
        let _ = self.syncs.delete_on(name(sync), servers, true, true).await;
        assert_eq!(
            self.has_copy(sync, other).await,
            has_other,
            "{sync} on {other}"
        );
    }

    /// Reports that `sync`'s local directory is missing, using either the root-gone error or a nested file
    /// removal (matching Windows and Linux watcher behaviour).
    fn report_missing(&self, sync: &str, is_reported: bool) {
        let watchers = &self.network.watchers;
        if is_reported {
            watchers.report_in(sync, || Notice::Ended(WatchError::RootGone));
        } else {
            watchers.report_change_in(sync, NESTED, ChangeKind::Removed);
        }
    }

    async fn servers_of(&self, sync: &str) -> Vec<&'static str> {
        let Some(ours) = self.sync(sync).await else {
            return Vec::new();
        };

        SERVERS
            .into_iter()
            .filter(|on| ours.servers.contains_key(&server(on)))
            .collect()
    }

    /// Returns the server's JSON record for `sync` on `on`, if it exists.
    fn record(&self, sync: &str, on: &str) -> Option<String> {
        let record = format!("{on}/.yonder/syncs/{sync}.json");
        fs::read_to_string(self.network.path(&record)).ok()
    }

    /// Returns whether server `on` holds this sync's copy rather than an older sync with the same name
    /// (which would cause the server to refuse this one).
    async fn has_copy(&self, sync: &str, on: &str) -> bool {
        let Some(ours) = self.sync(sync).await else {
            return false;
        };

        let (Some(record), Some(copy)) = (self.record(sync, on), ours.servers.get(&server(on)))
        else {
            return false;
        };

        record.contains(copy.as_str()) && self.network.path(on).join(sync).is_dir()
    }

    async fn is_watched(&self, sync: &str) -> bool {
        match self.sync(sync).await {
            Some(sync) if sync.state == SyncState::Started => {
                self.syncs.watching(&sync.id).await == Watching::On
            }
            _ => false,
        }
    }

    async fn delete_directory(
        &mut self,
        sync: &'static str,
        is_reported: bool,
        time: Duration,
        keeps_remote: bool,
    ) {
        let is_watched = self.is_watched(sync).await;
        if !is_watched && self.state(sync).await == Some(SyncState::Started) {
            // The directory was temporarily moved away recently and its watch is not active yet.
            return;
        }

        let ours = self.sync(sync).await;
        let takes_copies = is_watched && !ours.is_some_and(|ours| ours.keeps_remote);
        // No step deletes this file on the client, so no earlier flush can be about to delete it.
        let has_nested = |world: &Self, on| world.copy(sync, on).contains_key(NESTED);
        let mut with_nested = Vec::new();
        for on in SERVERS {
            // The server may still have to delete an older copy.
            if self.has_copy(sync, on).await && has_nested(self, on) {
                with_nested.push(on);
            }
        }

        let root = self.network.path(sync);
        if is_watched && !takes_copies {
            // Deleting a large directory takes longer than an automatic flush waits for a pause.
            let started = Instant::now();
            while started.elapsed() < 2 * schedule::LONGEST_WAIT {
                let _ = fs::remove_file(root.join(NESTED));
                self.report_missing(sync, false);
                sleep(schedule::PAUSE / 2).await;
            }
        }

        // A scan may briefly hold a file open, preventing Windows from removing the directory immediately.
        while root.exists() {
            let _ = fs::remove_dir_all(&root);
        }

        self.report_missing(sync, false);
        if is_reported {
            self.report_missing(sync, true);
        }

        if takes_copies {
            let key = key(&self.syncs, sync).await.unwrap();
            let ours = self.syncs.registered(&key).await.unwrap();
            let copies = SERVERS.into_iter().filter_map(|on| {
                let copy = ours.servers.get(&server(on))?;
                Some((copy.clone(), on))
            });
            self.deleted.extend(copies);
            self.complete.remove(sync);
            self.release(sync);
        }

        sleep(time).await;
        if !takes_copies {
            // `check` verifies that the server copies are still there.
            self.check();
            for on in with_nested {
                assert!(
                    has_nested(self, on),
                    "{on} lost a file of {sync} with its directory"
                );
            }
            self.delete(sync).await;
        }

        fill(&root);
        self.without_patterns.remove(sync);
        self.create(sync, true, false, keeps_remote).await;
    }

    async fn rename_directory(&mut self, sync: &'static str, is_reported: bool, time: Duration) {
        let root = self.network.path(sync);
        let away = self.network.path("away");
        // Windows refuses to rename the directory while a scan has a file open inside it.
        if fs::rename(&root, &away).is_err() {
            return;
        }

        self.report_missing(sync, is_reported);
        sleep(time).await;
        self.check();

        fs::rename(away, root).unwrap();
        // Wait long enough for the watch retry loop to find the directory back in place.
        sleep(schedule::LAST_RETRY).await;
    }

    async fn detour(&mut self, sync: &'static str, on: &'static str) {
        self.tried.insert(on);
        self.deleted.clear();
        let was_complete = self.complete.contains(sync);

        self.lead(on, SPARE, "").await;
        self.create_again(sync).await;
        if !was_complete {
            self.complete.remove(sync);
        }

        sleep(Duration::from_secs(20)).await;
        self.edit_nested(sync);
        sleep(Duration::from_secs(20)).await;

        self.network.set_delay(SPARE, Duration::from_secs(8));
        let list = tokio::spawn({
            let syncs = Arc::clone(&self.syncs);
            async move { syncs.list().await }
        });

        sleep(Duration::from_secs(1)).await;
        self.lead(on, on, "").await;
        let _ = list.await.unwrap();
        self.network.set_delay(SPARE, Duration::ZERO);
    }

    async fn mend(&mut self, sync: &'static str, on: &'static str, damage: Damage) {
        self.network.set_delay(on, Duration::ZERO);
        let config = fs::read_to_string(self.network.config_path()).unwrap();

        match damage {
            Damage::LostCopy => {
                self.release(sync);
                self.complete.remove(sync);
                self.lose(on, sync)();
            }
            Damage::Unconfigured => {
                self.deleted.clear();
                let others: Vec<_> = SERVERS.into_iter().filter(|other| *other != on).collect();
                self.network.configure(&others);
            }
        }

        self.edit_nested(sync);
        sleep(Duration::from_secs(60 * 60)).await;

        match damage {
            Damage::LostCopy => self.create_again(sync).await,
            Damage::Unconfigured => {
                fs::write(self.network.config_path(), config).unwrap();
                self.syncs.server_changed(&server(on)).await.unwrap();
                self.tried.insert(on);
            }
        }

        // Mending should trigger an immediate retry, sooner than the normal `FIRST_RETRY` backoff.
        sleep(schedule::FIRST_RETRY - Duration::from_secs(5)).await;
        if self.states[on] == State::Up {
            self.check_copy(sync, on).await;
        }
    }

    async fn restart(&mut self) {
        for sync in SYNCS {
            // Wait for any in-flight flush to finish before tearing down the watch and old daemon.
            let Some(key) = key(&self.syncs, sync).await else {
                continue;
            };

            let turn = self.syncs.turn(&key.id).await;
            self.syncs.watches.lock().unwrap().remove(&key.id);
            drop(turn);
        }

        let mut deletions = std::mem::take(&mut *self.syncs.deletions.lock().unwrap());
        deletions.shutdown().await;
        // Wait for any background task still writing the registry.
        drop(self.syncs.registry.lock().await);

        self.syncs = self.network.syncs();
        self.syncs.watch_all().await;
        self.tried.clear();
    }

    async fn change_during_status(&mut self, sync: &'static str, on: &str) {
        for other in SERVERS.into_iter().filter(|other| *other != on) {
            self.network.set_delay(other, Duration::from_secs(8));
        }

        let status = tokio::spawn({
            let syncs = Arc::clone(&self.syncs);
            async move { syncs.status(name(sync)).await }
        });

        sleep(Duration::from_secs(1)).await;
        self.change_command(on).await;
        let _ = status.await.unwrap();
        self.edit_nested(sync);
    }

    async fn undo_edit(&mut self, sync: &'static str, on: &'static str) {
        sleep(Duration::from_secs(20)).await;

        let is_quiet = self.state(sync).await == Some(SyncState::Started)
            && self.states[on] == State::Up
            && self.tried.contains(on)
            // A copy on a removed server can be deleted at any moment.
            && self.has_copy(sync, on).await
            && self.copy(sync, on) == self.files(sync);
        let theirs = self.network.path(on).join(sync).join("nested");
        if !is_quiet || !theirs.join("empty").is_dir() {
            return;
        }

        let ours = self.network.path(sync).join(NESTED);
        let content = fs::read(&ours).unwrap();

        fs::remove_dir_all(&theirs).unwrap();
        fs::write(&theirs, "theirs").unwrap();

        self.network.set_delay(on, Duration::from_secs(2));
        self.edit_nested(sync);
        sleep(schedule::PAUSE + Duration::from_secs(1)).await;

        fs::write(&ours, &content).unwrap();
        let watchers = &self.network.watchers;
        watchers.report_change_in(sync, NESTED, ChangeKind::Modified);
        sleep(Duration::from_secs(60)).await;
        assert!(theirs.is_file(), "nothing needed the place of a file");

        // Restore `nested` on the server to match the client.
        self.network.set_delay(on, Duration::ZERO);
        fs::remove_file(&theirs).unwrap();
        fs::create_dir_all(theirs.join("empty")).unwrap();
        fs::write(theirs.join("file"), content).unwrap();
    }

    async fn verify_first(&mut self, sync: &'static str) {
        self.restart().await;

        for on in SERVERS {
            // A copy belonging to an older sync can be deleted at any moment.
            if !self.has_copy(sync, on).await {
                continue;
            }

            let theirs = self.network.path(on).join(sync).join(FILES[0]);
            let before = fs::read(&theirs).ok();
            if fs::write(&theirs, "theirs").is_err() {
                continue;
            }

            self.edit(sync, FILES[0], Some(0));
            let name = name(sync);
            // Verification can fail, for example when a server is down.
            let _ = self.syncs.verify(&name, BTreeSet::new()).await;
            sleep(Duration::from_secs(60)).await;
            assert_eq!(
                fs::read(&theirs).unwrap(),
                b"theirs",
                "a verification copied"
            );

            match before {
                Some(before) => fs::write(&theirs, before).unwrap(),
                None => fs::remove_file(&theirs).unwrap(),
            }
        }
    }

    fn edit_nested(&mut self, sync: &str) {
        self.change_count += 1;
        let path = self.network.path(sync).join(NESTED);
        fs::write(path, self.change_count.to_string()).unwrap();
        let watchers = &self.network.watchers;
        watchers.report_change_in(sync, NESTED, ChangeKind::Modified);
    }

    fn edit(&self, sync: &str, file: &str, content: Option<u8>) {
        let path = self.network.path(sync).join(file);
        let watchers = &self.network.watchers;

        if fs::remove_dir(&path).is_ok() {
            watchers.report_change_in(sync, file, ChangeKind::Removed);
        }

        let kind = match content {
            Some(content) => {
                fs::write(path, [content]).unwrap();
                ChangeKind::Modified
            }
            None if fs::remove_file(path).is_ok() => ChangeKind::Removed,
            None => return,
        };

        watchers.report_change_in(sync, file, kind);
    }

    async fn unpack(&self, sync: &str, file: &str, version: Option<u8>) {
        let Some(ours) = self.sync(sync).await else {
            return;
        };
        let scanned = self.syncs.scan(&name(sync), &ours, Reads::Changed).await;
        if !matches!(scanned, Ok(Some(_))) {
            return;
        }

        let Some(content) = version else {
            return self.edit(sync, file, None);
        };
        let path = self.network.path(sync).join(file);
        let times = [1, 2].map(|second| SystemTime::UNIX_EPOCH + Duration::from_secs(second));
        // Nobody can notice another content with the same size and time.
        let has_time = fs::metadata(&path).is_ok_and(|now| now.modified().unwrap() == times[0]);

        self.edit(sync, file, Some(content));
        let written = fs::File::options().write(true).open(path).unwrap();
        written.set_modified(times[usize::from(has_time)]).unwrap();
    }

    fn replace(&self, sync: &str) {
        let path = self.network.path(sync).join(IGNORED);
        if fs::remove_file(&path).is_ok() {
            fs::create_dir(path).unwrap();
            for kind in [ChangeKind::Removed, ChangeKind::NewDirectory] {
                self.network.watchers.report_change_in(sync, IGNORED, kind);
            }
        }
    }

    async fn lose_directory(&mut self, sync: &str, on: &str) {
        let nested = format!("{sync}/nested");
        let empty = self.network.path(on).join(&nested).join("empty");
        // The initial copy may still be in progress and create `empty` only later.
        let had_empty = empty.exists();

        if !self.lose(on, &nested)() {
            return;
        }

        for ((stopped, server), files) in &mut self.stopped {
            if (*stopped, *server) == (sync, on) {
                files.remove(NESTED);
            }
        }

        self.edit_nested(sync);
        sleep(Duration::from_secs(3)).await;
        let is_restored = had_empty && empty.exists();
        assert!(
            !is_restored,
            "a change of a file restored another directory"
        );
    }

    async fn stop(&mut self, sync: &'static str) {
        self.release(sync);
        let ours = self.sync(sync).await;
        let stopped = self.syncs.stop(&name(sync)).await;

        let (Some(ours), Ok(stopped)) = (ours, stopped) else {
            return;
        };

        for on in SERVERS {
            let Some(copy) = ours.servers.get(&server(on)) else {
                continue;
            };

            // The request to delete an older copy may already be on its way to the server, even if the
            // server has rejoined the sync since.
            let record = self.record(sync, on);
            let has_older = record.is_some_and(|record| !record.contains(copy.as_str()));
            if !has_older && !stopped.unfinished_servers.contains(&server(on)) {
                self.stopped.insert((sync, on), self.copy(sync, on));
            }
        }
    }

    async fn start(&mut self, sync: &'static str, is_watched: bool, keeps_remote: Option<bool>) {
        self.release(sync);
        let servers = self.servers_of(sync).await;
        let started = self
            .syncs
            .start(&name(sync), is_watched, keeps_remote)
            .await;
        if is_watched && started.is_ok() {
            self.tried.extend(servers);
        }
    }

    fn remove_ignore_file(&mut self, sync: &'static str) {
        if fs::remove_file(self.network.path(sync).join(IGNORE_FILE)).is_ok() {
            self.without_patterns.insert(sync, false);
            let watchers = &self.network.watchers;
            watchers.report_change_in(sync, IGNORE_FILE, ChangeKind::Removed);
        }
    }

    fn restore_ignore_file(&mut self, sync: &str) {
        fs::write(self.network.path(sync).join(IGNORE_FILE), PATTERNS).unwrap();
        self.without_patterns.remove(sync);
        let watchers = &self.network.watchers;
        watchers.report_change_in(sync, IGNORE_FILE, ChangeKind::Modified);
    }

    async fn lose_copy(&mut self, sync: &'static str, on: &str, is_late: bool) {
        self.release(sync);
        self.complete.remove(sync);

        let lose = self.lose(on, sync);
        if is_late {
            let is_creation = |request: &Request| matches!(request, Request::CreateSync(_));
            self.network.before(on, is_creation, || {
                lose();
            });
        } else {
            lose();
        }

        self.create_again(sync).await;
        // Clear the hook in case `create_again` failed before sending `CreateSync`.
        self.network.cancel_before(on);
    }

    async fn replace_root(&mut self, on: &str) {
        self.change_count += 1;
        if !cfg!(unix) {
            return;
        }

        let root = self.network.path(on);
        let away = self.network.path(&format!("moved-{}", self.change_count));
        self.complete.clear();
        fs::rename(&root, away).unwrap();
        fs::create_dir(root).unwrap();

        for sync in SYNCS {
            self.release(sync);
            self.create_again(sync).await;
        }
    }

    async fn set_server_state(&mut self, on: &'static str, state: State) {
        self.states.insert(on, state);

        let condition = match state {
            State::Up => Condition::Up,
            State::Down => Condition::Down,
            State::Hangs => Condition::Hangs,
        };
        self.network.set(on, condition);

        if state != State::Up {
            self.network.cut_if_connected(on).await;
        }
    }

    async fn run(&mut self, step: &Step) {
        match *step {
            Step::Edit(sync, file, content) => self.edit(sync, file, content),
            Step::Unpack(sync, file, versions) => {
                for (version, pause) in versions {
                    sleep(pause).await;
                    self.unpack(sync, file, version).await;
                }
            }
            Step::Replace(sync) => self.replace(sync),
            Step::LoseDirectory(sync, on) => self.lose_directory(sync, on).await,
            Step::Create(sync, is_watched, has_base, keeps_remote) => {
                self.create(sync, is_watched, has_base, keeps_remote).await;
            }
            Step::Start(sync, is_watched, keeps_remote) => {
                self.start(sync, is_watched, keeps_remote).await;
            }
            Step::StopFlush(sync, content) => {
                self.edit(sync, FILES[0], Some(content));
                sleep(schedule::PAUSE + Duration::from_millis(100)).await;
                self.stop(sync).await;
            }
            Step::Stop(sync) => self.stop(sync).await,
            Step::Delete(sync) => self.delete(sync).await,
            Step::RemoveServer(sync, on) => self.remove_server(sync, on).await,
            Step::DeleteDirectory(sync, is_reported, time, keeps_remote) => {
                self.delete_directory(sync, is_reported, time, keeps_remote)
                    .await;
            }
            Step::RenameDirectory(sync, is_reported, time) => {
                self.rename_directory(sync, is_reported, time).await;
            }
            Step::Flush(sync, on) => self.flush(sync, on).await,
            Step::GoOnWithoutIgnoreFile(sync, on) => {
                self.go_on_without_ignore_file(sync, on).await;
            }
            Step::FlushOften(sync, on) => self.flush_often(sync, on).await,
            Step::CancelledList(time) => {
                // An automatic login can hold `list` up until the timeout cancels it.
                let _ = timeout(time, self.syncs.list()).await;
            }
            Step::ChangeCommand(on) => self.change_command(on).await,
            Step::ChangeDuringStatus(sync, on) => self.change_during_status(sync, on).await,
            Step::RemoveIgnoreFile(sync) => self.remove_ignore_file(sync),
            Step::RestoreIgnoreFile(sync) => self.restore_ignore_file(sync),
            Step::UndoEdit(sync, on) => self.undo_edit(sync, on).await,
            Step::LoseCopy(sync, on, is_late) => self.lose_copy(sync, on, is_late).await,
            Step::Mend(sync, on, damage) => self.mend(sync, on, damage).await,
            Step::Detour(sync, on) => self.detour(sync, on).await,
            Step::ReplaceRoot(on) => self.replace_root(on).await,
            Step::Restart => self.restart().await,
            Step::VerifyFirst(sync) => {
                self.release(sync);
                self.verify_first(sync).await;
            }
            Step::Set(on, state) => self.set_server_state(on, state).await,
            Step::Cut(on) => self.network.cut_if_connected(on).await,
            Step::Delay(on, time) => self.network.set_delay(on, time),
            Step::Wait(time) => sleep(time).await,
        }
    }

    /// Flushes repeatedly to server `on` and checks that automatic flushes to the other server (if down)
    /// do not retry after every command.
    async fn flush_often(&mut self, sync: &'static str, on: &'static str) {
        let is_started = self.state(sync).await.is_some_and(SyncState::is_started);
        if !is_started || self.states[on] != State::Up {
            return;
        }

        let other = SERVERS.into_iter().find(|other| *other != on).unwrap();
        let before = self.attempts(sync, other).await;
        let started = Instant::now();
        for _ in 0..60 {
            self.flush(sync, on).await;
            sleep(Duration::from_secs(1)).await;
        }

        if self.states[other] == State::Down {
            let count = self.attempts(sync, other).await - before;
            // Allow extra attempts for the initial backoff waits, which are shorter than `LAST_RETRY`.
            let expected = 8 + started.elapsed().as_secs() / schedule::LAST_RETRY.as_secs();
            assert!(count <= expected, "{count} attempts to reach {other}");
        }
    }

    /// Checks the invariants that must hold after every step.
    #[track_caller]
    fn check(&self) {
        for sync in &self.complete {
            for on in SERVERS {
                let copy = self.network.path(on).join(sync);
                assert!(copy.is_dir(), "{on} has lost {sync}");
            }
        }

        for sync in SYNCS {
            if self.exposed.contains(sync) {
                continue;
            }

            for on in SERVERS {
                let secret = self.network.path(on).join(sync).join(SECRET);
                assert!(!secret.exists(), "{sync} copied a secret file to {on}");
            }
        }

        for ((sync, on), before) in &self.stopped {
            let now = self.copy(sync, on);
            assert_eq!(now, *before, "{sync} changed on {on} after `stop`");
        }
    }

    /// Brings all servers up with zero delay and checks that watched syncs and pending deletions converge
    /// without a command.
    async fn check_quiet(&mut self) {
        for on in SERVERS {
            self.network.set(on, Condition::Up);
            self.network.set_delay(on, Duration::ZERO);
        }

        // Allow time for requests already in flight on a slow or hanging connection, plus a retry after an
        // in-progress attempt fails.
        let slow = Duration::from_secs(80) + 2 * CONNECT_TIME_LIMIT;
        sleep(schedule::LAST_RETRY + slow).await;
        self.check();

        for sync in SYNCS {
            for on in &self.tried {
                self.check_copy(sync, on).await;

                if let Some(record) = self.record(sync, on) {
                    let is_owed = self
                        .deleted
                        .iter()
                        .any(|(id, owing)| owing == on && record.contains(id.as_str()));
                    assert!(
                        !is_owed,
                        "{on} still has {sync}, whose directory was deleted"
                    );
                }
            }
        }

        self.check_list().await;
    }

    /// Checks that `sync list` reports missing copies and older copies on servers accurately.
    async fn check_list(&self) {
        let before = SYNCS.map(|sync| SERVERS.map(|on| self.record(sync, on)));
        let reports = self.syncs.list().await.unwrap();

        // Returns the reported state of the copy whose ID appears in `record`. A sync ID can appear twice
        // in `reports.syncs`, for example when one server owes a deletion and another holds an orphan.
        let state_of = |record: &str, on: &str| {
            let copy = reports
                .syncs
                .iter()
                .filter(|report| record.contains(report.id.as_str()))
                .flat_map(|report| &report.servers)
                .find(|copy| copy.server.as_str() == on)?;
            Some(copy.state)
        };

        for (sync, records) in SYNCS.into_iter().zip(before) {
            let ours = self.sync(sync).await;
            for (on, record) in SERVERS.into_iter().zip(records) {
                if let Some(ours) = &ours
                    && !self.has_copy(sync, on).await
                {
                    assert!(!self.complete.contains(sync), "{on} has lost {sync}");
                    let state = state_of(ours.id.as_str(), on);
                    let is_claimed =
                        matches!(state, Some(Reported::Connected | Reported::Flushing));
                    assert!(!is_claimed, "{on} does not have {sync}, which is {state:?}");
                }

                let is_ours = |record: &String| {
                    let copy = ours.as_ref().and_then(|ours| ours.servers.get(&server(on)));
                    copy.is_some_and(|copy| record.contains(copy.as_str()))
                };

                // Calling `list` can itself cause the older copy to be deleted, so check only if it remains.
                if let Some(record) = record.filter(|record| !is_ours(record))
                    && self.record(sync, on).as_ref() == Some(&record)
                {
                    let state = state_of(&record, on);
                    let is_told = matches!(state, Some(Reported::Orphan | Reported::Deleting));
                    assert!(is_told, "an older {sync} on {on} is {state:?}");
                }
            }
        }
    }

    /// Checks that server `on` matches the client for `sync`, when automatic flushes are able to update it.
    async fn check_copy(&self, sync: &str, on: &str) {
        // Automatic flushes pause after `.yonderignore` is removed, until the user restores the file or
        // confirms with `--without-ignore-file`.
        let is_allowed = self.without_patterns.get(sync) != Some(&false);

        // Only `sync create` can make the copy.
        let has_copy = self.has_copy(sync, on).await;

        // A sync with `keeps_remote` can outlast its directory, and must not copy the one that took its place.
        let is_copying = self
            .sync(sync)
            .await
            .is_some_and(|ours| ours.state == SyncState::Started && ours.directory.is_in_place());

        if is_allowed && has_copy && is_copying {
            assert_eq!(self.copy(sync, on), self.files(sync), "{sync} on {on}");
        }
    }
}

/// Builds the proptest configuration, defaulting to 12 cases unless `PROPTEST_CASES` overrides it.
fn config() -> ProptestConfig {
    let mut config = ProptestConfig::default();
    if std::env::var_os("PROPTEST_CASES").is_none() {
        config.cases = 12;
    }
    config
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn watched_syncs_reach_their_servers_without_a_command(steps in vec(step(), 1..25)) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();

        runtime.block_on(async {
            let mut world = World::new().await;
            for step in &steps {
                world.run(step).await;
                world.check();
            }

            world.check_quiet().await;
        });

        drop(runtime);
        TestDirectory::delete_all();
    }
}
