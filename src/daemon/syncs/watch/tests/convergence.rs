//! Tests that every watched sync gets to its servers without a command, whatever happened to the connections
//! and to the commands before, that a sync that was stopped stays as it is, and that a copy goes exactly when
//! the user deletes the directory of a watched sync, or the sync itself.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    sync::Arc,
    time::Duration,
};

use proptest::{collection::vec, option, prelude::*, sample::select};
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
        sync::{FlushedSyncs, State as Reported, Watching},
    },
    protocol::message::Request,
    sync::{id::Id, ignore::IGNORE_FILE},
    test_directory::TestDirectory,
    transport::CONNECT_TIME_LIMIT,
};

/// Another machine, to which the configuration can lead for a while.
const SPARE: &str = "spare";

const SYNCS: [&str; 2] = ["one", "two"];
const SERVERS: [&str; 2] = ["buildbox", "devbox"];
const FILES: [&str; 3] = ["a", "b", IGNORED];

/// A name that a pattern leaves out if it is a directory.
const IGNORED: &str = "c";

/// A file that a pattern leaves out.
const SECRET: &str = "secret";

const PATTERNS: &str = "c/\nsecret\n";

const NESTED: &str = "nested/file";

#[derive(Clone, Debug)]
enum Step {
    /// Writes a file, or deletes it.
    Edit(&'static str, &'static str, Option<u8>),
    /// Puts a directory in the place of the file [`IGNORED`], if there is one.
    Replace(&'static str),
    /// Someone deletes the directory `nested` on a server, and then the user edits a file in it.
    LoseDirectory(&'static str, &'static str),
    /// Creates a sync, which can have the other one as its base. That one can be stopped, deleted or away.
    Create(&'static str, bool, bool),
    Start(&'static str, bool),
    Stop(&'static str),
    /// Writes a file, and stops the sync while an automatic flush sends the file.
    StopFlush(&'static str, u8),
    Delete(&'static str),
    /// Removes a server from a sync, which keeps its copy on the other one.
    RemoveServer(&'static str, &'static str),
    /// Deletes the directory of a sync, and creates both again after this time. A watcher may report the end of
    /// the directory itself, or only that of a file in it.
    DeleteDirectory(&'static str, bool, Duration),
    /// Renames the directory of a sync for this time.
    RenameDirectory(&'static str, bool, Duration),
    Flush(&'static str, &'static str),
    /// Flushes with `--without-ignore-file`.
    GoOnWithoutIgnoreFile(&'static str, &'static str),
    /// Someone uses one server of a sync all the time.
    FlushOften(&'static str, &'static str),
    /// Lists the syncs, and goes away after this time.
    CancelledList(Duration),
    /// The configuration leads to the server with another command, and the user checks the servers.
    ChangeCommand(&'static str),
    /// As [`ChangeCommand`](Self::ChangeCommand), while an older command waits for the other server.
    ChangeDuringStatus(&'static str, &'static str),
    RemoveIgnoreFile(&'static str),
    RestoreIgnoreFile(&'static str),
    /// Someone puts a file in the place of the directory `nested` on a server. The user edits a file in it,
    /// and undoes that during the automatic flush.
    UndoEdit(&'static str, &'static str),
    /// Someone deletes the copy on a server before the user creates it again, or during that.
    LoseCopy(&'static str, &'static str, bool),
    /// Automatic flushes fail for a long time, until the user mends what is wrong.
    Mend(&'static str, &'static str, Damage),
    /// The configuration leads to another machine and back, while a slow command uses that machine.
    Detour(&'static str, &'static str),
    /// The same for the whole data root. It does nothing on Windows, where no server runs.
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
    let is_watched = || prop::bool::weighted(0.8);
    let states = vec![State::Up, State::Down, State::Hangs];
    let delay = select(vec![0, 8, 70]).prop_map(Duration::from_secs);
    let absence = || select(vec![0, 3, 600]).prop_map(Duration::from_secs);
    prop_oneof![
        6 => edit.prop_map(|(sync, file, content)| Step::Edit(sync, file, content)),
        2 => sync().prop_map(Step::Replace),
        1 => (sync(), on()).prop_map(|(sync, on)| Step::LoseDirectory(sync, on)),
        2 => (sync(), is_watched(), any::<bool>())
            .prop_map(|(sync, watched, has_base)| Step::Create(sync, watched, has_base)),
        2 => (sync(), is_watched()).prop_map(|(sync, watched)| Step::Start(sync, watched)),
        2 => sync().prop_map(Step::Stop),
        2 => (sync(), any::<u8>()).prop_map(|(sync, content)| Step::StopFlush(sync, content)),
        1 => sync().prop_map(Step::Delete),
        2 => (sync(), on()).prop_map(|(sync, on)| Step::RemoveServer(sync, on)),
        3 => (sync(), any::<bool>(), absence())
            .prop_map(|(sync, is_reported, time)| Step::DeleteDirectory(sync, is_reported, time)),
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

/// The codes of errors that a command returns before it tries to reach a server.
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
    /// The number of changes that need a content or a name of their own.
    change_count: usize,
    /// The syncs whose `.yonderignore` is gone, and whether the user has accepted that.
    without_patterns: BTreeMap<&'static str, bool>,
    /// The syncs that the user flushed or created without the file, so that servers can have everything.
    exposed: BTreeSet<&'static str>,
    /// What the servers had when `stop` returned without a warning about them.
    stopped: BTreeMap<(&'static str, &'static str), Files>,
    /// The syncs that every server has, because nobody has deleted anything since `create` succeeded.
    complete: BTreeSet<&'static str>,
    /// The syncs that Yonder deleted with their directories, and the servers that have to do the same. Every
    /// step that writes the configuration can change how it leads to each server, after which none has to.
    deleted: BTreeSet<(Id, &'static str)>,
}

/// Fills a new directory of a sync.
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
        for sync in SYNCS {
            world.create(sync, true, false).await;
        }
        world
    }

    /// Returns the files in a directory, except the secret one.
    fn files(&self, directory: &str) -> Files {
        let root = self.network.path(directory);
        let Ok(entries) = fs::read_dir(&root) else {
            return Files::new();
        };
        let names = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap());
        let names = names.filter(|name| name != SECRET);
        names
            .chain([NESTED.to_owned()])
            .filter(|name| root.join(name).is_file())
            .map(|name| (name.clone(), fs::read(root.join(name)).unwrap()))
            .collect()
    }

    fn copy(&self, sync: &str, on: &str) -> Files {
        self.files(&format!("{on}/{sync}"))
    }

    /// Notes that a sync may change on its servers again.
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

    /// Notes that a command has tried to reach a server, unless it failed before that.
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
        // While the file is there, the option fails before it tries a server.
        if flushed.is_ok() {
            self.note_flush(on, &flushed);
            let is_accepted = self.without_patterns.get_mut(sync);
            *is_accepted.expect("the option needs a missing file") = true;
            self.exposed.insert(sync);
        }
    }

    async fn create(&mut self, sync: &'static str, is_watched: bool, has_base: bool) {
        self.release(sync);
        let is_new = self.state(sync).await.is_none();
        if let (Some(is_accepted), true) = (self.without_patterns.get_mut(sync), is_new) {
            // A new sync never had the file.
            *is_accepted = true;
            self.exposed.insert(sync);
        }
        let servers: BTreeSet<ServerName> = SERVERS.map(server).into();
        let directory = self.network.path(sync);
        let mut others = SYNCS.into_iter().filter(|other| *other != sync);
        let base = others.next().filter(|_| has_base).map(name);
        let create = |base| {
            let (directory, servers) = (directory.clone(), servers.clone());
            let syncs = &self.syncs;
            syncs.create(name(sync), directory, servers, is_watched, base, None)
        };
        if !is_new && self.servers_of(sync).await != SERVERS {
            // Adding a server does not touch the other one. Only the next command makes a copy again that is
            // missing there.
            let _ = create(None).await;
        }
        let before = self.servers_of(sync).await;
        let created = create(base).await;
        if created.is_ok() {
            self.complete.insert(sync);
        }
        for on in SERVERS {
            // An addition that has failed has not tried the other server.
            if is_new || before == SERVERS || !before.contains(&on) {
                self.note_try(on, created.as_ref().err());
            }
        }
        // This scans the directory, so the client has seen the patterns.
        let _ = self.syncs.status(name(sync)).await;
    }

    /// Returns what deletes a directory on a server, and says whether it did. Windows refuses that while the
    /// server uses a file in there, and half a deletion would be a change of single files.
    fn lose(&self, on: &str, directory: &str) -> impl FnOnce() -> bool + Send + use<> {
        let (theirs, lost) = (
            self.network.path(on).join(directory),
            self.network.path("lost"),
        );
        move || {
            let is_lost = fs::rename(theirs, &lost).is_ok();
            // A request that has opened the directory before still puts files into it.
            while lost.exists() {
                let _ = fs::remove_dir_all(&lost);
            }
            is_lost
        }
    }

    /// Creates a sync again with the state that it has.
    async fn create_again(&mut self, sync: &'static str) {
        let state = self.state(sync).await;
        if state.is_some() {
            self.create(sync, state == Some(SyncState::Started), false)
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

    /// Makes the configuration lead to a machine for one server, and checks that server.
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

    /// Deletes a sync as the command does.
    async fn delete(&mut self, sync: &'static str) {
        self.release(sync);
        self.complete.remove(sync);
        self.tried.extend(self.servers_of(sync).await);
        let _ = self.syncs.delete(name(sync), false, true).await;
    }

    async fn remove_server(&mut self, sync: &'static str, on: &'static str) {
        self.release(sync);
        self.complete.remove(sync);
        let mut others = SERVERS.into_iter().filter(|other| *other != on);
        let other = others.next().unwrap();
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

    /// Reports that the directory of a sync is not in its place, as Windows or as Linux does.
    fn report_missing(&self, sync: &str, is_reported: bool) {
        let watchers = &self.network.watchers;
        if is_reported {
            watchers.report_in(sync, || Notice::Ended(WatchError::RootGone));
        } else {
            watchers.report_change_in(sync, NESTED, ChangeKind::Removed);
        }
    }

    async fn servers_of(&self, sync: &str) -> Vec<&'static str> {
        let servers = self.sync(sync).await.map(|sync| sync.servers);
        let servers = servers.unwrap_or_default();
        let named = SERVERS
            .into_iter()
            .filter(|on| servers.contains_key(&server(on)));
        named.collect()
    }

    /// Returns the record that a server has of a sync.
    fn record(&self, sync: &str, on: &str) -> Option<String> {
        let record = format!("{on}/.yonder/syncs/{sync}.json");
        fs::read_to_string(self.network.path(&record)).ok()
    }

    /// Whether the copy on a server is that of the sync. The server can still have an older sync with the name,
    /// and then refuses this one.
    async fn has_copy(&self, sync: &str, on: &str) -> bool {
        let Some(ours) = self.sync(sync).await else {
            return false;
        };
        let (record, copy) = (self.record(sync, on), ours.servers.get(&server(on)));
        record.is_some_and(|record| copy.is_some_and(|copy| record.contains(copy.as_str())))
            && self.network.path(on).join(sync).is_dir()
    }

    async fn is_watched(&self, sync: &str) -> bool {
        match self.sync(sync).await {
            Some(sync) if sync.state == SyncState::Started => {
                self.syncs.watching(&sync.id).await == Watching::On
            }
            _ => false,
        }
    }

    async fn delete_directory(&mut self, sync: &'static str, is_reported: bool, time: Duration) {
        let is_watched = self.is_watched(sync).await;
        if !is_watched && self.state(sync).await == Some(SyncState::Started) {
            // The directory was away a moment ago.
            return;
        }
        let root = self.network.path(sync);
        // A scan can use a file for a moment, and Windows keeps its directory until then.
        while root.exists() {
            let _ = fs::remove_dir_all(&root);
        }
        self.report_missing(sync, is_reported);
        if is_watched {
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
        if !is_watched {
            // Every copy is still there, or `check` finds that out.
            self.check();
            self.delete(sync).await;
        }
        fill(&root);
        self.without_patterns.remove(sync);
        self.create(sync, true, false).await;
    }

    async fn rename_directory(&mut self, sync: &'static str, is_reported: bool, time: Duration) {
        let (root, away) = (self.network.path(sync), self.network.path("away"));
        // A scan can use a file in the directory, and Windows refuses this then.
        if fs::rename(&root, &away).is_err() {
            return;
        }
        self.report_missing(sync, is_reported);
        sleep(time).await;
        self.check();
        fs::rename(away, root).unwrap();
        // The next watch finds the directory in its place.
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
                let others = SERVERS.into_iter().filter(|other| *other != on);
                self.network.configure(&others.collect::<Vec<_>>());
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
        // The first retry after a failure would come later.
        sleep(schedule::FIRST_RETRY - Duration::from_secs(5)).await;
        if self.states[on] == State::Up {
            self.check_copy(sync, on).await;
        }
    }

    async fn restart(&mut self) {
        for sync in SYNCS {
            // No flush is left that would keep the old daemon.
            let Some(key) = key(&self.syncs, sync).await else {
                continue;
            };
            let turn = self.syncs.turn(&key.id).await;
            self.syncs.watches.lock().unwrap().remove(&key.id);
            drop(turn);
        }
        let mut deletions = std::mem::take(&mut *self.syncs.deletions.lock().unwrap());
        deletions.shutdown().await;
        // A thread can still write the registry.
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
            // The copy of a server that was removed can go at any moment.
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
        // As the client has it.
        self.network.set_delay(on, Duration::ZERO);
        fs::remove_file(&theirs).unwrap();
        fs::create_dir_all(theirs.join("empty")).unwrap();
        fs::write(theirs.join("file"), content).unwrap();
    }

    async fn verify_first(&mut self, sync: &'static str) {
        self.restart().await;
        for on in SERVERS {
            // The copy of an older sync can go at any moment.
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
            // It can fail, for example because a server is off.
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
        // The first copy can still be under way, and then makes `empty` only later.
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
        // A server that was removed can still delete its copy.
        let servers = self.servers_of(sync).await;
        if let Ok(stopped) = self.syncs.stop(&name(sync)).await {
            for on in servers {
                if !stopped.unfinished_servers.contains(&server(on)) {
                    self.stopped.insert((sync, on), self.copy(sync, on));
                }
            }
        }
    }

    async fn run(&mut self, step: &Step) {
        match *step {
            Step::Edit(sync, file, content) => self.edit(sync, file, content),
            Step::Replace(sync) => self.replace(sync),
            Step::LoseDirectory(sync, on) => self.lose_directory(sync, on).await,
            Step::Create(sync, is_watched, has_base) => {
                self.create(sync, is_watched, has_base).await;
            }
            Step::Start(sync, is_watched) => {
                self.release(sync);
                let servers = self.servers_of(sync).await;
                let started = self.syncs.start(&name(sync), is_watched).await;
                if is_watched && started.is_ok() {
                    self.tried.extend(servers);
                }
            }
            Step::StopFlush(sync, content) => {
                self.edit(sync, FILES[0], Some(content));
                sleep(schedule::PAUSE + Duration::from_millis(100)).await;
                self.stop(sync).await;
            }
            Step::Stop(sync) => self.stop(sync).await,
            Step::Delete(sync) => self.delete(sync).await,
            Step::RemoveServer(sync, on) => self.remove_server(sync, on).await,
            Step::DeleteDirectory(sync, is_reported, time) => {
                self.delete_directory(sync, is_reported, time).await;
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
                // An automatic login can hold it up until it goes away.
                let _ = timeout(time, self.syncs.list()).await;
            }
            Step::ChangeCommand(on) => self.change_command(on).await,
            Step::ChangeDuringStatus(sync, on) => self.change_during_status(sync, on).await,
            Step::RemoveIgnoreFile(sync) => {
                if fs::remove_file(self.network.path(sync).join(IGNORE_FILE)).is_ok() {
                    self.without_patterns.insert(sync, false);
                    let watchers = &self.network.watchers;
                    watchers.report_change_in(sync, IGNORE_FILE, ChangeKind::Removed);
                }
            }
            Step::RestoreIgnoreFile(sync) => {
                fs::write(self.network.path(sync).join(IGNORE_FILE), PATTERNS).unwrap();
                self.without_patterns.remove(sync);
                let watchers = &self.network.watchers;
                watchers.report_change_in(sync, IGNORE_FILE, ChangeKind::Modified);
            }
            Step::UndoEdit(sync, on) => self.undo_edit(sync, on).await,
            Step::LoseCopy(sync, on, is_late) => {
                self.release(sync);
                self.complete.remove(sync);
                let lose = self.lose(on, sync);
                if is_late {
                    let is_meant = |request: &Request| matches!(request, Request::CreateSync(_));
                    self.network.before(on, is_meant, || {
                        lose();
                    });
                } else {
                    lose();
                }
                self.create_again(sync).await;
                // The creation can fail before that request.
                self.network.cancel_before(on);
            }
            Step::Mend(sync, on, damage) => self.mend(sync, on, damage).await,
            Step::Detour(sync, on) => self.detour(sync, on).await,
            Step::ReplaceRoot(on) => {
                self.change_count += 1;
                let (root, away) = (
                    self.network.path(on),
                    format!("moved-{}", self.change_count),
                );
                if cfg!(unix) {
                    self.complete.clear();
                    fs::rename(&root, self.network.path(&away)).unwrap();
                    fs::create_dir(root).unwrap();
                    for sync in SYNCS {
                        self.release(sync);
                        self.create_again(sync).await;
                    }
                }
            }
            Step::Restart => self.restart().await,
            Step::VerifyFirst(sync) => {
                self.release(sync);
                self.verify_first(sync).await;
            }
            Step::Set(on, state) => {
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
            Step::Cut(on) => self.network.cut_if_connected(on).await,
            Step::Delay(on, time) => self.network.set_delay(on, time),
            Step::Wait(time) => sleep(time).await,
        }
    }

    /// Flushes to one server again and again. The automatic flushes to another server that is off must not
    /// follow each of these commands.
    async fn flush_often(&mut self, sync: &'static str, on: &'static str) {
        let is_started = self.state(sync).await.is_some_and(SyncState::is_started);
        if !is_started || self.states[on] != State::Up {
            return;
        }
        let mut others = SERVERS.into_iter().filter(|other| *other != on);
        let other = others.next().unwrap();
        let (before, started) = (self.attempts(sync, other).await, Instant::now());
        for _ in 0..60 {
            self.flush(sync, on).await;
            sleep(Duration::from_secs(1)).await;
        }
        if self.states[other] == State::Down {
            let count = self.attempts(sync, other).await - before;
            // The first waits are shorter than the longest one.
            let expected = 8 + started.elapsed().as_secs() / schedule::LAST_RETRY.as_secs();
            assert!(count <= expected, "{count} attempts to reach {other}");
        }
    }

    /// Checks what must be true at every moment.
    #[track_caller]
    fn check(&self) {
        for sync in &self.complete {
            for on in SERVERS {
                let copy = self.network.path(on).join(sync);
                assert!(copy.is_dir(), "{on} has lost {sync}");
            }
        }
        for sync in SYNCS
            .into_iter()
            .filter(|sync| !self.exposed.contains(sync))
        {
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

    /// Checks that every watched sync gets to its servers without a command.
    async fn check_quiet(&mut self) {
        for on in SERVERS {
            self.network.set(on, Condition::Up);
            self.network.set_delay(on, Duration::ZERO);
        }
        // What is already on a slow line comes first, and an attempt that has started can still fail.
        let slow = Duration::from_secs(80) + 2 * CONNECT_TIME_LIMIT;
        sleep(schedule::LAST_RETRY + slow).await;
        self.check();
        for sync in SYNCS {
            for on in &self.tried {
                self.check_copy(sync, on).await;
                if let Some(record) = self.record(sync, on) {
                    let mut owed = self.deleted.iter().filter(|(_, owing)| owing == on);
                    let is_owed = owed.any(|(id, _)| record.contains(id.as_str()));
                    assert!(
                        !is_owed,
                        "{on} still has {sync}, whose directory was deleted"
                    );
                }
            }
        }
        self.check_list().await;
    }

    /// Checks that the user learns which servers do not have a sync, and which ones still have an older one.
    async fn check_list(&self) {
        let before = SYNCS.map(|sync| SERVERS.map(|on| self.record(sync, on)));
        let reports = self.syncs.list().await.unwrap();
        // Returns the state of the copy whose ID is in a record. The list can have an ID twice, because one
        // server owes a deletion and another one has an orphan.
        let state_of = |record: &str, on: &str| {
            let syncs = reports.syncs.iter();
            let same = syncs.filter(|report| record.contains(report.id.as_str()));
            let mut copies = same.flat_map(|report| &report.servers);
            let copy = copies.find(|copy| copy.server.as_str() == on)?;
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
                // The list itself can lead to the deletion.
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

    /// Checks that a server has what the client has, if the daemon can do that by itself.
    async fn check_copy(&self, sync: &str, on: &str) {
        // Only the user can say that nobody needs the patterns any more.
        let is_allowed = self.without_patterns.get(sync) != Some(&false);
        // Only `sync create` can make the copy.
        let has_copy = self.has_copy(sync, on).await;
        if is_allowed && has_copy && self.state(sync).await == Some(SyncState::Started) {
            assert_eq!(self.copy(sync, on), self.files(sync), "{sync} on {on}");
        }
    }
}

/// `PROPTEST_CASES` sets another number of cases, for a long run.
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
