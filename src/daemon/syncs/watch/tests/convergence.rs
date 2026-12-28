//! Tests that every watched sync gets to its servers without a command, whatever happened to the connections
//! and to the commands before, and that a sync that was stopped stays as it is.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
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
        watcher::ChangeKind,
    },
    ipc::sync::FlushedSyncs,
    protocol::message::Request,
    sync::ignore::IGNORE_FILE,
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
    Create(&'static str, bool),
    Start(&'static str, bool),
    Stop(&'static str),
    /// Writes a file, and stops the sync while an automatic flush sends the file.
    StopFlush(&'static str, u8),
    Delete(&'static str),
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
    prop_oneof![
        6 => edit.prop_map(|(sync, file, content)| Step::Edit(sync, file, content)),
        2 => sync().prop_map(Step::Replace),
        1 => (sync(), on()).prop_map(|(sync, on)| Step::LoseDirectory(sync, on)),
        1 => (sync(), is_watched()).prop_map(|(sync, watched)| Step::Create(sync, watched)),
        2 => (sync(), is_watched()).prop_map(|(sync, watched)| Step::Start(sync, watched)),
        2 => sync().prop_map(Step::Stop),
        2 => (sync(), any::<u8>()).prop_map(|(sync, content)| Step::StopFlush(sync, content)),
        1 => sync().prop_map(Step::Delete),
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
}

impl World {
    async fn new() -> Self {
        let network = Network::new(&[SERVERS[0], SERVERS[1], SPARE]);
        network.configure(&SERVERS);
        for sync in SYNCS {
            let root = network.path(sync);
            fs::create_dir_all(root.join("nested/empty")).unwrap();
            fs::write(root.join("nested/file"), "").unwrap();
            fs::write(root.join(SECRET), "").unwrap();
            fs::write(root.join(".yonderignore"), PATTERNS).unwrap();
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
        };
        for sync in SYNCS {
            world.create(sync, true).await;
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

    async fn flush(&mut self, sync: &'static str, on: &'static str) {
        let names = FlushedSyncs::Named([name(sync)].into());
        // It can fail, for example because the sync is stopped.
        let _ = self.syncs.flush(names, [server(on)].into(), None).await;
    }

    async fn go_on_without_ignore_file(&mut self, sync: &'static str, on: &'static str) {
        let wanted = FlushedSyncs::WithoutIgnoreFile(name(sync));
        let flushed = self.syncs.flush(wanted, [server(on)].into(), None).await;
        // While the file is there, the option fails before it tries a server.
        if flushed.is_ok() {
            if self.state(sync).await.is_some_and(SyncState::is_started) {
                self.tried.insert(on);
            }
            let is_accepted = self.without_patterns.get_mut(sync);
            *is_accepted.expect("the option needs a missing file") = true;
            self.exposed.insert(sync);
        }
    }

    async fn create(&mut self, sync: &'static str, is_watched: bool) {
        self.release(sync);
        let is_new = self.state(sync).await.is_none();
        if let (Some(is_accepted), true) = (self.without_patterns.get_mut(sync), is_new) {
            // A new sync never had the file.
            *is_accepted = true;
            self.exposed.insert(sync);
        }
        let servers: BTreeSet<ServerName> = SERVERS.map(server).into();
        let directory = self.network.path(sync);
        let created = self
            .syncs
            .create(name(sync), directory, servers, is_watched);
        // Without watching, it refuses a sync that is watched before it asks a server.
        if !created
            .await
            .is_err_and(|error| error.code == "sync-exists")
        {
            self.tried.extend(SERVERS);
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
            if is_lost {
                fs::remove_dir_all(lost).unwrap();
            }
            is_lost
        }
    }

    /// Creates a sync again with the state that it has.
    async fn create_again(&mut self, sync: &'static str) {
        let state = self.state(sync).await;
        if state.is_some_and(|state| state != SyncState::Deleting) {
            self.create(sync, state == Some(SyncState::Started)).await;
        }
    }

    async fn change_command(&mut self, on: &str) {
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

    async fn detour(&mut self, sync: &'static str, on: &'static str) {
        self.tried.insert(on);
        self.lead(on, SPARE, "").await;
        self.create_again(sync).await;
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
                self.lose(on, sync)();
            }
            Damage::Unconfigured => {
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
        let theirs = self.network.path(on).join(&nested);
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
        let is_restored = theirs.join("empty").exists();
        assert!(
            !is_restored,
            "a change of a file restored another directory"
        );
    }

    async fn stop(&mut self, sync: &'static str) {
        self.release(sync);
        if let Ok(stopped) = self.syncs.stop(&name(sync)).await {
            for on in SERVERS {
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
            Step::Create(sync, is_watched) => self.create(sync, is_watched).await,
            Step::Start(sync, is_watched) => {
                self.release(sync);
                let started = self.syncs.start(&name(sync), is_watched).await;
                if is_watched && started.is_ok() {
                    self.tried.extend(SERVERS);
                }
            }
            Step::StopFlush(sync, content) => {
                self.edit(sync, FILES[0], Some(content));
                sleep(schedule::PAUSE + Duration::from_millis(100)).await;
                self.stop(sync).await;
            }
            Step::Stop(sync) => self.stop(sync).await,
            Step::Delete(sync) => {
                self.release(sync);
                if self.state(sync).await.is_some() {
                    self.tried.extend(SERVERS);
                }
                let _ = self.syncs.delete(name(sync), false, true).await;
            }
            Step::Flush(sync, on) => {
                if self.state(sync).await.is_some_and(SyncState::is_started) {
                    self.tried.insert(on);
                }
                self.flush(sync, on).await;
            }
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
        self.tried.insert(on);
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
            }
        }
    }

    /// Checks that a server has what the client has, if the daemon can do that by itself.
    async fn check_copy(&self, sync: &str, on: &str) {
        // Only the user can say that nobody needs the patterns any more.
        let is_allowed = self.without_patterns.get(sync) != Some(&false);
        // Only `sync create` can make the directory.
        let has_directory = self.network.path(on).join(sync).is_dir();
        if is_allowed && has_directory && self.state(sync).await == Some(SyncState::Started) {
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
