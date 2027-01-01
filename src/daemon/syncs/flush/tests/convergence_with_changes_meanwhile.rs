//! Tests concurrent changes by the user or other programs at any point during a scan or flush. Regardless
//! of timing, no server may receive a file that `.yonderignore` excluded when it was written, or anything
//! from another directory swapped into the synced directory's place.

use std::{
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use proptest::{collection::vec, option, prelude::*};
use tokio::time::sleep;

use super::*;
use crate::{
    daemon::{
        fake::FakeWatchers, local::LocalDirectory, syncs::watch::LAST_RETRY, watcher::ChangeKind,
    },
    sync::ignore::IGNORE_FILE,
    test_directory::TestDirectory,
    test_moments::{self, Moment},
};

/// Substring placed in every file content and path name that no server may receive.
const MARK: &str = "forbidden";

/// Test files and whether each is large. Large and small files alternate so some large files sort before
/// small ones.
const FILES: [(&str, bool); 6] = [
    ("a", false),
    ("b", true),
    ("m/x", false),
    ("m/y", true),
    ("z", false),
    ("zz", true),
];

/// Patterns the test can write to `.yonderignore`.
const PATTERNS: [&str; 5] = ["# none\n", "z\n", "zz\n", "m/\n", "/b\nz\nm/\n"];

/// Size of a large test file, large enough that the client compares its blocks with the server's copy.
const LARGE: usize = 150_000;

fn is_left_out(patterns: &str, file: &str) -> bool {
    patterns.lines().any(|line| match line {
        "m/" => file.starts_with("m/"),
        "/b" => file == "b",
        line => file == line,
    })
}

#[derive(Clone, Copy, Debug)]
enum Action {
    /// Writes one of [`FILES`].
    Write(usize),

    /// Writes one of [`PATTERNS`].
    SetPatterns(usize),

    /// Writes patterns that exclude one of [`FILES`], then writes that file.
    Hide(usize),

    RemovePatterns,

    /// Accepts the missing `.yonderignore` (as `--without-ignore-file` does), after deleting the files
    /// that the old patterns excluded.
    GoOnWithoutPatterns,

    /// Replaces `.yonderignore` with a directory.
    SpoilPatterns,

    /// Replaces the synced directory with another directory, or with a symlink to it.
    TakePlace {
        is_link: bool,
    },

    GiveBack,
}

fn action() -> impl Strategy<Value = Action> {
    prop_oneof![
        3 => (0..FILES.len()).prop_map(Action::Write),
        2 => (0..PATTERNS.len()).prop_map(Action::SetPatterns),
        6 => (1..FILES.len()).prop_map(Action::Hide),
        3 => Just(Action::RemovePatterns),
        3 => Just(Action::GoOnWithoutPatterns),
        1 => Just(Action::SpoilPatterns),
        3 => prop::bool::weighted(0.3).prop_map(|is_link| Action::TakePlace { is_link }),
        1 => Just(Action::GiveBack),
    ]
}

/// One manual flush, or the automatic flushes triggered by a batch of changes.
#[derive(Clone, Debug)]
struct Phase {
    /// Files modified before the flush so that it has work to do.
    edited: Vec<usize>,

    /// Actions run before the flush starts.
    before: Vec<Action>,

    /// Actions triggered during the flush, each entry specifying how many test moments to wait after the
    /// previous one. Multiple actions can run at the same moment.
    during: Vec<(usize, Vec<Action>)>,

    /// Whether the server's disk has no room for a large file.
    is_full: bool,

    restarts: bool,
}

fn phase() -> impl Strategy<Value = Phase> {
    (
        vec(0..FILES.len(), 2..5),
        vec(action(), 0..3),
        vec((0..12_usize, vec(action(), 1..3)), 1..4),
        prop::bool::weighted(0.4),
        prop::bool::weighted(0.2),
    )
        .prop_map(|(edited, before, during, is_full, restarts)| Phase {
            edited,
            before,
            during,
            is_full,
            restarts,
        })
}

/// Paths and mutable state for actions on the client directory.
struct Client {
    watchers: FakeWatchers,
    /// Path where the synced directory belongs (`away` holds it while something else is at `root`).
    root: PathBuf,
    away: PathBuf,
    /// Another directory that can be swapped into `root`.
    other: PathBuf,
    /// The copy on the server.
    copy: PathBuf,
    state: Mutex<State>,
    runtime: tokio::runtime::Handle,
}

struct State {
    syncs: Arc<Syncs>,

    /// What currently occupies `root` instead of the synced directory.
    taken_by: Option<Taker>,

    /// The last patterns that the user wrote and has not given up with `--without-ignore-file`, or an empty
    /// text if a directory took the place of the file before there were any.
    patterns: Option<&'static str>,

    /// Whether a scan has seen this `.yonderignore` or an earlier one since patterns were last cleared.
    is_seen: bool,

    write_count: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Taker {
    /// Nothing is at `root` because Windows refused part of the rename while a scan had something open in
    /// the directory.
    Nothing,

    Directory,
    Link,
}

fn content(is_large: bool, seed: usize, is_forbidden: bool) -> Vec<u8> {
    let word = if is_forbidden { MARK } else { "allowed" };
    let line = format!("{word} {seed}\n");
    let length = if is_large { LARGE } else { line.len() };
    line.bytes().cycle().take(length).collect()
}

impl Client {
    /// Returns the current path of the synced directory (`root`, or `away` while displaced).
    fn place(&self, state: &State) -> &Path {
        match state.taken_by {
            Some(_) => &self.away,
            None => &self.root,
        }
    }

    /// Deletes a file on both sides before bringing it back into the sync. Removing the server copy clears
    /// any file left behind from before it was excluded, which would otherwise block the path. Returns
    /// whether the file is gone on the client.
    fn discard(&self, place: &Path, file: &str) -> bool {
        remove_file(&self.copy.join(file));
        remove_file(&place.join(file))
    }

    fn report(&self, path: &str, kind: ChangeKind) {
        self.watchers.report_change(path, kind);
    }

    fn act(&self, action: Action) {
        let mut state = self.state.lock().unwrap();
        let place = self.place(&state).to_owned();
        let ignore_file = place.join(IGNORE_FILE);

        match action {
            Action::Write(number) => self.write(&mut state, number),
            Action::SetPatterns(number) => {
                self.set_patterns(&mut state, PATTERNS[number]);
            }

            Action::Hide(number) => {
                let (file, _) = FILES[number];
                let patterns = PATTERNS
                    .iter()
                    .find(|patterns| is_left_out(patterns, file))
                    .expect("one leaves it out");
                if self.set_patterns(&mut state, patterns) {
                    self.write(&mut state, number);
                }
            }

            Action::RemovePatterns => {
                // Yonder cannot know about a `.yonderignore` that was created and deleted between scans.
                if !state.is_seen {
                    return;
                }

                let _ = fs::remove_dir(&ignore_file);
                let _ = fs::remove_file(&ignore_file);
                self.report(IGNORE_FILE, ChangeKind::Removed);
            }

            Action::GoOnWithoutPatterns => self.go_on_without_patterns(&mut state),

            Action::SpoilPatterns => {
                let _ = fs::remove_file(&ignore_file);
                let _ = fs::create_dir(&ignore_file);
                state.patterns.get_or_insert("");
                self.report(IGNORE_FILE, ChangeKind::Modified);
            }

            Action::TakePlace { is_link } => {
                // Windows refuses the rename while something in the directory is open.
                if state.taken_by.is_some() || fs::rename(&self.root, &self.away).is_err() {
                    return;
                }

                state.taken_by = Some(if is_link {
                    link_directory(&self.other, &self.root);
                    Taker::Link
                } else if fs::rename(&self.other, &self.root).is_ok() {
                    Taker::Directory
                } else {
                    Taker::Nothing
                });
            }

            Action::GiveBack => {
                give_back(self, &mut state);
            }
        }
    }

    fn write(&self, state: &mut State, number: usize) {
        let (file, is_large) = FILES[number];
        state.write_count += 1;
        let is_forbidden = state
            .patterns
            .is_some_and(|patterns| is_left_out(patterns, file));
        let content = content(is_large, state.write_count, is_forbidden);

        // Windows can refuse the write while a flush is reading the file.
        if fs::write(self.place(state).join(file), content).is_ok() {
            self.report(file, ChangeKind::Modified);
        }
    }

    /// Writes `new` to `.yonderignore` after discarding any files it stops excluding, and returns whether
    /// the new patterns are in place.
    fn set_patterns(&self, state: &mut State, new: &'static str) -> bool {
        let place = self.place(state).to_owned();
        let old = state.patterns.unwrap_or_default();
        let mut returning = FILES
            .iter()
            .filter(|(file, _)| is_left_out(old, file) && !is_left_out(new, file));
        if !returning.all(|(file, _)| self.discard(&place, file)) {
            return false;
        }

        let ignore_file = place.join(IGNORE_FILE);
        let _ = fs::remove_dir(&ignore_file);

        let new_ignore_file = self.away.with_file_name("patterns");
        fs::write(&new_ignore_file, new).unwrap();
        let is_set = fs::rename(&new_ignore_file, &ignore_file).is_ok();
        if is_set {
            state.patterns = Some(new);
        }

        self.report(IGNORE_FILE, ChangeKind::Modified);
        is_set
    }

    /// Deletes any files excluded by the old patterns and tells the daemon to continue without
    /// `.yonderignore`, if `.yonderignore` is missing.
    fn go_on_without_patterns(&self, state: &mut State) {
        let place = self.place(state).to_owned();
        if place.join(IGNORE_FILE).symlink_metadata().is_ok() {
            return;
        }

        let patterns = state.patterns.unwrap_or_default();
        let mut left_out = FILES.iter().filter(|(file, _)| is_left_out(patterns, file));
        if !left_out.all(|(file, _)| self.discard(&place, file)) {
            return;
        }

        // A full flush command would wait for the scan or flush currently running.
        let accept = async {
            let key = state.syncs.find(&name("my-project")).await?;
            let sync = state.syncs.sync(&key).await?;
            state.syncs.accept_missing_ignore_file(&key, &sync).await
        };

        // Tokio forbids calling `block_on` on its own runtime thread.
        let accepted = thread::scope(|scope| {
            scope
                .spawn(|| self.runtime.block_on(accept))
                .join()
                .unwrap()
        });

        // `accept_missing_ignore_file` fails while the synced directory is not at `root`.
        if accepted.is_ok() {
            state.patterns = None;
            state.is_seen = false;
        }
    }

    /// Returns the files the server should have, along with whether each is large and its content.
    fn expected(&self) -> Vec<(&'static str, bool, Vec<u8>)> {
        let state = self.state.lock().unwrap();
        let patterns = state.patterns.unwrap_or_default();

        let place = self.place(&state);
        FILES
            .iter()
            .filter(|(file, _)| !is_left_out(patterns, file))
            .filter_map(|(file, is_large)| {
                Some((*file, *is_large, fs::read(place.join(file)).ok()?))
            })
            .collect()
    }
}

/// Removes `path` if present and returns whether nothing remains there.
fn remove_file(path: &Path) -> bool {
    let _ = fs::remove_file(path);
    path.symlink_metadata().is_err()
}

/// Restores the synced directory to `root` if it was displaced, and returns whether it is back in place.
fn give_back(client: &Client, state: &mut State) -> bool {
    let is_free = match state.taken_by {
        None => return true,
        Some(Taker::Nothing) => true,
        Some(Taker::Directory) => fs::rename(&client.root, &client.other).is_ok(),
        Some(Taker::Link) if cfg!(windows) => fs::remove_dir(&client.root).is_ok(),
        Some(Taker::Link) => fs::remove_file(&client.root).is_ok(),
    };

    if is_free {
        let is_back = fs::rename(&client.away, &client.root).is_ok();
        state.taken_by = (!is_back).then_some(Taker::Nothing);
    }

    state.taken_by.is_none()
}

/// Installs a test-moment hook that runs the scheduled `during` actions in subsequent scans and flushes.
fn listen(client: &Arc<Client>, known: &Path, during: &[(usize, Vec<Action>)]) {
    let client = Arc::clone(client);

    let mut at = 0;
    let scheduled: Vec<_> = during
        .iter()
        .map(|(wait, actions)| {
            at += wait;
            (at, actions.clone())
        })
        .collect();

    let count = AtomicUsize::new(0);
    let on_moment = move |moment| {
        if moment == Moment::IgnoreFileFound {
            client.state.lock().unwrap().is_seen = true;
            return;
        }

        let now = count.fetch_add(1, Ordering::Relaxed);
        for (_, actions) in scheduled.iter().filter(|(at, _)| *at == now) {
            for action in actions {
                client.act(*action);
            }
        }
    };

    test_moments::set(known, Some(Arc::new(on_moment)));
}

struct World {
    network: Network,
    syncs: Arc<Syncs>,
    client: Arc<Client>,
    /// The path by which the daemon knows the synced directory.
    known: PathBuf,
    is_watched: bool,
}

impl Drop for World {
    /// Removes the hook, which would keep the client's files open until all tests are over.
    fn drop(&mut self) {
        test_moments::set(&self.known, None);
    }
}

impl World {
    async fn new(is_watched: bool, patterns: Option<usize>) -> Self {
        let network = network(&["devbox"]);
        network.forbid("devbox", MARK.as_bytes());

        let [root, away, other] = ["my-project", "away", "other"].map(|path| network.path(path));
        for directory in [&root, &other] {
            fs::create_dir_all(directory.join("m")).unwrap();
        }

        for (file, is_large) in FILES {
            fs::write(root.join(file), content(is_large, 0, false)).unwrap();
            fs::write(other.join(file), content(is_large, 0, true)).unwrap();
        }

        fs::create_dir(other.join(MARK)).unwrap();
        fs::write(other.join(format!("m/{MARK}")), "").unwrap();

        let syncs = network.syncs();
        let client = Arc::new(Client {
            watchers: network.watchers.clone(),
            root: root.clone(),
            away,
            other,
            copy: network.path("devbox/my-project"),
            runtime: tokio::runtime::Handle::current(),
            state: Mutex::new(State {
                syncs: Arc::clone(&syncs),
                taken_by: None,
                patterns: None,
                is_seen: false,
                write_count: 0,
            }),
        });

        let known = LocalDirectory::find(&root).unwrap().path().to_owned();
        listen(&client, &known, &[]);

        create(&network, &syncs, "my-project", &["devbox"])
            .await
            .unwrap();
        expect_success(&flush(&syncs).await);

        if let Some(patterns) = patterns {
            client.act(Action::SetPatterns(patterns));
            expect_success(&flush(&syncs).await);
        }

        if is_watched {
            syncs.start(&name("my-project"), true, None).await.unwrap();
            sleep(Duration::from_secs(20)).await;
        }

        Self {
            network,
            syncs,
            client,
            known,
            is_watched,
        }
    }

    async fn restart(&mut self) {
        let sync_id = key(&self.syncs, "my-project").await.unwrap().id;
        let turn = self.syncs.turn(&sync_id).await;
        self.syncs.watches.lock().unwrap().clear();
        drop(turn);
        drop(self.syncs.registry.lock().await);

        self.syncs = self.network.syncs();
        self.client.state.lock().unwrap().syncs = Arc::clone(&self.syncs);
        self.syncs.watch_all().await;
        self.syncs.watching(&sync_id).await;
    }

    /// Waits for automatic flushes when the sync is watched, or runs a manual flush otherwise.
    async fn flush(&self, time: Duration) {
        if self.is_watched {
            // The daemon only connects after a command runs. `list` triggers a connection without copying
            // anything.
            let _ = self.syncs.list().await;
            sleep(time).await;
        } else {
            let _ = self.syncs.servers.forget_failure(&server("devbox")).await;
            // The flush can fail, for example when the synced directory is displaced from `root`.
            flush(&self.syncs).await;
        }
    }

    async fn run(&mut self, phase: &Phase) {
        let room = phase.is_full.then_some(LARGE as u64 / 2);
        self.network.set_room("devbox", room);

        for file in &phase.edited {
            self.client.act(Action::Write(*file));
        }
        for action in &phase.before {
            self.client.act(*action);
        }

        if phase.restarts {
            self.restart().await;
        }

        listen(&self.client, &self.known, &phase.during);
        self.flush(Duration::from_secs(20)).await;
        listen(&self.client, &self.known, &[]);

        self.check_leak();
        self.settle().await;
    }

    #[track_caller]
    fn check_leak(&self) {
        let leak = self.network.leak("devbox");
        assert!(leak.is_none(), "the server got what it may not: {leak:?}");
    }

    /// Restores the directory, lets pending flushes settle, and checks that the server has the expected
    /// files.
    async fn settle(&self) {
        while !give_back(&self.client, &mut self.client.state.lock().unwrap()) {
            sleep(Duration::from_millis(10)).await;
        }

        if !self.is_watched {
            self.client.act(Action::GoOnWithoutPatterns);
        }

        self.flush(2 * LAST_RETRY).await;
        self.check_leak();

        let ignore_file = self.client.root.join(IGNORE_FILE);
        let is_usable = ignore_file.is_file();
        if !is_usable && self.client.state.lock().unwrap().patterns.is_some() {
            // Without a usable `.yonderignore`, the daemon will not flush until the user restores it or
            // confirms `--without-ignore-file`.
            return;
        }

        if ignore_file.is_dir() {
            return;
        }

        for (file, is_large, content) in self.client.expected() {
            let copy = self.network.path("devbox/my-project").join(file);
            if !is_large || self.network.has_room("devbox") {
                assert!(
                    fs::read(copy).is_ok_and(|copy| copy == content),
                    "{file} is not up to date"
                );
            }
        }
    }
}

/// Builds the proptest configuration, defaulting to 24 cases unless `PROPTEST_CASES` overrides it.
fn config() -> ProptestConfig {
    let mut config = ProptestConfig::default();
    if std::env::var_os("PROPTEST_CASES").is_none() {
        config.cases = 24;
    }
    config
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn no_server_gets_what_the_client_must_keep(
        is_watched in any::<bool>(),
        patterns in option::of(0..PATTERNS.len()),
        phases in vec(phase(), 1..5),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();

        runtime.block_on(async {
            let mut world = World::new(is_watched, patterns).await;
            for phase in &phases {
                world.run(phase).await;
            }

            world.network.set_room("devbox", None);
            world.settle().await;
        });

        drop(runtime);
        TestDirectory::delete_all();
    }
}
