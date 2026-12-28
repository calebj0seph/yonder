//! Tests what the user and other programs do at any moment inside a scan or a flush. Whatever that is, no
//! server gets what `.yonderignore` left out when it was written, or anything from another directory.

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

/// Every content and every name that no server may get has this.
const MARK: &str = "forbidden";

/// The files, and whether each is large. The large ones come before small ones.
const FILES: [(&str, bool); 6] = [
    ("a", false),
    ("b", true),
    ("m/x", false),
    ("m/y", true),
    ("z", false),
    ("zz", true),
];

/// What the user can have in `.yonderignore`.
const PATTERNS: [&str; 5] = ["# none\n", "z\n", "zz\n", "m/\n", "/b\nz\nm/\n"];

/// The size of a large file. The client compares it with that of the server.
const LARGE: usize = 150_000;

fn is_left_out(patterns: &str, file: &str) -> bool {
    let mut lines = patterns.lines();
    lines.any(|line| match line {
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
    /// Writes patterns that leave out one of [`FILES`], and then the file itself.
    Hide(usize),
    RemovePatterns,
    /// Uses `--without-ignore-file`, after a look at everything that this copies.
    GoOnWithoutPatterns,
    /// Puts a directory in the place of `.yonderignore`.
    SpoilPatterns,
    /// Puts another directory in the place of the synced one, or a link to it.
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

/// One flush, or the automatic flushes after some changes.
#[derive(Clone, Debug)]
struct Phase {
    /// The files that change before it, so that it has something to do.
    edited: Vec<usize>,
    /// What else happens before it.
    before: Vec<Action>,
    /// What happens during it, each after a number of moments since the last one. Several can come together.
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

/// The directories on the client.
struct Client {
    watchers: FakeWatchers,
    /// Where the synced directory belongs, and where it is while something else is there.
    root: PathBuf,
    away: PathBuf,
    /// The directory that can take its place.
    other: PathBuf,
    /// The copy on the server.
    copy: PathBuf,
    state: Mutex<State>,
    runtime: tokio::runtime::Handle,
}

struct State {
    syncs: Arc<Syncs>,
    /// What takes the place of the synced directory now.
    taken_by: Option<Taker>,
    /// The last patterns that the user has written and not given up.
    patterns: Option<&'static str>,
    /// Whether a scan has found the file with the patterns, or an earlier one.
    is_seen: bool,
    write_count: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Taker {
    /// Windows has refused a part of the change, because a scan uses something in the directory.
    Nothing,
    Directory,
    Link,
}

fn content(is_large: bool, seed: usize, is_forbidden: bool) -> Vec<u8> {
    let line = if is_forbidden { MARK } else { "allowed" };
    let line = format!("{line} {seed}\n");
    let length = if is_large { LARGE } else { line.len() };
    line.bytes().cycle().take(length).collect()
}

impl Client {
    /// Returns where the synced directory is now.
    fn place(&self, state: &State) -> &Path {
        match state.taken_by {
            Some(_) => &self.away,
            None => &self.root,
        }
    }

    /// Deletes a file that is about to be in the sync again. The server still has the copy from before it was
    /// left out, which would be in the way. Returns whether the client has nothing there any more.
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
                let mut all = PATTERNS.iter();
                let patterns = all.find(|patterns| is_left_out(patterns, file));
                if self.set_patterns(&mut state, patterns.expect("one leaves it out")) {
                    self.write(&mut state, number);
                }
            }
            Action::RemovePatterns => {
                // Nobody can know what patterns left out that were there only between two looks at them.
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
                // Windows refuses it while something in the directory is open.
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
        let patterns = state.patterns;
        let is_forbidden = patterns.is_some_and(|patterns| is_left_out(patterns, file));
        let content = content(is_large, state.write_count, is_forbidden);
        // Windows can refuse it while a flush reads the file.
        if fs::write(self.place(state).join(file), content).is_ok() {
            self.report(file, ChangeKind::Modified);
        }
    }

    /// Returns whether the client has these patterns now.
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
        let whole = self.away.with_file_name("patterns");
        fs::write(&whole, new).unwrap();
        let is_set = fs::rename(&whole, &ignore_file).is_ok();
        if is_set {
            state.patterns = Some(new);
        }
        self.report(IGNORE_FILE, ChangeKind::Modified);
        is_set
    }

    /// Deletes what the patterns left out, and tells the daemon that nobody needs them.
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
        // The flush of the command would wait for the scan or the flush during which this happens.
        let accept = async {
            let key = state.syncs.find(&name("my-project")).await?;
            let sync = state.syncs.sync(&key).await?;
            state.syncs.accept_missing_ignore_file(&key, &sync).await
        };
        // The runtime does not let its own thread wait.
        let accepted = thread::scope(|scope| {
            let accept = scope.spawn(|| self.runtime.block_on(accept));
            accept.join().unwrap()
        });
        // It fails while the directory is not in its place.
        if accepted.is_ok() {
            state.patterns = None;
            state.is_seen = false;
        }
    }

    /// Returns the files that a server has to have, with their contents.
    fn expected(&self) -> Vec<(&'static str, bool, Vec<u8>)> {
        let state = self.state.lock().unwrap();
        let patterns = state.patterns.unwrap_or_default();
        let files = FILES
            .iter()
            .filter(|(file, _)| !is_left_out(patterns, file));
        let place = self.place(&state);
        files
            .filter_map(|(file, is_large)| {
                Some((*file, *is_large, fs::read(place.join(file)).ok()?))
            })
            .collect()
    }
}

/// Returns whether nothing is at the path any more.
fn remove_file(path: &Path) -> bool {
    let _ = fs::remove_file(path);
    path.symlink_metadata().is_err()
}

/// Returns whether the synced directory is in its place.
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

/// Lets things happen during the next scans and flushes.
fn listen(client: &Arc<Client>, known: &Path, during: &[(usize, Vec<Action>)]) {
    let client = Arc::clone(client);
    let mut at = 0;
    let during = during.iter().map(|(wait, actions)| {
        at += wait;
        (at, actions.clone())
    });
    let during: Vec<_> = during.collect();
    let count = AtomicUsize::new(0);
    let action = move |moment| {
        if moment == Moment::IgnoreFileFound {
            client.state.lock().unwrap().is_seen = true;
            return;
        }
        let now = count.fetch_add(1, Ordering::Relaxed);
        for (_, actions) in during.iter().filter(|(at, _)| *at == now) {
            for action in actions {
                client.act(*action);
            }
        }
    };
    test_moments::set(known, Some(Arc::new(action)));
}

struct World {
    network: Network,
    syncs: Arc<Syncs>,
    client: Arc<Client>,
    /// The path by which the daemon knows the synced directory.
    known: PathBuf,
    is_watched: bool,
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
            syncs.start(&name("my-project"), true).await.unwrap();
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
        let sync = key(&self.syncs, "my-project").await.unwrap().id;
        let turn = self.syncs.turn(&sync).await;
        self.syncs.watches.lock().unwrap().clear();
        drop(turn);
        drop(self.syncs.registry.lock().await);
        self.syncs = self.network.syncs();
        self.client.state.lock().unwrap().syncs = Arc::clone(&self.syncs);
        self.syncs.watch_all().await;
        self.syncs.watching(&sync).await;
    }

    /// Lets the daemon do what it does without a command, or flushes as the user does.
    async fn flush(&self, time: Duration) {
        if self.is_watched {
            // The daemon connects only after a command. This one copies nothing.
            let _ = self.syncs.list().await;
            sleep(time).await;
        } else {
            let _ = self.syncs.servers.forget_failure(&server("devbox")).await;
            // It can fail, for example because the directory is not in its place.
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

    /// Lets everything come to rest, and checks what the server has.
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
            // Only the user can say what the server may have.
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

/// `PROPTEST_CASES` sets another number of cases, for a long run.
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
