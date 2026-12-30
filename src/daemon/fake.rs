//! In-process test servers backed by temporary directories, and a fake watcher driven directly by tests.

use std::{
    collections::{BTreeMap, VecDeque},
    fs,
    future::pending,
    panic::{catch_unwind, resume_unwind},
    path::{Path, PathBuf},
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, duplex, split},
    sync::{Notify, mpsc, watch},
    task::JoinHandle,
    time::{Instant, sleep, sleep_until},
};
use tokio_io_timeout::TimeoutReader;
use tokio_util::io::{InspectReader, InspectWriter};

use super::{
    registry::Registry,
    servers::{Dial, DialHelper, Servers},
    syncs::Syncs,
    watcher::{Change, ChangeKind, Notice, OnNotice, StartWatcher, Watch, WatchError},
};
use crate::{
    config::Config,
    protocol::{
        change::ContentSource,
        frame::Frame,
        hello::{ClientDetails, Role, ServerDetails, SessionId, greet_client, greet_server},
        message::{FilePart, Reply, Request},
    },
    server::{self, ServeError, staging::ROOM, tests::server_details},
    test_directory::TestDirectory,
    transport::{
        CONNECT_TIME_LIMIT, Connection,
        error::ConnectError,
        link::{ANSWER_QUEUE_LENGTH, Link, QUEUE_LENGTH, link},
    },
};

/// Test harness holding a client's state, configuration and reachable fake servers.
///
/// Dropping this fails the test if a [`Condition::Answers`] handler panicked. Otherwise only that server task
/// would abort, which looks like a lost connection.
pub struct Network {
    directory: TestDirectory,
    hosts: Arc<Mutex<BTreeMap<String, Host>>>,
    pub watchers: FakeWatchers,
    has_panicked: Arc<AtomicBool>,
}

impl Drop for Network {
    fn drop(&mut self) {
        let has_panicked = self.has_panicked.load(Ordering::Relaxed);
        assert!(
            !has_panicked || thread::panicking(),
            "the answer of a server has panicked"
        );
    }
}

/// Active fake watches and the error, if any, that new watch attempts return.
#[derive(Clone, Default)]
pub struct FakeWatchers(Arc<Mutex<Watched>>);

#[derive(Default)]
struct Watched {
    /// Keyed by start number, because a new daemon can start watching a directory before the previous one
    /// stops.
    running: BTreeMap<usize, (PathBuf, OnNotice)>,

    /// Total number of watches started.
    start_count: usize,

    error: Option<WatchError>,
}

/// Longer than any test.
const NEVER: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);

/// Predicate selecting a request and a one-shot hook to run before it is sent.
type Before = (fn(&Request) -> bool, Box<dyn FnOnce() + Send>);

struct Host {
    condition: Condition,
    root: PathBuf,
    /// Boot ID reported by the server, or `None` when hidden.
    boot_id: Option<String>,
    /// Whether the server reports a file system that ignores capitals even if its own does not.
    ignores_case: bool,
    login_count: usize,
    served: Option<JoinHandle<Result<(), ServeError>>>,
    freeze: Arc<Notify>,
    /// Byte limits from the client after which successive connections are cut.
    cuts: VecDeque<u64>,
    /// One-shot hook to run before a matching request leaves the client.
    before: Option<Before>,
    /// Byte sequence that no outgoing path or file content may contain. `leak` records the first match.
    forbidden: Option<&'static [u8]>,
    leak: Arc<Mutex<Option<String>>>,
    /// Artificial delay applied to each outgoing request, even after the client closes the connection.
    delay: Duration,
    /// Whether outgoing `DeleteSync` requests are held back so later requests overtake them.
    holds_deletions: watch::Sender<bool>,
    /// Count of `Apply` and `StartFile` requests sent across all connections.
    change_count: Arc<AtomicUsize>,
    /// Total bytes transferred in both directions across all connections.
    transferred: Arc<AtomicU64>,
}

#[derive(Clone, Copy)]
pub enum Condition {
    Up,
    Down,
    RefusesLogins,

    /// A login hangs for [`CONNECT_TIME_LIMIT`] (15 seconds) and then fails without answering.
    Hangs,

    /// Up, with a server that accepts the initial `OpenRoot` and passes later requests to the given handler.
    /// After any [`Reply::Working`], the server keeps sending [`Reply::Working`] every 10 seconds. A later
    /// `OpenRoot` check succeeds unless the handler answers it with `[Reply::Working]`.
    Answers(fn(&Request) -> Vec<Reply>),
}

impl Network {
    /// Creates configured servers with `names`, all initially [`Condition::Up`].
    pub fn new(names: &[&str]) -> Self {
        let directory = TestDirectory::new();
        fs::create_dir(directory.path().join("client")).unwrap();

        let hosts = names.iter().map(|name| {
            let root = directory.path().join(name);
            fs::create_dir(&root).unwrap();

            let host = Host {
                condition: Condition::Up,
                root,
                // Each server is a machine of its own.
                boot_id: Some((*name).to_owned()),
                ignores_case: false,
                login_count: 0,
                served: None,
                freeze: Arc::default(),
                cuts: VecDeque::new(),
                before: None,
                forbidden: None,
                leak: Arc::default(),
                delay: Duration::ZERO,
                holds_deletions: watch::Sender::new(false),
                change_count: Arc::default(),
                transferred: Arc::default(),
            };

            ((*name).to_owned(), host)
        });

        let network = Self {
            hosts: Arc::new(Mutex::new(hosts.collect())),
            watchers: FakeWatchers::default(),
            has_panicked: Arc::default(),
            directory,
        };

        network.configure(names);
        network
    }

    /// Writes a configuration file containing only `names`.
    pub fn configure(&self, names: &[&str]) {
        let config: String = names
            .iter()
            .map(|name| {
                format!("[servers.{name}]\ndestination = \"{name}\"\nroot = \"/srv/yonder\"\n")
            })
            .collect();
        fs::write(self.config_path(), config).unwrap();
    }

    /// Sets the `connections` limit for bulk transfers on every configured server.
    pub fn allow_connections(&self, count: u8) {
        let config = fs::read_to_string(self.config_path()).unwrap();
        let with_count = format!("root = \"/srv/yonder\"\nconnections = {count}\n");
        let config = config.replace("root = \"/srv/yonder\"\n", &with_count);
        fs::write(self.config_path(), config).unwrap();
    }

    pub fn config_path(&self) -> PathBuf {
        self.path("client/config.toml")
    }

    pub fn config(&self) -> Config {
        Config::load(&self.config_path()).unwrap()
    }

    /// Returns a path inside the test's temporary directory. Each server's name is its data root directory.
    pub fn path(&self, path: &str) -> PathBuf {
        self.directory.path().join(path)
    }

    /// Creates a [`Syncs`] manager backed by the shared test registry.
    pub fn syncs(&self) -> Arc<Syncs> {
        self.syncs_with(self.watchers.start())
    }

    /// Like [`syncs`](Self::syncs), but enables periodic directory checks at `interval` (disabled by default
    /// so tests catch missed watch events).
    pub fn syncs_with_check(&self, interval: Duration) -> Arc<Syncs> {
        self.start_syncs(self.watchers.start(), interval, no_helper())
    }

    /// Like [`syncs`](Self::syncs), using `dial_helper` to connect to the `yonder exec` helper.
    pub fn syncs_with_helper(&self, dial_helper: DialHelper) -> Arc<Syncs> {
        self.start_syncs(self.watchers.start(), NEVER, dial_helper)
    }

    /// Like [`syncs`](Self::syncs), using a custom watcher factory.
    pub fn syncs_with(&self, start_watcher: StartWatcher) -> Arc<Syncs> {
        self.start_syncs(start_watcher, NEVER, no_helper())
    }

    fn start_syncs(
        &self,
        start_watcher: StartWatcher,
        check_interval: Duration,
        dial_helper: DialHelper,
    ) -> Arc<Syncs> {
        let registry = Registry::open(self.path("client/syncs.json")).unwrap();
        Arc::new(Syncs::new(
            registry,
            self.config_path(),
            self.path("client/indexes"),
            self.dial(),
            dial_helper,
            start_watcher,
            check_interval,
        ))
    }

    /// Returns a [`Servers`] instance with a separate client registry, simulating a second client.
    pub fn servers(&self) -> Servers {
        let registry = Registry::open(self.path("client/other-syncs.json")).unwrap();
        Servers::new(registry, self.config_path(), self.dial(), no_helper())
    }

    pub fn set(&self, name: &str, condition: Condition) {
        self.hosts.lock().unwrap().get_mut(name).unwrap().condition = condition;
    }

    /// Sets the boot ID reported by future connections to `name`, or `None` to hide it.
    pub fn set_boot_id(&self, name: &str, boot_id: Option<&str>) {
        self.hosts.lock().unwrap().get_mut(name).unwrap().boot_id = boot_id.map(str::to_owned);
    }

    /// Makes future connections to `name` say that its file system ignores capitals.
    #[cfg(target_os = "linux")]
    pub fn ignore_case(&self, name: &str) {
        self.hosts
            .lock()
            .unwrap()
            .get_mut(name)
            .unwrap()
            .ignores_case = true;
    }

    /// Cuts each subsequent connection to `name` after the client sends the corresponding number of bytes.
    pub fn cut_after(&self, name: &str, cuts: &[u64]) {
        let mut hosts = self.hosts.lock().unwrap();
        hosts.get_mut(name).unwrap().cuts = cuts.iter().copied().collect();
    }

    /// Runs `action` once right before the next request matching `is_meant` leaves the client.
    pub fn before(
        &self,
        name: &str,
        is_meant: fn(&Request) -> bool,
        action: impl FnOnce() + Send + 'static,
    ) {
        let mut hosts = self.hosts.lock().unwrap();
        hosts.get_mut(name).unwrap().before = Some((is_meant, Box::new(action)));
    }

    /// Checks outgoing paths and file contents sent to `name` for `forbidden`, recording the first match.
    pub fn forbid(&self, name: &str, forbidden: &'static [u8]) {
        let mut hosts = self.hosts.lock().unwrap();
        hosts.get_mut(name).unwrap().forbidden = Some(forbidden);
    }

    /// Returns the first path (or `"a large file"`) where a forbidden byte sequence was sent to `name`.
    pub fn leak(&self, name: &str) -> Option<String> {
        let leak = Arc::clone(&self.hosts.lock().unwrap()[name].leak);
        leak.lock().unwrap().clone()
    }

    /// Sets the simulated free-space limit for `name` (the largest file that fits), or `None` for no limit.
    pub fn set_room(&self, name: &str, room: Option<u64>) {
        let file = self.path(name).join(".yonder").join(ROOM);
        match room {
            Some(room) => fs::write(file, room.to_string()).unwrap(),
            None => {
                let _ = fs::remove_file(file);
            }
        }
    }

    pub fn has_room(&self, name: &str) -> bool {
        !self.path(name).join(".yonder").join(ROOM).exists()
    }

    /// Clears any pending [`before`](Self::before) hook for `name`.
    pub fn cancel_before(&self, name: &str) {
        self.hosts.lock().unwrap().get_mut(name).unwrap().before = None;
    }

    /// Delays outgoing `DeleteSync` requests to `name` while `is_held` is `true`, releasing them once called
    /// with `false`.
    pub fn hold_deletions(&self, name: &str, is_held: bool) {
        let hosts = self.hosts.lock().unwrap();
        hosts[name].holds_deletions.send_replace(is_held);
    }

    /// Sets the delay applied to outgoing requests to `name`.
    pub fn set_delay(&self, name: &str, delay: Duration) {
        self.hosts.lock().unwrap().get_mut(name).unwrap().delay = delay;
    }

    pub fn change_count(&self, name: &str) -> usize {
        let hosts = self.hosts.lock().unwrap();
        hosts[name].change_count.load(Ordering::Relaxed)
    }

    pub fn transferred(&self, name: &str) -> u64 {
        let hosts = self.hosts.lock().unwrap();
        hosts[name].transferred.load(Ordering::Relaxed)
    }

    pub fn login_count(&self, name: &str) -> usize {
        self.hosts.lock().unwrap()[name].login_count
    }

    /// Aborts the primary server task for `name` and waits until it finishes.
    pub async fn cut(&self, name: &str) {
        let served = self
            .hosts
            .lock()
            .unwrap()
            .get_mut(name)
            .unwrap()
            .served
            .take();
        let served = served.expect("the server has a connection");

        served.abort();
        let _ = served.await;
    }

    /// Aborts the primary server task for `name` if one is currently running.
    pub async fn cut_if_connected(&self, name: &str) {
        let is_connected = self.hosts.lock().unwrap()[name].served.is_some();
        if is_connected {
            self.cut(name).await;
        }
    }

    /// Freezes the current server task for `name` so it stops answering, simulating a dropped network.
    pub fn freeze(&self, name: &str) {
        self.hosts.lock().unwrap()[name].freeze.notify_one();
    }

    pub fn dial(&self) -> Dial {
        let hosts = Arc::clone(&self.hosts);
        let has_panicked = Arc::clone(&self.has_panicked);

        Arc::new(move |ssh, _, role| {
            // The destination comes before the remote command.
            let name = ssh.arguments[ssh.arguments.len() - 2].clone();
            let hosts = Arc::clone(&hosts);
            let has_panicked = Arc::clone(&has_panicked);

            Box::pin(async move {
                let is_hanging = matches!(hosts.lock().unwrap()[&name].condition, Condition::Hangs);
                if is_hanging {
                    hosts.lock().unwrap().get_mut(&name).unwrap().login_count += 1;
                    sleep(CONNECT_TIME_LIMIT).await;
                    return Err(ConnectError::Closed(Default::default()));
                }

                let (stream, server) = duplex(1024);

                {
                    let mut hosts = hosts.lock().unwrap();
                    let host = hosts.get_mut(&name).unwrap();
                    host.login_count += 1;
                    match host.condition {
                        Condition::Up | Condition::Answers(_) => {}
                        Condition::Hangs | Condition::Down => {
                            return Err(ConnectError::Closed(Default::default()));
                        }
                        Condition::RefusesLogins => {
                            return Err(ConnectError::LoginFailed(Default::default()));
                        }
                    }

                    let mut details = server_details(&host.root, host.boot_id.as_deref());
                    details.ignores_case |= host.ignores_case;
                    let (reader, writer) = split(server);
                    let bytes_until_cut = host.cuts.pop_front().unwrap_or(u64::MAX);
                    let count_into = |transferred: &Arc<AtomicU64>| {
                        let transferred = Arc::clone(transferred);
                        move |bytes: &[u8]| {
                            transferred.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                        }
                    };
                    let reader = InspectReader::new(
                        reader.take(bytes_until_cut),
                        count_into(&host.transferred),
                    );
                    let writer = InspectWriter::new(writer, count_into(&host.transferred));

                    let freeze = Arc::clone(&host.freeze);
                    let condition = host.condition;
                    let served = tokio::spawn(async move {
                        if let Condition::Answers(answer) = condition {
                            serve_strangely(reader, writer, &details, answer, &has_panicked).await;
                            return Ok(());
                        }

                        let mut served =
                            pin!(server::serve(reader, writer, Ok(details), pending()));
                        tokio::select! {
                            result = &mut served => result,
                            () = freeze.notified() => pending().await,
                        }
                    });

                    if role == Role::Primary {
                        host.served = Some(served);
                    }
                }

                let details = ClientDetails {
                    role,
                    session: SessionId::random(),
                };
                let (reader, mut writer) = split(stream);
                let reader = Box::pin(TimeoutReader::new(reader));
                let greeting = greet_server(reader, &mut writer, &details)
                    .await
                    .map_err(|_| ConnectError::Closed(Default::default()))?;

                let (mut link, carry) = link(greeting.frames, writer, ANSWER_QUEUE_LENGTH);
                let (outgoing, requests) = mpsc::channel::<Frame<Request>>(1);
                let to_server = std::mem::replace(&mut link.outgoing, outgoing);

                let change_count = Arc::clone(&hosts.lock().unwrap()[&name].change_count);
                let (depart, on_the_way) = mpsc::unbounded_channel::<(_, Frame<Request>)>();
                let holds_deletions = hosts.lock().unwrap()[&name].holds_deletions.subscribe();

                tokio::spawn(send_when_due(on_the_way, holds_deletions, to_server));
                tokio::spawn(process_requests(
                    requests,
                    change_count,
                    hosts,
                    name,
                    depart,
                ));

                Ok(Connection {
                    software_version: greeting.software_version,
                    server: greeting.details,
                    round_trip: Default::default(),
                    link,
                    ended: tokio::spawn(carry),
                    ssh: None,
                })
            })
        })
    }
}

/// Sends each request to the server once its time has come. Requests to delete a sync wait in a task of their
/// own while `holds_deletions` is `true`.
async fn send_when_due(
    mut on_the_way: mpsc::UnboundedReceiver<(Instant, Frame<Request>)>,
    holds_deletions: watch::Receiver<bool>,
    to_server: mpsc::Sender<Frame<Request>>,
) {
    while let Some((due, request)) = on_the_way.recv().await {
        sleep_until(due).await;

        if *holds_deletions.borrow() && matches!(request.message, Request::DeleteSync(_)) {
            let (mut holds_deletions, to_server) = (holds_deletions.clone(), to_server.clone());
            tokio::spawn(async move {
                let _ = holds_deletions.wait_for(|is_held| !is_held).await;
                let _ = to_server.send(request).await;
            });
            continue;
        }

        let _ = to_server.send(request).await;
    }
}

/// Checks each request of the client, counts those that start a change, runs the [`Network::before`] hook that
/// matches, and passes the request to `depart` with the time at which it is due.
async fn process_requests(
    mut requests: mpsc::Receiver<Frame<Request>>,
    change_count: Arc<AtomicUsize>,
    hosts: Arc<Mutex<BTreeMap<String, Host>>>,
    name: String,
    depart: mpsc::UnboundedSender<(Instant, Frame<Request>)>,
) {
    while let Some(request) = requests.recv().await {
        if let Request::Apply { .. } | Request::StartFile { .. } = request.message {
            change_count.fetch_add(1, Ordering::Relaxed);
        }

        let (delay, action) = {
            let mut hosts = hosts.lock().unwrap();
            let host = hosts.get_mut(&name).unwrap();
            if let Some(forbidden) = host.forbidden {
                let found = find_forbidden(&request.message, forbidden);
                let mut leak = host.leak.lock().unwrap();
                *leak = leak.take().or(found);
            }

            let before = &mut host.before;
            let action = before.take_if(|(is_meant, _)| is_meant(&request.message));
            (host.delay, action)
        };

        if let Some((_, action)) = action {
            action();
        }

        let _ = depart.send((Instant::now() + delay, request));
    }
}

impl FakeWatchers {
    pub fn start(&self) -> StartWatcher {
        /// Ends the watch of a directory when it is dropped.
        struct Watching {
            watchers: FakeWatchers,
            number: usize,
        }

        impl Watch for Watching {
            fn finish_new_watches(&mut self) {}
        }

        impl Drop for Watching {
            fn drop(&mut self) {
                let mut watched = self.watchers.0.lock().unwrap();
                watched.running.remove(&self.number);
            }
        }

        let watchers = self.clone();
        Box::new(move |root, on_notice| {
            let mut watched = watchers.0.lock().unwrap();
            if let Some(error) = &watched.error {
                return Err(error.clone());
            }

            watched.start_count += 1;
            let number = watched.start_count;
            let watch = (root.to_owned(), on_notice);
            watched.running.insert(number, watch);

            Ok(Box::new(Watching {
                watchers: watchers.clone(),
                number,
            }))
        })
    }

    /// Sets the error returned by subsequent watch attempts, or `None` to let them succeed.
    pub fn set_error(&self, error: Option<WatchError>) {
        self.0.lock().unwrap().error = error;
    }

    pub fn count(&self) -> usize {
        self.0.lock().unwrap().running.len()
    }

    pub fn start_count(&self) -> usize {
        self.0.lock().unwrap().start_count
    }

    /// Delivers a watch notice to every active fake watcher.
    pub fn report(&self, notice: impl Fn() -> Notice) {
        for (_, on_notice) in self.0.lock().unwrap().running.values() {
            on_notice(notice());
        }
    }

    /// Delivers a watch notice to active watchers whose root ends with `directory`.
    pub fn report_in(&self, directory: &str, notice: impl Fn() -> Notice) {
        for (root, on_notice) in self.0.lock().unwrap().running.values() {
            if root.ends_with(directory) {
                on_notice(notice());
            }
        }
    }

    pub fn report_change_in(&self, directory: &str, path: &str, kind: ChangeKind) {
        self.report_in(directory, || {
            let path = path.into();
            Notice::Change(Change { path, kind })
        });
    }

    pub fn report_change(&self, path: impl AsRef<Path>, kind: ChangeKind) {
        let path = path.as_ref().to_owned();
        self.report(|| {
            let path = path.clone();
            Notice::Change(Change { path, kind })
        });
    }
}

/// Checks whether `request` contains `forbidden` in a path or file content, returning the matching path or
/// `"a large file"`.
fn find_forbidden(request: &Request, forbidden: &[u8]) -> Option<String> {
    let is_in = |bytes: &[u8]| bytes.windows(forbidden.len()).any(|part| part == forbidden);

    match request {
        Request::Apply { changes, .. } => {
            let contents = changes.contents.decompress().unwrap();
            let mut start = 0;
            changes.puts.iter().find_map(|put| {
                let length = match put.source {
                    ContentSource::Sent(length) => length as usize,
                    _ => 0,
                };
                let content = &contents[start..start + length];
                start += length;

                let path = put.path.as_str();
                (is_in(content) || is_in(path.as_bytes())).then(|| path.to_owned())
            })
        }
        Request::StartFile { path, .. } => {
            let path = path.as_str();
            is_in(path.as_bytes()).then(|| path.to_owned())
        }
        Request::FileData { content, .. } | Request::StorePart(FilePart { content, .. }) => {
            let content = content.decompress().unwrap();
            is_in(&content).then(|| "a large file".to_owned())
        }
        _ => None,
    }
}

/// Returns a [`DialHelper`] that always fails with [`ConnectError::NoHelper`].
pub fn no_helper() -> DialHelper {
    Box::new(|_| Box::pin(async { Err(ConnectError::NoHelper) }))
}

async fn serve_strangely(
    reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    details: &ServerDetails,
    answer: fn(&Request) -> Vec<Reply>,
    has_panicked: &AtomicBool,
) {
    let reader = Box::pin(TimeoutReader::new(reader));
    let greeting = greet_client(reader, &mut writer, details).await.unwrap();
    let (mut link, carry): (Link<Reply, Request>, _) = link(greeting.frames, writer, QUEUE_LENGTH);

    let answering = async {
        let mut is_open = false;
        while let Some(request) = link.incoming.recv().await {
            let is_opening = matches!(request.message, Request::OpenRoot { .. });
            let mut replies = Vec::new();
            if is_open || !is_opening {
                replies = catch_unwind(|| answer(&request.message)).unwrap_or_else(|panic| {
                    has_panicked.store(true, Ordering::Relaxed);
                    resume_unwind(panic)
                });
            }

            if is_opening && replies != [Reply::Working] {
                is_open = true;
                replies = vec![Reply::RootOpened];
            }

            for message in replies {
                let reply = Frame {
                    request_id: request.request_id,
                    message,
                };
                let is_working = reply.message == Reply::Working;
                let _ = link.outgoing.send(reply).await;

                if is_working {
                    tokio::spawn(keep_working(link.outgoing.clone(), request.request_id));
                }
            }
        }
    };

    let _ = tokio::join!(answering, carry);
}

/// Sends [`Reply::Working`] for `request_id` every 10 seconds until the connection ends.
async fn keep_working(outgoing: mpsc::Sender<Frame<Reply>>, request_id: u64) {
    loop {
        sleep(Duration::from_secs(10)).await;

        let reply = Frame {
            request_id,
            message: Reply::Working,
        };
        if outgoing.send(reply).await.is_err() {
            return;
        }
    }
}
