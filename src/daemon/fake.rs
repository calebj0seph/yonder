//! Servers for tests, which run in the test's own process on temporary directories, and a watcher that
//! reports what a test says.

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

/// A client's state and configuration, and the servers that it can reach.
///
/// Dropping this fails the test if a server's answer has panicked. Only the task of that server would otherwise
/// end, which looks like a lost connection.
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

/// The directories that are watched, and what the next attempt to watch one gives.
#[derive(Clone, Default)]
pub struct FakeWatchers(Arc<Mutex<Watched>>);

#[derive(Default)]
struct Watched {
    /// By number, because the next daemon can watch a directory before the last one has stopped.
    running: BTreeMap<usize, (PathBuf, OnNotice)>,
    /// The number of times that a watch started.
    start_count: usize,
    error: Option<WatchError>,
}

/// Longer than any test.
const NEVER: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);

/// Says for which request to do something, and what.
type Before = (fn(&Request) -> bool, Box<dyn FnOnce() + Send>);

struct Host {
    condition: Condition,
    root: PathBuf,
    /// `None` when the server hides it.
    boot_id: Option<String>,
    login_count: usize,
    served: Option<JoinHandle<Result<(), ServeError>>>,
    freeze: Arc<Notify>,
    /// The number of bytes from the client after which each of the next connections breaks.
    cuts: VecDeque<u64>,
    /// What happens before a request of this kind leaves the client.
    before: Option<Before>,
    /// What no file that goes to the server may contain, and the path of the first one that did.
    forbidden: Option<&'static [u8]>,
    leak: Arc<Mutex<Option<String>>>,
    /// How long each request is on its way, also after the client has closed the connection.
    delay: Duration,
    /// Whether requests to delete a sync wait on their way, while later ones overtake them.
    holds_deletions: watch::Sender<bool>,
    /// The number of requests that could change files, over all connections.
    change_count: Arc<AtomicUsize>,
    /// The number of bytes in both directions, over all connections.
    transferred: Arc<AtomicU64>,
}

#[derive(Clone, Copy)]
pub enum Condition {
    Up,
    Down,
    RefusesLogins,
    /// A login ends without an answer after 15 seconds.
    Hangs,
    /// Up, with a server that opens the data root and then answers each request like this. After
    /// [`Reply::Working`], it sends the same again and again. A check of the open data root succeeds, unless this
    /// answers it with [`Reply::Working`].
    Answers(fn(&Request) -> Vec<Reply>),
}

impl Network {
    /// Creates servers with these names, which are up and in the configuration.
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

    /// Writes a configuration that holds only these servers.
    pub fn configure(&self, names: &[&str]) {
        let servers = names.iter().map(|name| {
            format!("[servers.{name}]\ndestination = \"{name}\"\nroot = \"/srv/yonder\"\n")
        });
        fs::write(self.config_path(), servers.collect::<String>()).unwrap();
    }

    /// Lets every server in the configuration have this many connections for large files.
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

    /// Returns a path in a directory that ends with the test. A server's name leads to its data
    /// root.
    pub fn path(&self, path: &str) -> PathBuf {
        self.directory.path().join(path)
    }

    /// Starts a daemon's part that manages syncs, with the registry that the last one left.
    pub fn syncs(&self) -> Arc<Syncs> {
        self.syncs_with(self.watchers.start())
    }

    /// As [`syncs`](Self::syncs), with the regular check, which would otherwise hide a change that nobody
    /// noticed.
    pub fn syncs_with_check(&self, interval: Duration) -> Arc<Syncs> {
        self.start_syncs(self.watchers.start(), interval, no_helper())
    }

    /// As [`syncs`](Self::syncs), with servers that have the helper of `yonder exec`.
    pub fn syncs_with_helper(&self, dial_helper: DialHelper) -> Arc<Syncs> {
        self.start_syncs(self.watchers.start(), NEVER, dial_helper)
    }

    /// As [`syncs`](Self::syncs), with another watcher.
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

    /// Returns the servers of another client.
    pub fn servers(&self) -> Servers {
        let registry = Registry::open(self.path("client/other-syncs.json")).unwrap();
        Servers::new(registry, self.config_path(), self.dial(), no_helper())
    }

    pub fn set(&self, name: &str, condition: Condition) {
        self.hosts.lock().unwrap().get_mut(name).unwrap().condition = condition;
    }

    /// Makes the later connections reach another machine, or one that hides its boot ID.
    pub fn set_boot_id(&self, name: &str, boot_id: Option<&str>) {
        self.hosts.lock().unwrap().get_mut(name).unwrap().boot_id = boot_id.map(str::to_owned);
    }

    /// Breaks each of the next connections after it has carried this number of bytes to the server.
    pub fn cut_after(&self, name: &str, cuts: &[u64]) {
        let mut hosts = self.hosts.lock().unwrap();
        hosts.get_mut(name).unwrap().cuts = cuts.iter().copied().collect();
    }

    /// Does something once, right before the next request of a kind leaves the client.
    pub fn before(
        &self,
        name: &str,
        is_meant: fn(&Request) -> bool,
        action: impl FnOnce() + Send + 'static,
    ) {
        let mut hosts = self.hosts.lock().unwrap();
        hosts.get_mut(name).unwrap().before = Some((is_meant, Box::new(action)));
    }

    /// Looks for this in the path and the content of every file that leaves the client.
    pub fn forbid(&self, name: &str, forbidden: &'static [u8]) {
        let mut hosts = self.hosts.lock().unwrap();
        hosts.get_mut(name).unwrap().forbidden = Some(forbidden);
    }

    /// Returns where something forbidden was found.
    pub fn leak(&self, name: &str) -> Option<String> {
        let leak = Arc::clone(&self.hosts.lock().unwrap()[name].leak);
        leak.lock().unwrap().clone()
    }

    /// Sets the size of the largest file for which the disk has room, or `None` for all.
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

    /// Forgets the action of [`before`](Self::before), if it has not happened.
    pub fn cancel_before(&self, name: &str) {
        self.hosts.lock().unwrap().get_mut(name).unwrap().before = None;
    }

    /// Holds up each request to delete a sync, until this is called with `false`.
    pub fn hold_deletions(&self, name: &str, is_held: bool) {
        let hosts = self.hosts.lock().unwrap();
        hosts[name].holds_deletions.send_replace(is_held);
    }

    /// Delays every request from now on.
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

    /// Ends the server process, and returns when it has gone.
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

    /// Ends the server process if there is one.
    pub async fn cut_if_connected(&self, name: &str) {
        let served = self.hosts.lock().unwrap()[name].served.is_some();
        if served {
            self.cut(name).await;
        }
    }

    /// Makes the server of the open connection silent, as a lost network does.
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
                let hangs = matches!(hosts.lock().unwrap()[&name].condition, Condition::Hangs);
                if hangs {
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
                    let details = server_details(&host.root, host.boot_id.as_deref());
                    let (reader, writer) = split(server);
                    let left = host.cuts.pop_front().unwrap_or(u64::MAX);
                    let count = |transferred: &Arc<AtomicU64>| {
                        let transferred = Arc::clone(transferred);
                        move |bytes: &[u8]| {
                            transferred.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                        }
                    };
                    let reader = InspectReader::new(reader.take(left), count(&host.transferred));
                    let writer = InspectWriter::new(writer, count(&host.transferred));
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
                let greeting = greet_server(reader, &mut writer, &details).await;
                let greeting = greeting.map_err(|_| ConnectError::Closed(Default::default()))?;
                let (mut link, carry) = link(greeting.frames, writer, ANSWER_QUEUE_LENGTH);
                let (outgoing, mut requests) = mpsc::channel::<Frame<Request>>(1);
                let sent = std::mem::replace(&mut link.outgoing, outgoing);
                let count = Arc::clone(&hosts.lock().unwrap()[&name].change_count);
                let (depart, mut on_the_way) = mpsc::unbounded_channel::<(_, Frame<Request>)>();
                let held = hosts.lock().unwrap()[&name].holds_deletions.subscribe();
                tokio::spawn(async move {
                    while let Some((at, request)) = on_the_way.recv().await {
                        sleep_until(at).await;
                        if *held.borrow() && matches!(request.message, Request::DeleteSync(_)) {
                            let (mut held, sent) = (held.clone(), sent.clone());
                            tokio::spawn(async move {
                                let _ = held.wait_for(|is_held| !is_held).await;
                                let _ = sent.send(request).await;
                            });
                            continue;
                        }
                        let _ = sent.send(request).await;
                    }
                });
                tokio::spawn(async move {
                    while let Some(request) = requests.recv().await {
                        if let Request::Apply { .. } | Request::StartFile { .. } = request.message {
                            count.fetch_add(1, Ordering::Relaxed);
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
                });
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

impl FakeWatchers {
    pub fn start(&self) -> StartWatcher {
        /// Ends the watch of a directory when it is dropped.
        struct Watching(FakeWatchers, usize);

        impl Watch for Watching {
            fn finish_new_watches(&mut self) {}
        }

        impl Drop for Watching {
            fn drop(&mut self) {
                self.0.0.lock().unwrap().running.remove(&self.1);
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
            Ok(Box::new(Watching(watchers.clone(), number)))
        })
    }

    /// Makes every later attempt fail, or work again.
    pub fn set_error(&self, error: Option<WatchError>) {
        self.0.lock().unwrap().error = error;
    }

    pub fn count(&self) -> usize {
        self.0.lock().unwrap().running.len()
    }

    pub fn start_count(&self) -> usize {
        self.0.lock().unwrap().start_count
    }

    /// Reports something to everyone who watches a directory.
    pub fn report(&self, notice: impl Fn() -> Notice) {
        for (_, on_notice) in self.0.lock().unwrap().running.values() {
            on_notice(notice());
        }
    }

    /// Reports something to who watches the directory with this name.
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

/// Returns where a request has something in a path or in a content.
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

/// Returns the function that connects to the helper on servers without one.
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
    let answered = async {
        let mut is_open = false;
        while let Some(request) = link.incoming.recv().await {
            let is_opening = matches!(request.message, Request::OpenRoot { .. });
            let mut replies = Vec::new();
            if is_open || !is_opening {
                let answered = catch_unwind(|| answer(&request.message));
                replies = answered.unwrap_or_else(|panic| {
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
                    let (outgoing, request_id) = (link.outgoing.clone(), request.request_id);
                    tokio::spawn(async move {
                        loop {
                            sleep(Duration::from_secs(10)).await;
                            let message = Reply::Working;
                            let reply = Frame {
                                request_id,
                                message,
                            };
                            if outgoing.send(reply).await.is_err() {
                                return;
                            }
                        }
                    });
                }
            }
        }
    };
    let _ = tokio::join!(answered, carry);
}
