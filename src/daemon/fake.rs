//! Servers for tests, which run in the test's own process on temporary directories.

use std::{
    collections::{BTreeMap, VecDeque},
    fs,
    future::pending,
    path::PathBuf,
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, duplex, split},
    sync::{Notify, mpsc},
    task::JoinHandle,
};
use tokio_io_timeout::TimeoutReader;
use tokio_util::io::{InspectReader, InspectWriter};

use super::{registry::Registry, servers::Dial, syncs::Syncs};
use crate::{
    config::Config,
    protocol::{
        frame::Frame,
        hello::{ClientDetails, Role, ServerDetails, SessionId, greet_client, greet_server},
        message::{Reply, Request},
    },
    server::{self, ServeError},
    test_directory::TestDirectory,
    transport::{
        Connection,
        error::ConnectError,
        link::{Link, link},
    },
};

/// A client's state and configuration, and the servers that it can reach.
pub struct Network {
    directory: TestDirectory,
    hosts: Arc<Mutex<BTreeMap<String, Host>>>,
}

struct Host {
    condition: Condition,
    root: PathBuf,
    login_count: usize,
    served: Option<JoinHandle<Result<(), ServeError>>>,
    freeze: Arc<Notify>,
    /// The number of bytes from the client after which each of the next connections breaks.
    cuts: VecDeque<u64>,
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
    /// Up, with a server that opens the data root and then answers each request like this.
    Answers(fn(&Request) -> Vec<Reply>),
}

impl Network {
    /// Creates servers with these names, which are up and in the configuration.
    pub fn new(names: &[&str]) -> Self {
        let directory = TestDirectory::new();
        let hosts = names.iter().map(|name| {
            let root = directory.path().join(name);
            fs::create_dir(&root).unwrap();
            let host = Host {
                condition: Condition::Up,
                root,
                login_count: 0,
                served: None,
                freeze: Arc::default(),
                cuts: VecDeque::new(),
                change_count: Arc::default(),
                transferred: Arc::default(),
            };
            ((*name).to_owned(), host)
        });
        let network = Self {
            hosts: Arc::new(Mutex::new(hosts.collect())),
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

    fn config_path(&self) -> PathBuf {
        self.path("config.toml")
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
        let registry = Registry::open(self.path("syncs.json")).unwrap();
        Arc::new(Syncs::new(
            registry,
            self.config_path(),
            self.path("indexes"),
            self.dial(),
        ))
    }

    pub fn set(&self, name: &str, condition: Condition) {
        self.hosts.lock().unwrap().get_mut(name).unwrap().condition = condition;
    }

    /// Breaks each of the next connections after it has carried this number of bytes to the server.
    pub fn cut_after(&self, name: &str, cuts: &[u64]) {
        let mut hosts = self.hosts.lock().unwrap();
        hosts.get_mut(name).unwrap().cuts = cuts.iter().copied().collect();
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

    /// Makes the server of the open connection silent, as a lost network does.
    pub fn freeze(&self, name: &str) {
        self.hosts.lock().unwrap()[name].freeze.notify_one();
    }

    pub fn dial(&self) -> Dial {
        let hosts = Arc::clone(&self.hosts);
        Box::new(move |ssh, _| {
            // The destination comes before the remote command.
            let name = ssh.arguments[ssh.arguments.len() - 2].clone();
            let hosts = Arc::clone(&hosts);
            Box::pin(async move {
                let (stream, server) = duplex(1024);
                {
                    let mut hosts = hosts.lock().unwrap();
                    let host = hosts.get_mut(&name).unwrap();
                    host.login_count += 1;
                    match host.condition {
                        Condition::Up | Condition::Answers(_) => {}
                        Condition::Down => return Err(ConnectError::Closed(Default::default())),
                        Condition::RefusesLogins => {
                            return Err(ConnectError::LoginFailed(Default::default()));
                        }
                    }
                    let details = ServerDetails {
                        root: host.root.to_str().unwrap().to_owned(),
                        home: None,
                        is_sandboxed: true,
                    };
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
                    host.served = Some(tokio::spawn(async move {
                        if let Condition::Answers(answer) = condition {
                            serve_strangely(reader, writer, &details, answer).await;
                            return Ok(());
                        }
                        let mut served = pin!(server::serve(reader, writer, Ok(details)));
                        tokio::select! {
                            result = &mut served => result,
                            () = freeze.notified() => pending().await,
                        }
                    }));
                }
                let details = ClientDetails {
                    role: Role::Primary,
                    session: SessionId::random(),
                };
                let (reader, mut writer) = split(stream);
                let reader = Box::pin(TimeoutReader::new(reader));
                let greeting = greet_server(reader, &mut writer, &details).await;
                let greeting = greeting.map_err(|_| ConnectError::Closed(Default::default()))?;
                let (mut link, carry) = link(greeting.frames, writer);
                let (outgoing, mut requests) = mpsc::channel::<Frame<Request>>(1);
                let sent = std::mem::replace(&mut link.outgoing, outgoing);
                let count = Arc::clone(&hosts.lock().unwrap()[&name].change_count);
                tokio::spawn(async move {
                    while let Some(request) = requests.recv().await {
                        if let Request::Apply { .. } | Request::StartFile { .. } = request.message {
                            count.fetch_add(1, Ordering::Relaxed);
                        }
                        let _ = sent.send(request).await;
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

async fn serve_strangely(
    reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    details: &ServerDetails,
    answer: fn(&Request) -> Vec<Reply>,
) {
    let reader = Box::pin(TimeoutReader::new(reader));
    let greeting = greet_client(reader, &mut writer, details).await.unwrap();
    let (mut link, carry): (Link<Reply, Request>, _) = link(greeting.frames, writer);
    let answered = async {
        while let Some(request) = link.incoming.recv().await {
            let replies = match &request.message {
                Request::OpenRoot { .. } => vec![Reply::RootOpened],
                message => answer(message),
            };
            for message in replies {
                let reply = Frame {
                    request_id: request.request_id,
                    message,
                };
                let _ = link.outgoing.send(reply).await;
            }
        }
    };
    let _ = tokio::join!(answered, carry);
}
