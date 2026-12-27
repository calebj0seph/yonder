//! Servers for tests, which run in the test's own process on temporary directories.

use std::{
    collections::BTreeMap,
    fs,
    future::pending,
    path::PathBuf,
    pin::pin,
    sync::{Arc, Mutex},
};

use tempfile::TempDir;
use tokio::{
    io::{duplex, split},
    sync::Notify,
    task::JoinHandle,
};
use tokio_io_timeout::TimeoutReader;

use super::{registry::Registry, servers::Dial, syncs::Syncs};
use crate::{
    config::Config,
    protocol::hello::{ClientDetails, Role, ServerDetails, SessionId, greet_server},
    server::{self, ServeError},
    transport::{Connection, error::ConnectError, link::link},
};

/// A client's state and configuration, and the servers that it can reach.
pub struct Network {
    /// Each server shares it, because Windows deletes the directory only after the server has closed
    /// its handles.
    directory: Arc<TempDir>,
    hosts: Arc<Mutex<BTreeMap<String, Host>>>,
}

struct Host {
    condition: Condition,
    root: PathBuf,
    login_count: usize,
    served: Option<JoinHandle<Result<(), ServeError>>>,
    freeze: Arc<Notify>,
}

#[derive(Clone, Copy)]
pub enum Condition {
    Up,
    Down,
    RefusesLogins,
}

impl Network {
    /// Creates servers with these names, which are up and in the configuration.
    pub fn new(names: &[&str]) -> Self {
        let directory = Arc::new(tempfile::tempdir().unwrap());
        let hosts = names.iter().map(|name| {
            let root = directory.path().join(name);
            fs::create_dir(&root).unwrap();
            let host = Host {
                condition: Condition::Up,
                root,
                login_count: 0,
                served: None,
                freeze: Arc::default(),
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
    pub fn syncs(&self) -> Syncs {
        let registry = Registry::open(self.path("syncs.json")).unwrap();
        Syncs::new(
            registry,
            self.config_path(),
            self.path("indexes"),
            self.dial(),
        )
    }

    pub fn set(&self, name: &str, condition: Condition) {
        self.hosts.lock().unwrap().get_mut(name).unwrap().condition = condition;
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
        let directory = Arc::clone(&self.directory);
        Box::new(move |ssh, _| {
            // The destination comes before the remote command.
            let name = ssh.arguments[ssh.arguments.len() - 2].clone();
            let hosts = Arc::clone(&hosts);
            let directory = Arc::clone(&directory);
            Box::pin(async move {
                let (stream, server) = duplex(1024);
                {
                    let mut hosts = hosts.lock().unwrap();
                    let host = hosts.get_mut(&name).unwrap();
                    host.login_count += 1;
                    match host.condition {
                        Condition::Up => {}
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
                    let freeze = Arc::clone(&host.freeze);
                    host.served = Some(tokio::spawn(async move {
                        let _directory = directory;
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
                let greeting = greet_server(reader, &mut writer, &details).await.unwrap();
                let (link, carry) = link(greeting.frames, writer);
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
