//! A TCP line to the SSH server that a test can slow down or cut.

use std::{
    io::{self, Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

/// Forwards every connection to the SSH server.
pub struct Line {
    pub port: String,
    connections: Arc<Mutex<Vec<Arc<TcpConnection>>>>,
    /// Limit of the next connections.
    limit: Arc<AtomicUsize>,
}

impl Line {
    pub fn to(server_port: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port().to_string();
        let connections = Arc::<Mutex<Vec<_>>>::default();

        let limit = Arc::new(AtomicUsize::new(usize::MAX));

        let line = Self {
            port,
            connections: Arc::clone(&connections),
            limit: Arc::clone(&limit),
        };
        let server = format!("127.0.0.1:{server_port}");
        thread::spawn(move || {
            for client in listener.incoming() {
                let ends = [client.unwrap(), TcpStream::connect(&server).unwrap()];
                let connection = TcpConnection::carry(ends, limit.load(Ordering::Relaxed));
                connections.lock().unwrap().push(connection);
            }
        });
        line
    }

    /// Cuts each connection that opens after this once the client has sent `limit` bytes over it.
    pub fn set_limit(&self, limit: usize) {
        self.limit.store(limit, Ordering::Relaxed);
    }

    pub fn count(&self) -> usize {
        self.connections.lock().unwrap().len()
    }

    /// Waits for the connection with this number, counted from 0.
    pub fn connection(&self, number: usize) -> Arc<TcpConnection> {
        wait_until("a connection opens", || self.count() > number);
        Arc::clone(&self.connections.lock().unwrap()[number])
    }
}

pub struct TcpConnection {
    ends: [TcpStream; 2],
    /// Number of bytes that the client has sent to the server.
    sent: AtomicUsize,
    /// Value of `sent` at which the connection is cut.
    limit: usize,
    is_slow: AtomicBool,
    is_closed: AtomicBool,
}

impl TcpConnection {
    fn carry(ends: [TcpStream; 2], limit: usize) -> Arc<Self> {
        let connection = Arc::new(Self {
            ends,
            sent: AtomicUsize::default(),
            limit,
            is_slow: AtomicBool::default(),
            is_closed: AtomicBool::default(),
        });

        for is_to_server in [true, false] {
            let connection = Arc::clone(&connection);
            thread::spawn(move || {
                // Either direction ends with an error when the other one has closed both ends.
                let _ = connection.forward(is_to_server);
                connection.cut();
            });
        }
        connection
    }

    fn forward(&self, is_to_server: bool) -> io::Result<()> {
        let [client, server] = &self.ends;
        let (mut from, mut to) = if is_to_server {
            (client, server)
        } else {
            (server, client)
        };

        let mut buffer = [0; 16 * 1024];
        loop {
            let length = from.read(&mut buffer)?;
            if length == 0 {
                return Ok(());
            }
            // About 600 KiB/s, which is enough to keep the connection alive.
            if self.is_slow.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(25));
            }

            to.write_all(&buffer[..length])?;
            if is_to_server {
                let sent = self.sent.fetch_add(length, Ordering::Relaxed) + length;
                if sent >= self.limit {
                    return Ok(());
                }
            }
        }
    }

    pub fn set_slow(&self, is_slow: bool) {
        self.is_slow.store(is_slow, Ordering::Relaxed);
    }

    fn cut(&self) {
        for end in &self.ends {
            let _ = end.shutdown(Shutdown::Both);
        }
        self.is_closed.store(true, Ordering::Relaxed);
    }

    pub fn wait_until_sent(&self, length: usize) {
        wait_until("the connection carries the file", || {
            self.sent.load(Ordering::Relaxed) >= length
        });
    }

    pub fn wait_until_closed(&self) {
        wait_until("the connection closes", || {
            self.is_closed.load(Ordering::Relaxed)
        });
    }
}

#[track_caller]
pub fn wait_until(what: &str, is_true: impl Fn() -> bool) {
    let started = Instant::now();
    while !is_true() {
        assert!(started.elapsed() < Duration::from_secs(60), "{what}: never");
        thread::sleep(Duration::from_millis(20));
    }
}
