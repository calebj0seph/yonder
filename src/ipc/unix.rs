//! The control socket as a Unix socket.

use std::{fs, io, path::Path};

use tokio::net::{UnixListener, UnixStream};

pub type ClientStream = UnixStream;
pub type ServerStream = UnixStream;

/// Only the current user can connect, because the socket is in the state directory.
pub struct Listener(UnixListener);

impl Listener {
    pub fn bind(address: &str) -> io::Result<Self> {
        // The last daemon leaves its socket file behind.
        let _ = fs::remove_file(address);
        UnixListener::bind(address).map(Self)
    }

    pub async fn accept(&mut self) -> io::Result<ServerStream> {
        self.0.accept().await.map(|(stream, _)| stream)
    }
}

pub fn address(state_directory: &Path) -> io::Result<String> {
    let path = state_directory.join("daemon.sock").into_os_string();
    path.into_string()
        .map_err(|_| io::Error::other("the path of the state directory is not valid Unicode"))
}

pub async fn connect(address: &str) -> io::Result<ClientStream> {
    UnixStream::connect(address).await
}
