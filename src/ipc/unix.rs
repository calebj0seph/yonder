//! The control socket as a Unix socket.

use std::{fs, io, os::unix::net::SocketAddr, path::Path};

use tokio::net::{UnixListener, UnixStream};

pub type ClientStream = UnixStream;
pub type ServerStream = UnixStream;

/// Unix socket listener. Only the current user can connect, because the socket lives in the state directory.
pub struct Listener(UnixListener);

impl Listener {
    pub fn bind(address: &str) -> io::Result<Self> {
        // Remove any stale socket file left behind by a previous daemon.
        let _ = fs::remove_file(address);
        UnixListener::bind(address).map(Self)
    }

    pub async fn accept(&mut self) -> io::Result<ServerStream> {
        self.0.accept().await.map(|(stream, _)| stream)
    }
}

/// Returns the socket path inside `state_directory`, or an error if the path exceeds the system's Unix
/// socket length limit or is not valid Unicode.
pub fn address(state_directory: &Path) -> io::Result<String> {
    let path = state_directory.join("daemon.sock");
    SocketAddr::from_pathname(&path).map_err(|_| {
        io::Error::other(format!(
            "the state directory path `{}` is too long for a Unix socket. Set `XDG_STATE_HOME` to a \
             shorter path",
            state_directory.display()
        ))
    })?;

    path.into_os_string()
        .into_string()
        .map_err(|_| io::Error::other("the state directory path is not valid Unicode"))
}

pub async fn connect(address: &str) -> io::Result<ClientStream> {
    UnixStream::connect(address).await
}
