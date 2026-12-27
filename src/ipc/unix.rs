//! The control socket as a Unix socket.

use std::{io, path::Path};

use interprocess::{local_socket::ListenerOptions, os::unix::local_socket::ListenerOptionsExt};
use tokio::net::UnixStream;

pub type ClientStream = UnixStream;

pub fn address(state_directory: &Path) -> io::Result<String> {
    let path = state_directory.join("daemon.sock").into_os_string();
    path.into_string()
        .map_err(|_| io::Error::other("the path of the state directory is not valid Unicode"))
}

pub fn restrict(options: ListenerOptions<'_>) -> io::Result<ListenerOptions<'_>> {
    // A daemon that crashed leaves its socket file behind.
    Ok(options.mode(0o600).try_overwrite(true))
}

pub async fn connect(address: &str) -> io::Result<ClientStream> {
    UnixStream::connect(address).await
}
