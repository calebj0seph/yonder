//! The control socket as a named pipe.

use std::{
    io,
    num::NonZeroU8,
    path::Path,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use futures_util::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use interprocess::os::windows::{
    named_pipe::{PipeListenerOptions, pipe_mode::Bytes},
    security_descriptor::SecurityDescriptor,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::windows::named_pipe::{ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions},
    sync::{Mutex, OwnedMutexGuard},
};
use widestring::U16CString;
use winsafe::co;

use crate::windows::current_user;

/// How many commands can be connected at the same time. Windows allows no higher limit.
const INSTANCES: NonZeroU8 = NonZeroU8::new(254).unwrap();

/// The most that one write passes on to an instance. Each instance keeps buffers as large as its largest
/// writes, and the daemon keeps every instance.
const MAX_WRITE_LENGTH: usize = 64 * 1024;

pub type ClientStream = NamedPipeClient;

/// The daemon's end of a connection. Dropping it makes the instance of the pipe free for another command.
pub struct ServerStream(OwnedMutexGuard<NamedPipeServer>);

impl AsyncRead for ServerStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_read(context, buffer)
    }
}

impl AsyncWrite for ServerStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let piece = &bytes[..bytes.len().min(MAX_WRITE_LENGTH)];
        Pin::new(&mut *self.0).poll_write(context, piece)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_shutdown(context)
    }
}

/// Every instance of the pipe that Windows allows.
///
/// Another program of the same user could add an instance of its own as soon as we close one. We therefore
/// keep all of them open until the listener is dropped, and use each one again.
pub struct Listener(FuturesUnordered<BoxFuture<'static, NextClient>>);

/// An instance, and whether a client has connected to it.
type NextClient = (OwnedMutexGuard<NamedPipeServer>, io::Result<()>);

impl Listener {
    /// Fails when another program has an instance of the pipe.
    pub fn bind(address: &str) -> io::Result<Self> {
        // Gives all access to the current user and none to anyone else. The default would let every user
        // read from the pipe.
        let rules = format!("D:P(A;;GA;;;{})", current_user()?);
        let rules = U16CString::from_str(rules).map_err(io::Error::other)?;
        // Tokio can set the rules of a pipe only in unsafe code. The first instance sets the rules and the
        // limit for all of them, so it comes from `interprocess`.
        let first = PipeListenerOptions::new()
            .path(address)
            .instance_limit(Some(INSTANCES))
            .security_descriptor(Some(SecurityDescriptor::deserialize(&rules)?))
            .create_duplex::<Bytes>()?;
        let create = || {
            ServerOptions::new()
                .max_instances(INSTANCES.get().into())
                .create(address)
        };
        let mut instances = (1..INSTANCES.get())
            .map(|_| create())
            .collect::<io::Result<Vec<_>>>()?;
        // The last instance takes the place of the first. If another program is quicker, this fails.
        drop(first);
        instances.push(create()?);
        let waiting = instances.into_iter().map(|instance| {
            let instance = Arc::new(Mutex::new(instance));
            async { wait_for_client(instance.lock_owned().await).await }.boxed()
        });
        Ok(Self(waiting.collect()))
    }

    pub async fn accept(&mut self) -> io::Result<ServerStream> {
        let (instance, connected) = self.0.next().await.expect("each instance is used again");
        let used = Arc::clone(OwnedMutexGuard::mutex(&instance));
        self.0.push(use_again(used).boxed());
        connected.map(|()| ServerStream(instance))
    }
}

/// Waits until the last client no longer needs the instance, and then for the next client.
async fn use_again(instance: Arc<Mutex<NamedPipeServer>>) -> NextClient {
    let instance = instance.lock_owned().await;
    match instance.disconnect() {
        Ok(()) => wait_for_client(instance).await,
        Err(error) => (instance, Err(error)),
    }
}

async fn wait_for_client(instance: OwnedMutexGuard<NamedPipeServer>) -> NextClient {
    let connected = instance.connect().await;
    (instance, connected)
}

/// Returns a random name, because every user can see the names of pipes and create a pipe with a
/// name that they expect.
pub fn address(_state_directory: &Path) -> io::Result<String> {
    Ok(format!(r"\\.\pipe\yonder-{}", super::random_hex()?))
}

/// Connects with Tokio's client, which keeps the program at the other end from acting as the current user.
pub async fn connect(address: &str) -> io::Result<ClientStream> {
    loop {
        match ClientOptions::new().open(address) {
            // Other commands use every instance.
            Err(error)
                if error.raw_os_error() == Some(co::ERROR::PIPE_BUSY.raw().cast_signed()) =>
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            result => return result,
        }
    }
}
