//! The control socket as a named pipe.

use std::{
    io,
    path::Path,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use futures_util::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::windows::named_pipe::{ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions},
    sync::{Mutex, OwnedMutexGuard},
};
use winsafe::co;

use crate::windows::{
    current_user,
    security::{
        convert_string_security_descriptor_to_security_descriptor, create_first_pipe_instance,
    },
};

/// Maximum number of commands that can be connected concurrently. Windows allows no higher limit.
const INSTANCES: usize = 254;

/// Maximum bytes passed in a single write to a pipe instance. Windows keeps each instance's buffer as large
/// as its largest write, and the daemon keeps every instance open.
const MAX_WRITE_LENGTH: usize = 64 * 1024;

pub type ClientStream = NamedPipeClient;

/// The daemon's end of a pipe connection. Dropping it releases the pipe instance for another command.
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

/// Listener that holds all pipe instances Windows allows.
///
/// Another program running as the same user could create an instance of its own as soon as we closed one. We
/// therefore keep all [`INSTANCES`] open until the listener is dropped and reuse each one.
pub struct Listener(FuturesUnordered<BoxFuture<'static, NextClient>>);

/// A locked pipe instance together with the result of waiting for a client to connect.
type NextClient = (OwnedMutexGuard<NamedPipeServer>, io::Result<()>);

impl Listener {
    /// Creates all pipe instances at `address`, failing if another program already holds an instance.
    pub fn bind(address: &str) -> io::Result<Self> {
        // Grant full access to the current user and none to anyone else, because the default descriptor
        // would let every user read from the pipe.
        let rules = format!("D:P(A;;GA;;;{})", current_user()?);
        let rules = convert_string_security_descriptor_to_security_descriptor(&rules)?;

        let mut options = ServerOptions::new();
        options.max_instances(INSTANCES);
        // The first instance sets the security descriptor and instance limit for the whole pipe.
        let mut instances = vec![create_first_pipe_instance(
            options.clone(),
            address,
            &rules,
        )?];

        // Creating all remaining slots ensures that if another program raced us and created an instance, the
        // final iteration fails.
        for _ in 1..INSTANCES {
            instances.push(options.create(address)?);
        }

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

/// Waits until the daemon drops the previous [`ServerStream`], disconnects the pipe, and waits for the next
/// client.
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

/// Returns a random pipe name, because every user can list pipe names and pre-create a predictable name.
pub fn address(_state_directory: &Path) -> io::Result<String> {
    Ok(format!(r"\\.\pipe\yonder-{}", super::random_hex()?))
}

/// Connects using Tokio's named pipe client, which prevents the server at the other end from impersonating
/// the current user.
pub async fn connect(address: &str) -> io::Result<ClientStream> {
    loop {
        match ClientOptions::new().open(address) {
            // All pipe instances are currently in use by other commands.
            Err(error)
                if error.raw_os_error() == Some(co::ERROR::PIPE_BUSY.raw().cast_signed()) =>
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            result => return result,
        }
    }
}
