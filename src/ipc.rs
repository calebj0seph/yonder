//! The control socket, through which commands talk to the client daemon.
//!
//! It is a named pipe on Windows and a Unix socket elsewhere. Both sides send lines of JSON. The
//! daemon starts with a [`Greeting`], which the command answers with a [`Proof`]. The daemon then
//! answers one [`Request`] after another.
//!
//! The endpoint file, the greeting, the proof and [`Request::Stop`] must stay the same in every
//! build, so that a command can replace a daemon from any other build.
//!
//! Only the current user can connect to the daemon. In the other direction, another user could
//! wait for the daemon to crash and then create a pipe with the same name. The daemon therefore
//! writes a new secret to the endpoint file, which only the current user can read, and repeats it
//! in the greeting. A command sends nothing until it has compared the two.
//!
//! A sandbox can keep a program of the same user away from the private files of Yonder, and still let
//! it connect. The endpoint file therefore has another secret, which only a command sends, and the
//! daemon answers nothing without it.

use std::{
    fs::{self, File},
    io::{self, Write},
    path::Path,
};

use futures_util::{SinkExt, StreamExt};
use interprocess::local_socket::{
    GenericFilePath, ListenerOptions, ToFsName, tokio::Listener, tokio::Stream,
    traits::tokio::Listener as _,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::{Framed, LinesCodec};

pub mod exec;
pub mod flush;
#[cfg(unix)]
#[path = "ipc/unix.rs"]
mod platform;
#[cfg(windows)]
#[path = "ipc/windows.rs"]
mod platform;
pub mod sync;
#[cfg(test)]
mod tests;

pub use platform::ClientStream;

/// Bounds the memory that a program which only pretends to be the daemon can make a command use, and
/// the length of a request. The real daemon can send longer lines, such as the paths of many files.
const MAX_LINE_LENGTH: usize = 1024 * 1024;

/// Where the daemon listens, and what each side has to know.
#[derive(Serialize, Deserialize)]
pub struct Endpoint {
    address: String,
    /// What the daemon sends to anyone who connects.
    secret: String,
    command_secret: String,
}

/// The first line that the daemon sends on a connection.
#[derive(Serialize, Deserialize)]
struct Greeting {
    secret: String,
    /// The daemon's [`crate::BUILD`].
    build: String,
}

/// The first line that a command sends on a connection.
#[derive(Serialize, Deserialize)]
struct Proof {
    command_secret: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Request {
    /// Asks for the daemon's [`Status`].
    Status,
    /// Ends the daemon. The connection closes when the next daemon can start.
    Stop,
    Sync(sync::SyncRequest),
    /// Runs a program on a server. The connection then carries [frames](exec::Frames) and no more lines.
    Exec(exec::ExecRequest),
    /// Says that the command has the answer to its last request. The daemon answers with nothing (`null`),
    /// so that the command knows that this has arrived.
    Received,
}

/// What the daemon says about itself.
#[derive(Debug, Serialize, Deserialize)]
pub struct Status {
    pub process_id: u32,
    pub uptime_seconds: u64,
}

impl Endpoint {
    /// Chooses an address in the state directory, or a random one where addresses are global.
    pub fn new(state_directory: &Path) -> io::Result<Self> {
        Ok(Self {
            address: platform::address(state_directory)?,
            secret: random_hex()?,
            command_secret: random_hex()?,
        })
    }

    /// Reads the file that the last daemon wrote.
    pub fn read(path: &Path) -> io::Result<Self> {
        Ok(serde_json::from_slice(&fs::read(path)?)?)
    }

    /// Writes the file, which must not exist yet. It must be in a directory that only the current
    /// user can access.
    pub fn write(&self, path: &Path) -> io::Result<()> {
        // Another account could still have an older file open.
        File::create_new(path)?.write_all(&serde_json::to_vec(self)?)
    }

    /// Starts to listen. Only the current user can connect.
    pub fn listen(&self) -> io::Result<Listener> {
        let name = self.address.as_str().to_fs_name::<GenericFilePath>()?;
        platform::restrict(ListenerOptions::new().name(name))?.create_tokio()
    }

    /// Greets a program that has connected to the daemon, and waits for its proof that it is a command of
    /// the current user.
    pub async fn greet(&self, connection: &mut Connection<Stream>) -> io::Result<()> {
        let greeting = Greeting {
            secret: self.secret.clone(),
            build: crate::BUILD.to_owned(),
        };
        connection.send(&greeting).await?;
        let proof: Option<Proof> = connection.receive().await?;
        if proof.is_some_and(|proof| proof.command_secret == self.command_secret) {
            Ok(())
        } else {
            Err(io::Error::other("it does not know the secret of commands"))
        }
    }

    /// Connects to the daemon that wrote the endpoint file, and returns the build in its greeting.
    ///
    /// The wait has no time limit, so the caller sets one.
    pub async fn connect(&self) -> io::Result<(Connection<ClientStream>, String)> {
        let mut connection = Connection::new(platform::connect(&self.address).await?);
        let greeting: Greeting = connection
            .receive()
            .await?
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        if greeting.secret != self.secret {
            return Err(io::Error::other("another program answered"));
        }
        let command_secret = self.command_secret.clone();
        connection.send(&Proof { command_secret }).await?;
        *connection.0.codec_mut() = LinesCodec::new();
        Ok((connection, greeting.build))
    }
}

/// Waits for the next command.
pub async fn accept(listener: &Listener) -> io::Result<Connection<Stream>> {
    listener.accept().await.map(Connection::new)
}

/// One end of a connection between a command and the daemon.
pub struct Connection<S>(Framed<S, LinesCodec>);

impl<S: AsyncRead + AsyncWrite + Unpin> Connection<S> {
    fn new(stream: S) -> Self {
        let codec = LinesCodec::new_with_max_length(MAX_LINE_LENGTH);
        Self(Framed::new(stream, codec))
    }

    pub async fn send(&mut self, message: &impl Serialize) -> io::Result<()> {
        self.send_line(serde_json::to_string(message)?).await
    }

    /// Sends a message that is JSON already.
    pub async fn send_line(&mut self, line: String) -> io::Result<()> {
        self.0.send(line).await.map_err(io::Error::other)
    }

    /// Waits for the next message. It returns `None` when the other side has closed the connection.
    pub async fn receive<T: DeserializeOwned>(&mut self) -> io::Result<Option<T>> {
        let Some(line) = self.0.next().await else {
            return Ok(None);
        };
        let line = line.map_err(io::Error::other)?;
        Ok(Some(serde_json::from_str(&line)?))
    }
}

pub fn random_hex() -> io::Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes)?;
    Ok(format!("{:032x}", u128::from_ne_bytes(bytes)))
}
