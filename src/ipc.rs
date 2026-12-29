//! The control socket, through which commands talk to the client daemon.
//!
//! It is a named pipe on Windows and a Unix socket elsewhere. Both sides send lines of JSON:
//!
//! 1. The command sends a random challenge.
//! 2. The daemon answers with a [`Greeting`], which has a challenge of its own and a proof.
//! 3. The command checks the proof, and sends its own.
//! 4. The daemon checks the proof, and confirms it with an empty answer (`null`).
//! 5. The command sends one [`Request`] after another, and the daemon answers each.
//!
//! The daemon can give up on a slow command before the proof arrives. Without the confirmation, the command
//! would not notice and would lose its request.
//!
//! The endpoint file, these first messages and [`Request::Stop`] must stay the same in every build, so
//! that a command can replace a daemon from any other build.
//!
//! Only the current user can connect to the daemon. That is not enough, because a sandbox can keep a program
//! of the same user away from the private files of Yonder and still let it connect. Another program could also
//! wait for the daemon to crash and then listen at the same address. The daemon therefore writes a new random
//! key to the endpoint file, which is private, and each side proves that it knows the key.
//!
//! The key never goes over the connection. A proof is a hash with the key over both challenges and the side
//! that makes the proof, so it is of no use on another connection or to the other side.
//!
//! A program between a command and the daemon could pass the proofs on and then use the connection itself. No
//! other program can listen at the daemon's address while the daemon runs. The Unix socket is in the private
//! state directory, and on Windows the daemon owns every instance of the pipe.
//!
//! All of this relies on the other program being unable to read or change the state directory. On Unix, a
//! program that can rename or delete files there could put its own socket in the place of the daemon's and
//! pass everything on. We do not defend against that, because such a program could as well replace the list of
//! syncs.

use std::{
    fs::{self, File},
    io::{self, Write},
    path::Path,
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    time::timeout,
};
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

#[cfg(unix)]
pub use platform::address;
pub use platform::{ClientStream, Listener, ServerStream};

/// Bounds the memory that a program which only pretends to be the daemon can make a command use, and
/// the length of a request. The real daemon can send longer lines, such as the paths of many files.
const MAX_LINE_LENGTH: usize = 1024 * 1024;

/// The longest wait for the proof of a program that has connected. Such programs could otherwise use up the
/// connections. A command that is too slow connects again.
const PROOF_TIME_LIMIT: Duration = Duration::from_millis(250);

/// Where the daemon listens, and the key that the daemon and the commands share.
#[derive(Serialize, Deserialize)]
pub struct Endpoint {
    address: String,
    key: [u8; 32],
}

type Challenge = [u8; 32];

/// The daemon's answer to the challenge of a command.
#[derive(Serialize, Deserialize)]
struct Greeting {
    challenge: Challenge,
    proof: [u8; 32],
    /// The daemon's [`crate::BUILD`].
    build: String,
}

/// Who makes a proof.
#[derive(Clone, Copy)]
enum Side {
    Daemon,
    Command,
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
            key: random_bytes()?,
        })
    }

    /// Reads the file that the last daemon wrote.
    pub fn read(path: &Path) -> io::Result<Self> {
        Ok(serde_json::from_slice(&fs::read(path)?)?)
    }

    /// Writes the file, which must not exist yet. It must be in a directory that only the current
    /// user can access.
    pub fn write(&self, path: &Path) -> io::Result<()> {
        let mut options = File::options();
        // Another account could still have an older file open.
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        options.open(path)?.write_all(&serde_json::to_vec(self)?)
    }

    /// Starts to listen. Only the current user can connect.
    pub fn listen(&self) -> io::Result<Listener> {
        Listener::bind(&self.address)
    }

    /// Proves to a program that has connected that this is the daemon, waits for the proof that the
    /// program is a command of the current user, and confirms it.
    pub async fn greet(&self, connection: &mut Connection<ServerStream>) -> io::Result<()> {
        timeout(PROOF_TIME_LIMIT, self.exchange_proofs(connection)).await??;
        connection.send(&()).await
    }

    async fn exchange_proofs(&self, connection: &mut Connection<ServerStream>) -> io::Result<()> {
        let theirs = connection.receive().await?;
        let theirs: Challenge = theirs.ok_or(io::ErrorKind::UnexpectedEof)?;
        let ours = random_bytes()?;
        let greeting = Greeting {
            challenge: ours,
            proof: self.proof(Side::Daemon, &theirs, &ours).into(),
            build: crate::BUILD.to_owned(),
        };
        connection.send(&greeting).await?;
        let proof = connection.receive().await?;
        let proof: [u8; 32] = proof.ok_or(io::ErrorKind::UnexpectedEof)?;
        if self.proof(Side::Command, &theirs, &ours) == proof {
            Ok(())
        } else {
            Err(wrong_proof())
        }
    }

    /// Connects to whatever listens at the address, without any proof.
    pub async fn open(&self) -> io::Result<Connection<ClientStream>> {
        platform::connect(&self.address).await.map(Connection::new)
    }

    /// Connects to the daemon that wrote the endpoint file, and returns the build in its greeting.
    ///
    /// The wait has no time limit, so the caller sets one.
    pub async fn connect(&self) -> io::Result<(Connection<ClientStream>, String)> {
        let mut connection = self.open().await?;
        let ours = random_bytes()?;
        connection.send(&ours).await?;
        let greeting = connection.receive().await?;
        let greeting: Greeting = greeting.ok_or(io::ErrorKind::UnexpectedEof)?;
        let theirs = greeting.challenge;
        if self.proof(Side::Daemon, &ours, &theirs) != greeting.proof {
            return Err(wrong_proof());
        }
        let proof = self.proof(Side::Command, &ours, &theirs);
        connection.send(proof.as_bytes()).await?;
        let confirmed: Option<()> = connection.receive().await?;
        confirmed.ok_or(io::ErrorKind::UnexpectedEof)?;
        *connection.0.codec_mut() = LinesCodec::new();
        Ok((connection, greeting.build))
    }

    /// Returns the proof that a side of a connection knows the key. Comparing it takes the same time for every
    /// wrong proof.
    fn proof(&self, side: Side, command: &Challenge, daemon: &Challenge) -> blake3::Hash {
        let side: &[u8] = match side {
            Side::Daemon => b"daemon",
            Side::Command => b"command",
        };
        blake3::keyed_hash(&self.key, &[command, daemon, side].concat())
    }
}

fn wrong_proof() -> io::Error {
    let message = "the program at the other end does not know the key";
    io::Error::new(io::ErrorKind::PermissionDenied, message)
}

/// Waits for the next command.
pub async fn accept(listener: &mut Listener) -> io::Result<Connection<ServerStream>> {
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
    Ok(format!("{:032x}", u128::from_ne_bytes(random_bytes()?)))
}

fn random_bytes<const LENGTH: usize>() -> io::Result<[u8; LENGTH]> {
    let mut bytes = [0; LENGTH];
    getrandom::fill(&mut bytes)?;
    Ok(bytes)
}
