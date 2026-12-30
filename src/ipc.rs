//! Control socket through which commands talk to the client daemon.
//!
//! It is a named pipe on Windows and a Unix socket elsewhere. Both sides send lines of JSON:
//!
//! 1. The command sends a random challenge.
//! 2. The daemon replies with a [`Greeting`] containing its own challenge and a proof.
//! 3. The command checks that proof and sends its own.
//! 4. The daemon checks the command's proof and confirms it with an empty reply (`null`).
//! 5. The command sends [`Request`] messages one after another, and the daemon replies to each.
//!
//! The daemon can time out a slow command before the command's proof arrives. Without the confirmation in
//! step 4, the command would not notice and would lose its request.
//!
//! The endpoint file, this handshake and [`Request::Stop`] must stay the same in every build, so that a
//! command can replace a daemon from any other build.
//!
//! Only the current user can connect to the daemon, but that is not enough on its own. A sandbox can block
//! another program running as the same user from reading Yonder's private files while still letting it
//! connect, and another program could wait for the daemon to crash and then listen at the same address. The
//! daemon therefore writes a fresh random key to the private endpoint file, and each side proves that it
//! knows the key.
//!
//! The key is never sent over the connection. Each proof is a keyed hash over both challenges and the side
//! producing the proof, so it cannot be reused on another connection or by the other side.
//!
//! A program sitting between a command and the daemon could relay the proofs and then take over the
//! connection, so we prevent any other program from listening at the daemon's address while the daemon is
//! running. The Unix socket lives in the private state directory, and on Windows the daemon owns every
//! instance of the pipe.
//!
//! All of this relies on other programs being unable to read or modify the state directory. On Unix, a
//! program that can rename or delete files there could replace the daemon's socket with its own and relay
//! everything. We do not defend against that, because such a program could equally replace the list of syncs.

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

/// Maximum line length for client requests and for unauthenticated replies from a peer. This bounds the
/// memory a program pretending to be the daemon can make a command allocate. Once authenticated, the real
/// daemon can send longer lines, such as lists of many file paths.
const MAX_LINE_LENGTH: usize = 1024 * 1024;

/// Maximum time the daemon waits for a connecting program to finish the handshake. Without this limit,
/// stalled peers could use up the available connections. A command that is too slow reconnects.
const PROOF_TIME_LIMIT: Duration = Duration::from_millis(250);

/// Address where the daemon listens and the secret key shared between the daemon and commands.
#[derive(Serialize, Deserialize)]
pub struct Endpoint {
    address: String,
    key: [u8; 32],
}

type Challenge = [u8; 32];

/// The daemon's reply to a command's initial challenge.
#[derive(Serialize, Deserialize)]
struct Greeting {
    challenge: Challenge,
    proof: [u8; 32],
    /// The daemon's [`crate::BUILD`].
    build: String,
}

/// Which side of the connection is producing a proof.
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

    /// Stops the daemon. The daemon closes the connection once the next daemon can start.
    Stop,

    Sync(sync::SyncRequest),

    /// Runs a program on a server. After this request, the connection switches from JSON lines to
    /// [frames](exec::Frames).
    Exec(exec::ExecRequest),

    /// Confirms that the command received the reply to its last request. The daemon replies with `null` so
    /// the command knows the confirmation arrived.
    Received,
}

/// Runtime status reported by the daemon.
#[derive(Debug, Serialize, Deserialize)]
pub struct Status {
    pub process_id: u32,
    pub uptime_seconds: u64,
}

impl Endpoint {
    /// Creates an endpoint with a fresh key and a listening address in the state directory, or a random
    /// address where addresses are global.
    pub fn new(state_directory: &Path) -> io::Result<Self> {
        Ok(Self {
            address: platform::address(state_directory)?,
            key: random_bytes()?,
        })
    }

    /// Reads the endpoint file written by the last daemon.
    pub fn read(path: &Path) -> io::Result<Self> {
        Ok(serde_json::from_slice(&fs::read(path)?)?)
    }

    /// Writes the endpoint file to `path`, which must not exist yet and must sit in a directory accessible
    /// only to the current user.
    pub fn write(&self, path: &Path) -> io::Result<()> {
        let mut options = File::options();
        // Require a new file so we never write into an older file that another account still holds open.
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);

        options.open(path)?.write_all(&serde_json::to_vec(self)?)
    }

    /// Starts listening on this endpoint. Only the current user can connect.
    pub fn listen(&self) -> io::Result<Listener> {
        Listener::bind(&self.address)
    }

    /// Runs the daemon side of the handshake: proves we hold the key, verifies the connecting command's
    /// proof, and sends the confirmation.
    pub async fn greet(&self, connection: &mut Connection<ServerStream>) -> io::Result<()> {
        timeout(PROOF_TIME_LIMIT, self.exchange_proofs(connection)).await??;
        connection.send(&()).await
    }

    async fn exchange_proofs(&self, connection: &mut Connection<ServerStream>) -> io::Result<()> {
        let theirs: Challenge = connection
            .receive()
            .await?
            .ok_or(io::ErrorKind::UnexpectedEof)?;

        let ours = random_bytes()?;
        let greeting = Greeting {
            challenge: ours,
            proof: self.proof(Side::Daemon, &theirs, &ours).into(),
            build: crate::BUILD.to_owned(),
        };
        connection.send(&greeting).await?;

        let proof: [u8; 32] = connection
            .receive()
            .await?
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        if self.proof(Side::Command, &theirs, &ours) != proof {
            return Err(wrong_proof());
        }

        Ok(())
    }

    /// Connects to the endpoint address without running the authentication handshake.
    pub async fn open(&self) -> io::Result<Connection<ClientStream>> {
        platform::connect(&self.address).await.map(Connection::new)
    }

    /// Connects to the daemon that wrote the endpoint file, authenticates both sides, and returns the
    /// daemon's build string from its greeting.
    ///
    /// This wait has no time limit, so the caller must apply one.
    pub async fn connect(&self) -> io::Result<(Connection<ClientStream>, String)> {
        let mut connection = self.open().await?;

        let ours = random_bytes()?;
        connection.send(&ours).await?;

        let greeting: Greeting = connection
            .receive()
            .await?
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        let theirs = greeting.challenge;
        if self.proof(Side::Daemon, &ours, &theirs) != greeting.proof {
            return Err(wrong_proof());
        }

        let proof = self.proof(Side::Command, &ours, &theirs);
        connection.send(proof.as_bytes()).await?;
        connection
            .receive::<()>()
            .await?
            .ok_or(io::ErrorKind::UnexpectedEof)?;

        *connection.0.codec_mut() = LinesCodec::new();
        Ok((connection, greeting.build))
    }

    /// Computes a side's proof that it knows the key. Comparing the returned hash takes constant time.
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

/// Accepts the next connecting command.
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

    /// Sends a pre-serialised JSON line.
    pub async fn send_line(&mut self, line: String) -> io::Result<()> {
        self.0.send(line).await.map_err(io::Error::other)
    }

    /// Waits for the next message, returning `None` if the peer has closed the connection.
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
