//! The hello message sent first by each side on a connection.
//!
//! A hello is laid out as follows.
//!
//! | Bytes | Content |
//! | --- | --- |
//! | 8 | The fixed bytes `\0yonder\n` |
//! | 2 | The length of the rest, big-endian |
//! | The rest | The sender's [`Versions`] and then its details, both encoded with `postcard` 1 |
//!
//! Everything up to the end of [`Versions`] must stay the same in every protocol version, so that two sides
//! running different versions can still report both versions. The details may change with
//! [`PROTOCOL_VERSION`], because they are decoded only when the protocol versions are equal.
//!
//! The `yonder exec-helper` banner uses the same layout with different fixed bytes (`\0yonder-exec\n`) and
//! no details (`()`). The client sends no hello to the helper.

use std::{io, marker::PhantomData};

use futures_util::StreamExt;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio_util::{
    bytes::{Buf, BytesMut},
    codec::{Decoder, FramedRead},
};

use super::{decode_exact, frame::FrameCodec};
use crate::sync::id::Id;

#[cfg(test)]
mod tests;

/// Protocol version that both sides must match. From the first release onwards, bump this whenever the
/// encoding or meaning of any message changes. Before the first release, no two versions exist in use.
pub const PROTOCOL_VERSION: u32 = 1;

/// Marks the start of a hello. Text never starts with a NUL byte, and the newline exposes a
/// connection that rewrites line endings.
const MAGIC: &[u8] = b"\0yonder\n";

/// Marks the start of the helper's banner, so the client can distinguish the helper from a server started
/// instead by an SSH forced command.
const HELPER_MAGIC: &[u8] = b"\0yonder-exec\n";

const MAX_SAMPLE_LENGTH: usize = 256;

/// Protocol and software versions reported by one side.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Versions {
    pub protocol: u32,
    pub software: String,
}

impl Versions {
    fn ours() -> Self {
        Self {
            protocol: PROTOCOL_VERSION,
            software: env!("CARGO_PKG_VERSION").to_owned(),
        }
    }
}

/// Connection metadata sent by the client in its hello.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientDetails {
    pub role: Role,
}

/// Role of a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    /// Carries [`Request`](super::message::Request)s and their replies.
    Primary,
    /// Carries bytes to and from the server process that answers the primary connection.
    Extra,
}

/// Server metadata sent in the server's hello.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerDetails {
    /// Absolute path of the data root the server uses, which an SSH forced command can fix.
    pub root: String,

    /// Home directory of the server's user, used by the client to expand a leading `~/`. `None` if the user
    /// has no home directory or its path is not valid Unicode.
    pub home: Option<String>,

    pub is_sandboxed: bool,

    /// Random ID of the server's current boot. `None` when the system hides it, as a service with its own
    /// `/proc` can.
    pub boot_id: Option<String>,

    /// Whether the data root's file system treats names that differ only in capitals as the same, as is
    /// usual on macOS.
    pub ignores_case: bool,

    /// Name of the pipes over which the client can add this connection to its primary one with
    /// [`Request::AddRelay`](super::message::Request::AddRelay). `None` when the server could not create
    /// them, for example on a full disk.
    pub pipes: Option<Id>,
}

/// Reason a server refuses to serve a client, sent instead of [`ServerDetails`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum Refusal {
    #[error("{0}")]
    KernelTooOld(String),
    #[error("{0}")]
    SandboxUnavailable(String),
    #[error("{0}")]
    RootUnusable(String),
    /// A newer version of Yonder has used the data root.
    #[error("{0}")]
    RootTooNew(String),
}

/// Result of a completed hello exchange with a peer running the same protocol version.
#[derive(Debug)]
pub struct Greeting<D, R, M> {
    pub software_version: String,
    pub details: D,
    /// Reader for the frames that follow the hello, including any bytes already buffered with the hello.
    pub frames: FramedRead<R, FrameCodec<M>>,
}

/// Failure during the hello exchange.
#[derive(Debug, thiserror::Error)]
pub enum HelloError {
    /// Reading or writing failed, or the connection closed mid-hello.
    #[error("could not exchange hellos: {0}")]
    Io(#[from] io::Error),

    #[error("the connection closed before the other side sent a hello")]
    Closed,

    /// The peer sent unexpected bytes before the hello, such as output from a shell startup file.
    #[error("expected a hello, received \"{}\"", .sample.escape_ascii())]
    NotHello {
        /// The first bytes received, at most 256.
        sample: Vec<u8>,
    },

    #[error(
        "protocol version mismatch: this side uses version {} (yonder {}), and the other side \
         uses version {} (yonder {})",
        .ours.protocol, .ours.software, .theirs.protocol, .theirs.software.escape_debug()
    )]
    VersionMismatch { ours: Versions, theirs: Versions },

    /// The server matches our protocol version but refused to serve this client.
    #[error(transparent)]
    Refused(Refusal),

    /// The server's data root or home path contains a control character, which would let messages or logs
    /// carrying that path write escape sequences to the user's terminal.
    #[error("the server's data root or home directory path contains a control character")]
    ControlCharacter,

    #[error("could not encode or decode a hello: {0}")]
    Encoding(#[from] postcard::Error),
}

impl HelloError {
    /// Returns whether a sync server answered where the client expected the helper's banner.
    pub fn is_from_server(&self) -> bool {
        matches!(self, Self::NotHello { sample } if sample.starts_with(MAGIC))
    }
}

/// Exchanges hellos with a server from the client side.
///
/// Does not apply a timeout while waiting for the server's hello, so the caller must set one.
pub async fn greet_server<R, W, M>(
    reader: R,
    writer: &mut W,
    details: &ClientDetails,
) -> Result<Greeting<ServerDetails, R, M>, HelloError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let greeting: Greeting<Result<_, _>, _, _> = exchange(reader, writer, details).await?;
    let details: ServerDetails = greeting.details.map_err(HelloError::Refused)?;

    let has_control_character = |path: &String| path.contains(char::is_control);
    if has_control_character(&details.root)
        || details.home.as_ref().is_some_and(has_control_character)
    {
        return Err(HelloError::ControlCharacter);
    }

    Ok(Greeting {
        software_version: greeting.software_version,
        details,
        frames: greeting.frames,
    })
}

/// Exchanges hellos with a client from the server side.
///
/// Does not apply a timeout while waiting for the client's hello, so the caller must set one.
pub async fn greet_client<R, W, M>(
    reader: R,
    writer: &mut W,
    details: &ServerDetails,
) -> Result<Greeting<ClientDetails, R, M>, HelloError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    exchange(reader, writer, &Ok::<_, Refusal>(details)).await
}

/// Sends a refusal hello to the client without reading the client's hello.
pub async fn refuse_client<W>(writer: &mut W, refusal: &Refusal) -> Result<(), HelloError>
where
    W: AsyncWrite + Unpin,
{
    send(writer, MAGIC, &Err::<ServerDetails, _>(refusal)).await
}

/// Sends the `yonder exec-helper` banner.
pub async fn send_banner<W>(writer: &mut W) -> Result<(), HelloError>
where
    W: AsyncWrite + Unpin,
{
    send(writer, HELPER_MAGIC, &()).await
}

/// Receives the `yonder exec-helper` banner. Does not apply a timeout, so the caller must set one.
pub async fn receive_banner<R, M>(reader: R) -> Result<Greeting<(), R, M>, HelloError>
where
    R: AsyncRead + Unpin,
{
    receive(reader, HELPER_MAGIC).await
}

async fn exchange<R, W, M, Ours, Theirs>(
    reader: R,
    writer: &mut W,
    our_details: &Ours,
) -> Result<Greeting<Theirs, R, M>, HelloError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
    Ours: Serialize,
    Theirs: DeserializeOwned,
{
    // Send our hello before validating theirs so both sides can report a version mismatch.
    send(writer, MAGIC, our_details).await?;
    receive(reader, MAGIC).await
}

async fn receive<R, M, Theirs>(
    reader: R,
    magic: &'static [u8],
) -> Result<Greeting<Theirs, R, M>, HelloError>
where
    R: AsyncRead + Unpin,
    Theirs: DeserializeOwned,
{
    let decoder = HelloDecoder {
        magic,
        details: PhantomData,
    };
    let mut hellos = FramedRead::new(reader, decoder);
    let (software_version, details) = hellos.next().await.ok_or(HelloError::Closed)??;

    Ok(Greeting {
        software_version,
        details,
        frames: hellos.map_decoder(|_| FrameCodec::new()),
    })
}

async fn send<W>(writer: &mut W, magic: &[u8], details: &impl Serialize) -> Result<(), HelloError>
where
    W: AsyncWrite + Unpin,
{
    writer.write_all(&encode(magic, details)?).await?;
    writer.flush().await?;
    Ok(())
}

fn encode(magic: &[u8], details: &impl Serialize) -> Result<Vec<u8>, postcard::Error> {
    let body = postcard::to_stdvec(&(Versions::ours(), details))?;
    let length = u16::try_from(body.len()).map_err(|_| postcard::Error::SerializeBufferFull)?;
    Ok([magic, &length.to_be_bytes(), &body].concat())
}

/// Decodes the other side's software version and its details of type `D`.
struct HelloDecoder<D> {
    magic: &'static [u8],
    details: PhantomData<fn() -> D>,
}

impl<D: DeserializeOwned> Decoder for HelloDecoder<D> {
    type Item = (String, D);
    type Error = HelloError;

    fn decode(&mut self, buffer: &mut BytesMut) -> Result<Option<(String, D)>, HelloError> {
        // Check the prefix of `magic` immediately so short unexpected output fails right away instead of
        // waiting for more bytes that may never arrive.
        let (start, rest) = buffer.split_at(buffer.len().min(self.magic.len()));
        if !self.magic.starts_with(start) {
            let sample = buffer[..buffer.len().min(MAX_SAMPLE_LENGTH)].to_vec();
            return Err(HelloError::NotHello { sample });
        }

        let Some((length, rest)) = rest.split_first_chunk() else {
            return Ok(None);
        };
        let length = usize::from(u16::from_be_bytes(*length));
        let Some(body) = rest.get(..length) else {
            return Ok(None);
        };

        let (theirs, encoded_details) = postcard::take_from_bytes::<Versions>(body)?;
        let ours = Versions::ours();
        if theirs.protocol != ours.protocol {
            return Err(HelloError::VersionMismatch { ours, theirs });
        }

        let details = decode_exact(encoded_details)?;
        buffer.advance(self.magic.len() + size_of::<u16>() + length);
        Ok(Some((theirs.software, details)))
    }
}
