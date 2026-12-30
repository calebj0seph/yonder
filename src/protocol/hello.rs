//! The hello, which is the first thing each side sends on a connection.
//!
//! A hello is laid out as follows.
//!
//! | Bytes | Content |
//! | --- | --- |
//! | 8 | The fixed bytes `\0yonder\n` |
//! | 2 | The length of the rest, big-endian |
//! | The rest | The sender's [`Versions`] and then its details, both encoded with `postcard` 1 |
//!
//! Everything up to the end of [`Versions`] must stay the same in every protocol version, so
//! that two sides with different versions can still name both. The details may change with
//! [`PROTOCOL_VERSION`], because they are decoded only when the protocol versions are equal.
//!
//! The banner of `yonder exec-helper` has the same layout, other fixed bytes and no details. The client
//! sends no hello to the helper.

use std::{io, marker::PhantomData};

use futures_util::StreamExt;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio_util::{
    bytes::{Buf, BytesMut},
    codec::{Decoder, FramedRead},
};

use super::{decode_exact, frame::FrameCodec};

#[cfg(test)]
mod tests;

/// The version of everything that both sides must agree on. From the first release on, raise it when the
/// encoding or the meaning of any message changes. Nobody has two versions of Yonder before that.
pub const PROTOCOL_VERSION: u32 = 1;

/// Marks the start of a hello. Text never starts with a NUL byte, and the newline exposes a
/// connection that rewrites line endings.
const MAGIC: &[u8] = b"\0yonder\n";

/// Marks the start of the helper's banner. The client can therefore tell the helper from a server that a
/// forced command starts in its place.
const HELPER_MAGIC: &[u8] = b"\0yonder-exec\n";

const MAX_SAMPLE_LENGTH: usize = 256;

/// The versions that one side runs.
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

/// What a client says about a connection when it opens one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientDetails {
    pub role: Role,
    pub session: SessionId,
}

/// The job of one connection within a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    /// Carries every decision and acknowledgement. A session has one primary connection.
    Primary,
    /// Carries file data only.
    Bulk,
}

/// Identifies the connections that belong together. The client chooses it at random.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionId(pub [u8; 16]);

impl SessionId {
    pub fn random() -> Self {
        let mut id = [0; 16];
        getrandom::fill(&mut id).expect("the operating system provides random bytes");
        Self(id)
    }
}

/// What a server says about itself when it accepts a connection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerDetails {
    /// The absolute path of the data root that the server uses, which a forced command can fix.
    pub root: String,
    /// The home directory of the server's user, with which the client expands a leading `~/`. It
    /// is missing when the user has none, or when the path is not valid Unicode.
    pub home: Option<String>,
    pub is_sandboxed: bool,
    /// The random ID of this start of the machine. It is missing when the server hides it, as
    /// a service with its own `/proc` can.
    pub boot_id: Option<String>,
}

/// The reason that a server does not serve a client, which it sends in place of its details.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum Refusal {
    #[error("{0}")]
    KernelTooOld(String),
    #[error("{0}")]
    SandboxUnavailable(String),
    #[error("{0}")]
    RootUnusable(String),
}

/// The result of exchanging hellos with a side that runs the same protocol version.
#[derive(Debug)]
pub struct Greeting<D, R, M> {
    pub software_version: String,
    pub details: D,
    /// Reads the frames after the hello, including any that arrived together with it.
    pub frames: FramedRead<R, FrameCodec<M>>,
}

/// The reason that exchanging hellos failed.
#[derive(Debug, thiserror::Error)]
pub enum HelloError {
    /// Reading or writing failed, or the connection closed inside the other side's hello.
    #[error("could not exchange hellos: {0}")]
    Io(#[from] io::Error),
    #[error("the connection closed before the other side sent a hello")]
    Closed,
    /// The other side sent something else first, such as text that a shell startup file prints.
    #[error("expected a hello and received \"{}\"", .sample.escape_ascii())]
    NotHello {
        /// The first bytes received, at most 256.
        sample: Vec<u8>,
    },
    #[error(
        "the protocol versions differ: this side has {} (yonder {}), and the other side has {} (yonder {})",
        .ours.protocol, .ours.software, .theirs.protocol, .theirs.software.escape_debug()
    )]
    VersionMismatch { ours: Versions, theirs: Versions },
    /// The server runs the same protocol version, and cannot serve the client.
    #[error(transparent)]
    Refused(Refusal),
    /// Every message and log line with such a path would let the server write to the user's terminal.
    #[error("the path of the server's data root or home directory has a control character")]
    ControlCharacter,
    #[error("could not encode or decode a hello: {0}")]
    Encoding(#[from] postcard::Error),
}

impl HelloError {
    /// Whether a server answered where the client expected the helper's banner.
    pub fn is_from_server(&self) -> bool {
        matches!(self, Self::NotHello { sample } if sample.starts_with(MAGIC))
    }
}

/// Exchanges hellos with a server, as the client.
///
/// The wait for the server's hello has no time limit, so the caller sets one.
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
    let is_unusable = |path: &String| path.contains(char::is_control);
    if is_unusable(&details.root) || details.home.as_ref().is_some_and(is_unusable) {
        return Err(HelloError::ControlCharacter);
    }
    Ok(Greeting {
        software_version: greeting.software_version,
        details,
        frames: greeting.frames,
    })
}

/// Exchanges hellos with a client, as the server.
///
/// The wait for the client's hello has no time limit, so the caller sets one.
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

/// Sends a hello that refuses the client, without reading anything from it.
pub async fn refuse_client<W>(writer: &mut W, refusal: &Refusal) -> Result<(), HelloError>
where
    W: AsyncWrite + Unpin,
{
    send(writer, MAGIC, &Err::<ServerDetails, _>(refusal)).await
}

/// Sends the banner of the helper.
pub async fn send_banner<W>(writer: &mut W) -> Result<(), HelloError>
where
    W: AsyncWrite + Unpin,
{
    send(writer, HELPER_MAGIC, &()).await
}

/// Receives the banner of the helper. The wait has no time limit, so the caller sets one.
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
    // Our hello goes out before we judge theirs, so that both sides can report a mismatch.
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
        // Comparing a partial magic reports short text at once, even when nothing follows it.
        let (magic, rest) = buffer.split_at(buffer.len().min(self.magic.len()));
        if !self.magic.starts_with(magic) {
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

        let (theirs, details) = postcard::take_from_bytes::<Versions>(body)?;
        let ours = Versions::ours();
        if theirs.protocol != ours.protocol {
            return Err(HelloError::VersionMismatch { ours, theirs });
        }
        let details = decode_exact(details)?;
        buffer.advance(self.magic.len() + size_of::<u16>() + length);
        Ok(Some((theirs.software, details)))
    }
}
