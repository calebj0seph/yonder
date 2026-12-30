//! Framed connection kept alive with periodic pings after the hello handshake.

use std::{
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{Notify, mpsc, watch},
    time::{Instant, MissedTickBehavior, interval, timeout},
};
use tokio_io_timeout::{TimeoutReader, TimeoutWriter};
use tokio_util::codec::{FramedRead, FramedWrite};

use super::{
    process::{Reader, Writer},
    stream::{self, Stream, record::RecordDecoder, stream},
};
use crate::protocol::{
    frame::{Frame, FrameCodec, FrameError},
    message::Message,
};

#[cfg(test)]
mod tests;

pub const PING_INTERVAL: Duration = Duration::from_secs(5);

/// Period of silence after which either side treats the connection as dead.
pub const SILENCE_LIMIT: Duration = Duration::from_secs(15);

/// Incoming buffer size for requests to the server, and for both sides of `yonder exec`.
pub const QUEUE_LENGTH: usize = 4;

/// Incoming buffer size for server replies. A single 1 MiB reply can expand to over 40 MiB in memory when it
/// contains many short paths, and the client drains replies promptly.
pub const ANSWER_QUEUE_LENGTH: usize = 1;

/// Reader whose timeout [`link`] configures once the connection starts. Has no timeout before then.
pub type LimitedReader<R> = Pin<Box<TimeoutReader<R>>>;

/// Channels for a live connection sending `Ours` messages and receiving `Theirs` messages.
pub struct Link<Ours, Theirs> {
    pub outgoing: mpsc::Sender<Frame<Ours>>,

    /// Incoming frames. Callers must keep draining this even when `outgoing` is full, because two sides that
    /// both block on writing without reading would deadlock.
    pub incoming: mpsc::Receiver<Frame<Theirs>>,

    /// Round-trip duration of the last answered ping, or `None` before the first reply.
    pub round_trip: watch::Receiver<Option<Duration>>,

    pub probe: Probe,
}

/// On-demand liveness check to detect a dead peer without waiting for [`SILENCE_LIMIT`].
pub struct Probe {
    /// Reference instant from which ping IDs are measured.
    started: Instant,
    asked: Arc<Notify>,
    /// ID of the most recently answered ping.
    answered: watch::Receiver<Option<u64>>,
}

impl Probe {
    /// Creates a probe along with the notifier and answer channel used by the link driver.
    pub fn new() -> (Self, Arc<Notify>, watch::Sender<Option<u64>>) {
        let (answers, answered) = watch::channel(None);
        let asked = Arc::<Notify>::default();
        let probe = Self {
            started: Instant::now(),
            asked: Arc::clone(&asked),
            answered,
        };

        (probe, asked, answers)
    }

    /// Sends a ping immediately and returns whether a reply arrives before the connection ends.
    pub async fn is_answered(&mut self) -> bool {
        // Require a ping ID at least as new as now, because a reply to an earlier ping can still be queued
        // after the daemon wakes from suspend.
        let now = ping_id(self.started);
        self.asked.notify_one();

        let is_answer = |id: &Option<u64>| id.is_some_and(|id| id >= now);
        self.answered.wait_for(is_answer).await.is_ok()
    }
}

/// Returns a ping ID encoding elapsed microseconds since `started`, so the pong tells us when the ping was
/// sent.
fn ping_id(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

/// Reason a connection ended unexpectedly before either side closed it.
#[derive(Debug, thiserror::Error)]
pub enum LinkError {
    /// Also returned when the peer stays connected without receiving the last frames.
    #[error("the connection was silent for {} seconds", SILENCE_LIMIT.as_secs())]
    Silent,
    #[error(transparent)]
    Frame(FrameError),
}

impl From<FrameError> for LinkError {
    fn from(error: FrameError) -> Self {
        match error {
            FrameError::Io(error) if error.kind() == io::ErrorKind::TimedOut => Self::Silent,
            error => Self::Frame(error),
        }
    }
}

/// Builds a [`Link`] over a [`stream()`] whose first connection has already carried the hello.
///
/// Works like [`link`], except that the stream notices when the peer has been silent for [`SILENCE_LIMIT`],
/// and that closing the writer waits until the peer has received every frame.
pub fn link_over_stream<Ours, Theirs>(
    frames: FramedRead<Reader, FrameCodec<Message<Theirs>>>,
    writer: Writer,
    incoming_length: usize,
) -> (
    Link<Ours, Theirs>,
    impl Future<Output = Result<(), LinkError>>,
)
where
    Ours: Serialize,
    Theirs: DeserializeOwned,
{
    // Records follow the hello, so keep the bytes that were read with it and replace only the decoder.
    let first = stream::Connection {
        reader: frames.map_decoder(|_| RecordDecoder),
        writer,
    };
    let (Stream { reader, writer, .. }, carry_stream) = stream(first);

    let reader = Box::pin(TimeoutReader::new(reader));
    let frames = FramedRead::new(reader, FrameCodec::new());
    let (link, carry_link) = link(frames, writer, None, incoming_length);

    let carry = async move {
        tokio::pin!(carry_link);
        tokio::select! {
            result = &mut carry_link => result,
            // The reader still returns the frames that arrived, followed by the reason for the end.
            () = carry_stream => carry_link.await,
        }
    };

    (link, carry)
}

/// Builds the [`Link`] channels and the driver future that moves frames between those channels and the
/// underlying connection. If there is a `silence_limit`, the link ends when nothing arrives for that long.
/// `incoming_length` sets how many incoming frames can buffer.
///
/// The driver also sends pings and answers the peer's pings. It finishes when the peer closes the
/// connection, or when `outgoing` is dropped, every queued frame has been sent and the writer is closed.
/// Closing the writer takes at most [`SILENCE_LIMIT`].
pub fn link<R, W, Ours, Theirs>(
    mut frames: FramedRead<LimitedReader<R>, FrameCodec<Message<Theirs>>>,
    writer: W,
    silence_limit: Option<Duration>,
    incoming_length: usize,
) -> (
    Link<Ours, Theirs>,
    impl Future<Output = Result<(), LinkError>>,
)
where
    R: AsyncRead,
    W: AsyncWrite + Unpin,
    Ours: Serialize,
    Theirs: DeserializeOwned,
{
    // Queue only one frame, because a small change waits behind every queued frame of another sync's upload.
    let (outgoing, mut to_send) = mpsc::channel(1);
    let (received, incoming) = mpsc::channel(incoming_length);
    let (measured, round_trip) = watch::channel(None);

    // Keep only the latest ping. Buffering pings in a queue would let two sides blocking on writes deadlock.
    let (pinged, mut unanswered) = watch::channel(0);

    let (probe, asked, answers) = Probe::new();
    let started = probe.started;

    // Timestamp when the reader started waiting for space in `received`.
    let deaf_since = Arc::new(Mutex::new(None::<Instant>));
    let reader_deaf_since = Arc::clone(&deaf_since);

    let read = async move {
        // Timeout applies per read rather than per whole frame, because a large frame can take longer on a
        // slow link. Time spent blocked while `received` is full does not count here, because we are not
        // reading, and the write timeout covers that interval instead.
        let reader = frames.get_mut().as_mut();
        reader.set_timeout_pinned(silence_limit);

        while let Some(frame) = frames.next().await {
            let Frame {
                request_id,
                message,
            } = frame?;

            match message {
                Message::Ping => {
                    pinged.send_replace(request_id);
                }
                // Ignore bogus pongs whose ID is in the future, since every ping ID is a past timestamp.
                Message::Pong if request_id > ping_id(started) => {}
                Message::Pong => {
                    let sent = Duration::from_micros(request_id);
                    measured.send_replace(Some(started.elapsed().saturating_sub(sent)));
                    answers.send_replace(Some(request_id));
                }

                Message::Content(message) => {
                    let frame = Frame {
                        request_id,
                        message,
                    };

                    // Ignore send errors because this side can drop `incoming` while its last outgoing
                    // messages are still in flight.
                    *reader_deaf_since.lock().unwrap() = Some(Instant::now());
                    let _ = received.send(frame).await;
                    *reader_deaf_since.lock().unwrap() = None;
                }
            }
        }

        Ok(())
    };

    let write = async move {
        let mut writer = Box::pin(TimeoutWriter::new(writer));
        writer.as_mut().set_timeout_pinned(silence_limit);
        let mut writer = FramedWrite::new(writer, FrameCodec::new());

        let mut pings = interval(PING_INTERVAL);
        pings.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            let (request_id, message) = tokio::select! {
                frame = to_send.recv() => match frame {
                    Some(Frame { request_id, message }) => (request_id, Message::Content(message)),
                    None => break,
                },
                Ok(()) = unanswered.changed() => (*unanswered.borrow_and_update(), Message::Pong),
                _ = pings.tick() => (ping_id(started), Message::Ping),
                () = asked.notified() => (ping_id(started), Message::Ping),
            };

            let frame = Frame {
                request_id,
                message,
            };
            let mut sent = writer.send(frame).await.map_err(LinkError::from);

            // A slow peer (for example on a busy disk) can stall reads while staying alive. As long as our
            // reader is still listening, its read timeout distinguishes a stalled peer from a dead link.
            // Once `received` is full, we keep retrying writes until we have been unable to read for
            // `SILENCE_LIMIT`.
            let is_deaf = || {
                let since = *deaf_since.lock().unwrap();
                since.is_some_and(|since| since.elapsed() >= SILENCE_LIMIT)
            };
            while matches!(sent, Err(LinkError::Silent)) && !is_deaf() {
                sent = writer.flush().await.map_err(LinkError::from);
            }

            sent?;
        }

        // Over a stream, this waits until the peer has received every frame. Without a limit, a peer that
        // stays connected without receiving them would hold the link open.
        match timeout(SILENCE_LIMIT, writer.close()).await {
            Ok(closed) => Ok(closed?),
            Err(_) => Err(LinkError::Silent),
        }
    };

    let link = Link {
        outgoing,
        incoming,
        round_trip,
        probe,
    };

    let carry = async move {
        tokio::pin!(read);
        tokio::select! {
            result = &mut read => result,
            result = write => match result {
                // The peer closed the connection, so drain the reader to receive any final frames (such as
                // an error reply) that were already in flight.
                Err(LinkError::Frame(FrameError::Io(error)))
                    if error.kind() == io::ErrorKind::BrokenPipe =>
                {
                    read.await
                }
                result => result,
            },
        }
    };

    (link, carry)
}
