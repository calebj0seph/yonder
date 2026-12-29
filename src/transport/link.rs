//! A connection after the hello, which both sides keep alive with pings.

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
    time::{Instant, MissedTickBehavior, interval},
};
use tokio_io_timeout::{TimeoutReader, TimeoutWriter};
use tokio_util::codec::{FramedRead, FramedWrite};

use crate::protocol::{
    frame::{Frame, FrameCodec, FrameError},
    message::Message,
};

#[cfg(test)]
mod tests;

pub const PING_INTERVAL: Duration = Duration::from_secs(5);

/// The silence after which a side treats the connection as dead.
pub const SILENCE_LIMIT: Duration = Duration::from_secs(15);

/// The number of frames that can wait in each direction. A small change waits behind those of another sync's upload.
pub const QUEUE_LENGTH: usize = 4;

/// As [`QUEUE_LENGTH`], for the answers of a server. One of 1 MiB can take up more than 40 MiB when it holds many
/// short paths, and the client never waits long before it takes the next one.
pub const ANSWER_QUEUE_LENGTH: usize = 1;

/// A reader that [`link`] can give a time limit. It has none before that.
pub type LimitedReader<R> = Pin<Box<TimeoutReader<R>>>;

/// The queues of a connection. This side sends messages of type `Ours` and receives `Theirs`.
pub struct Link<Ours, Theirs> {
    pub outgoing: mpsc::Sender<Frame<Ours>>,
    /// Take messages from here even while `outgoing` is full. Two sides that both wait to send and do
    /// not receive would block each other for ever.
    pub incoming: mpsc::Receiver<Frame<Theirs>>,
    /// The time that the last answered ping took, or `None` before the first answer.
    pub round_trip: watch::Receiver<Option<Duration>>,
    pub probe: Probe,
}

/// Finds out whether the other side still answers, long before [`SILENCE_LIMIT`] shows it.
pub struct Probe {
    /// The time to which the IDs of the pings refer.
    started: Instant,
    asked: Arc<Notify>,
    /// The ID of the last answered ping.
    answered: watch::Receiver<Option<u64>>,
}

impl Probe {
    /// Returns a probe with what the connection needs for it.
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

    /// Sends a ping at once. Returns whether the answer to it came before the connection ended.
    pub async fn is_answered(&mut self) -> bool {
        // An answer to an earlier ping can have waited here while the daemon was suspended.
        let now = ping_id(self.started);
        self.asked.notify_one();
        let is_answer = |id: &Option<u64>| id.is_some_and(|id| id >= now);
        self.answered.wait_for(is_answer).await.is_ok()
    }
}

/// Returns the ID of a ping that is sent now. It is the time, so that the answer says when we sent the ping.
fn ping_id(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

/// The reason that a connection ended before either side closed it.
#[derive(Debug, thiserror::Error)]
pub enum LinkError {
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

/// Returns the queues of a connection, and the future that moves messages between them and the
/// connection. `incoming_length` is the number of frames from the other side that can wait.
///
/// The future also sends pings and answers the other side's. It ends when the other side closes the
/// connection, or when `outgoing` is dropped and everything in the queue is sent.
pub fn link<R, W, Ours, Theirs>(
    mut frames: FramedRead<LimitedReader<R>, FrameCodec<Message<Theirs>>>,
    writer: W,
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
    let (outgoing, mut to_send) = mpsc::channel(QUEUE_LENGTH);
    let (received, incoming) = mpsc::channel(incoming_length);
    let (measured, round_trip) = watch::channel(None);
    // Holds only the last ping. With a queue, two sides that both wait for space to send could
    // block each other for ever.
    let (pinged, mut unanswered) = watch::channel(0);
    let (probe, asked, answers) = Probe::new();
    let started = probe.started;
    // The time since which the reader has waited for space in `received`.
    let deaf_since = Arc::new(Mutex::new(None::<Instant>));
    let reader_deaf_since = Arc::clone(&deaf_since);

    let read = async move {
        // The limit applies to bytes and not to whole frames, because a large frame can take longer
        // on a slow connection. No time counts while `received` is full, because we do not listen
        // then. The limit on writing covers that time.
        let reader = frames.get_mut().as_mut();
        reader.set_timeout_pinned(Some(SILENCE_LIMIT));
        while let Some(frame) = frames.next().await {
            let Frame {
                request_id,
                message,
            } = frame?;
            match message {
                Message::Ping => {
                    pinged.send_replace(request_id);
                }
                // The other side can only answer a ping that we have sent, and no ping has a later time as its ID.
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
                    // This side can stop listening while its last messages are on their way.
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
        writer.as_mut().set_timeout_pinned(Some(SILENCE_LIMIT));
        let mut writer = FramedWrite::new(writer, FrameCodec::new());
        let mut pings = interval(PING_INTERVAL);
        pings.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let (request_id, message) = tokio::select! {
                frame = to_send.recv() => match frame {
                    Some(Frame { request_id, message }) => (request_id, Message::Content(message)),
                    None => return Ok(()),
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
            // The other side can be alive and take its messages late, for example because of a slow
            // disk. While we listen, the limit on reading tells that from a dead connection. After
            // that, the last message shows for a while that the other side was alive.
            let is_deaf = || {
                let since = *deaf_since.lock().unwrap();
                since.is_some_and(|since| since.elapsed() >= SILENCE_LIMIT)
            };
            while matches!(sent, Err(LinkError::Silent)) && !is_deaf() {
                sent = writer.flush().await.map_err(LinkError::from);
            }
            sent?;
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
                // The other side has closed the connection. What it sent before that, such as the
                // reason, can still be on its way.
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
