//! One ordered stream of bytes in each direction, carried by several connections at once.
//!
//! The bytes are cut into numbered pieces. Each piece travels over any one of the connections, and the other
//! side puts the pieces back in order. Pieces that wait too long on a slow connection are sent again over the
//! others, and so are those of a lost one. The stream ends when its first connection does.

use std::{
    collections::BTreeMap,
    io, mem,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll},
    time::Duration,
};

use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::{Notify, mpsc},
    time::{Instant, MissedTickBehavior, interval, sleep_until},
};
use tokio_util::{bytes::Bytes, sync::CancellationToken};

use super::link::SILENCE_LIMIT;
pub use connection::Connection;
use connection::Signals;
use incoming::Incoming;
use outgoing::Outgoing;
pub use outgoing::Progress;

mod connection;
mod incoming;
mod outgoing;
pub mod record;
#[cfg(test)]
pub(crate) mod tests;

/// Maximum number of connections in one stream.
pub const MAX_CONNECTIONS: usize = 16;

/// Memory that a piece needs besides its bytes, rounded up.
const PIECE_OVERHEAD: usize = 128;

/// Memory that a piece counts for in every limit.
fn weight(bytes: &[u8]) -> usize {
    PIECE_OVERHEAD + bytes.len()
}

/// Weight of unacknowledged pieces at which a connection gets no more. It is a little more than the 2 MiB
/// that OpenSSH allows on the way, so it doesn't slow a connection down. It isn't larger, because a small
/// change waits behind these pieces.
const CONNECTION_LIMIT: usize = 2 * 1024 * 1024 + 512 * 1024;

/// Maximum weight of the pieces that one side sends before the other side's reader has taken them. Neither
/// side keeps more pieces than this in memory for one direction, even if the other side ignores the limit.
/// The buffers of the connections come on top.
const MAX_WINDOW: usize = CONNECTION_LIMIT * (MAX_CONNECTIONS + 1);

/// How often we look for slow connections while there are several.
const CHECK_INTERVAL: Duration = Duration::from_millis(50);

/// Reason a connection failed. [`Io`](Self::Io) ends the stream only on the first connection. The others are
/// faults of the other side and always end it.
#[derive(Debug, thiserror::Error)]
pub enum StreamError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("could not decode a record: {0}")]
    Record(#[from] postcard::Error),
    #[error("received more data than fits into the window")]
    WindowExceeded,
    #[error("received an acknowledgement that does not match the pieces sent")]
    Acknowledgement,
}

/// Identifies a connection for as long as the stream exists.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConnectionId(u64);

const FIRST: ConnectionId = ConnectionId(0);

pub struct Stream {
    pub reader: StreamReader,
    pub writer: StreamWriter,
    pub connections: Connections,
}

/// Starts a stream over its first connection, and returns a future that moves bytes between the stream and
/// its connections.
///
/// The future finishes when the stream has ended. The reader then still returns the bytes that arrived in
/// order, followed by the error if there was one. The stream ends with [`io::ErrorKind::TimedOut`] when
/// nothing arrives over any connection for [`SILENCE_LIMIT`], so one side has to send something more often
/// than that.
///
/// To end the stream without losing bytes, shut the writer down before dropping the future. After that, a
/// read or write can wait forever.
pub fn stream(first: Connection) -> (Stream, impl Future<Output = ()>) {
    let (added, additions) = mpsc::unbounded_channel();
    let shared = Arc::new(Shared {
        state: Mutex::new(State {
            outgoing: Outgoing::default(),
            incoming: Incoming::default(),
            open: BTreeMap::new(),
            next_id: FIRST,
            last_arrival: Instant::now(),
            end: None,
            dropped: CancellationToken::new(),
        }),
    });
    let connections = Connections {
        shared: Arc::clone(&shared),
        added,
    };

    // The other side has already answered over the first connection, so it reads from it.
    connections.insert(first, true);

    let stream = Stream {
        reader: StreamReader {
            shared: Arc::clone(&shared),
            piece: Bytes::new(),
        },
        writer: StreamWriter {
            shared: Arc::clone(&shared),
        },
        connections,
    };
    // When the future is dropped, all connections close.
    let dropped = shared.lock().dropped.clone().drop_guard();
    let carry = async move {
        let _dropped = dropped;
        carry(shared, additions).await;
    };
    (stream, carry)
}

/// Adds connections to a stream and closes them.
#[derive(Clone)]
pub struct Connections {
    shared: Arc<Shared>,
    added: mpsc::UnboundedSender<Added>,
}

struct Added {
    id: ConnectionId,
    connection: Connection,
    signals: Signals,
}

impl Connections {
    /// Adds a connection. It carries pieces to the other side as soon as that side has added it too.
    pub fn add(&self, connection: Connection) -> ConnectionId {
        self.insert(connection, false)
    }

    fn insert(&self, connection: Connection, is_confirmed: bool) -> ConnectionId {
        let (id, signals) = self.shared.lock().add(is_confirmed);

        // This fails only after the stream has ended.
        let _ = self.added.send(Added {
            id,
            connection,
            signals,
        });
        id
    }

    /// Closes a connection. The pieces on their way over it, in both directions, are sent again over the
    /// others. Closing the first connection ends the stream.
    pub fn close(&self, id: ConnectionId) {
        self.shared.lock().end_connection(id, Ok(()));
    }

    /// Returns the number of open connections, which is 0 once the stream has ended.
    pub fn count(&self) -> usize {
        let state = self.shared.lock();
        if state.end.is_some() {
            0
        } else {
            state.open.len()
        }
    }

    /// Closes the newest connections until at most `count` are left.
    pub fn keep_at_most(&self, count: usize) {
        let mut state = self.shared.lock();
        while state.open.len() > count
            && let Some((&newest, _)) = state.open.last_key_value()
        {
            state.end_connection(newest, Ok(()));
        }
    }

    /// Waits until a connection is closed, which also happens when the stream ends or its future is dropped.
    pub fn closed(&self, id: ConnectionId) -> impl Future<Output = ()> + Send + use<> {
        let closed = self.shared.lock().open.get(&id).cloned();
        async move {
            if let Some(closed) = closed {
                closed.cancelled().await;
            }
        }
    }

    pub fn progress(&self) -> Progress {
        self.shared.lock().outgoing.progress()
    }
}

/// State of the stream, which its two halves and the tasks of its connections share.
struct Shared {
    state: Mutex<State>,
}

struct State {
    outgoing: Outgoing,
    incoming: Incoming,

    /// Open connections, each with the token that stops its task.
    open: BTreeMap<ConnectionId, CancellationToken>,
    next_id: ConnectionId,

    /// When bytes last arrived over any connection, even if they are only a part of a record, or when a
    /// connection was last added.
    last_arrival: Instant,

    /// How the stream ended. The reader replaces an error with `Ok` when it returns it.
    end: Option<io::Result<()>>,

    /// Cancelled when the future of the stream finishes or is dropped. The tokens in `open` are its children.
    dropped: CancellationToken,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }
}

impl State {
    fn add(&mut self, is_confirmed: bool) -> (ConnectionId, Signals) {
        let signals = Signals {
            wake: Arc::<Notify>::default(),
            closed: self.dropped.child_token(),
        };
        let id = self.next_id;
        self.next_id = ConnectionId(id.0 + 1);

        self.outgoing
            .add(id, is_confirmed, Arc::clone(&signals.wake));
        self.incoming.add(id, Arc::clone(&signals.wake));
        self.open.insert(id, signals.closed.clone());
        (id, signals)
    }

    /// Whether a connection is part of the stream. Its task can still have a record of a connection that was
    /// closed a moment ago.
    fn is_open(&self, id: ConnectionId) -> bool {
        self.open.contains_key(&id)
    }

    /// Removes a connection, and ends the stream if it was the first or if the other side broke the protocol.
    fn end_connection(&mut self, id: ConnectionId, result: Result<(), StreamError>) {
        let Some(closed) = self.open.remove(&id) else {
            return;
        };
        closed.cancel();
        self.outgoing.remove(id);
        self.incoming.remove(id);

        match result {
            Ok(()) if id == FIRST => self.end(Ok(())),
            Err(StreamError::Io(error)) if id == FIRST => self.end(Err(error)),
            Ok(()) | Err(StreamError::Io(_)) => {}
            Err(error) => self.end(Err(io::Error::new(io::ErrorKind::InvalidData, error))),
        }
    }

    fn end(&mut self, end: io::Result<()>) {
        self.end.get_or_insert(end);
        self.outgoing.wake_writer();
        self.incoming.wake_reader();
    }

    fn relieve_slow_connections(&mut self) {
        self.outgoing.relieve_slow_connections();
        for id in self.outgoing.unusable_for_too_long() {
            // The first connection stays, because the stream would end without it. Others carry its pieces.
            if id != FIRST {
                self.end_connection(id, Ok(()));
            }
        }
    }
}

async fn carry(shared: Arc<Shared>, mut additions: mpsc::UnboundedReceiver<Added>) {
    let mut connections = FuturesUnordered::new();
    let mut checks = interval(CHECK_INTERVAL);
    checks.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        let silent_at = {
            let state = shared.lock();
            if state.end.is_some() {
                return;
            }
            state.last_arrival + SILENCE_LIMIT
        };

        tokio::select! {
            // After a suspend, the silence limit can pass while bytes wait to be read, so read them first.
            biased;
            Some(added) = additions.recv() => {
                connections.push(connection::carry(&shared, added));
            }
            Some(()) = connections.next() => {}
            _ = checks.tick(), if connections.len() > 1 => {
                shared.lock().relieve_slow_connections();
            }
            () = sleep_until(silent_at) => {
                let mut state = shared.lock();
                // Bytes that arrived during this wait have moved the limit.
                if state.last_arrival.elapsed() >= SILENCE_LIMIT {
                    state.end(Err(io::ErrorKind::TimedOut.into()));
                }
            }
        }
    }
}

/// Receiving half of a stream.
pub struct StreamReader {
    shared: Arc<Shared>,
    /// Rest of the piece that was taken last.
    piece: Bytes,
}

impl AsyncRead for StreamReader {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.piece.is_empty() {
            let mut state = this.shared.lock();
            if let Some(piece) = state.incoming.take() {
                this.piece = piece;
            } else if let Some(end) = &mut state.end {
                return Poll::Ready(mem::replace(end, Ok(())));
            } else {
                state.incoming.reader_waker = Some(context.waker().clone());
                return Poll::Pending;
            }
        }

        let length = this.piece.len().min(buffer.remaining());
        buffer.put_slice(&this.piece.split_to(length));
        Poll::Ready(Ok(()))
    }
}

/// Sending half of a stream. Each write is sent at once if there is room, without waiting for more bytes.
pub struct StreamWriter {
    shared: Arc<Shared>,
}

impl AsyncWrite for StreamWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut state = self.shared.lock();
        if state.end.is_some() {
            // The reader returns the reason.
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        if bytes.is_empty() {
            return Poll::Ready(Ok(0));
        }

        if let Some(length) = state.outgoing.push(bytes) {
            return Poll::Ready(Ok(length));
        }
        state.outgoing.writer_waker = Some(context.waker().clone());
        Poll::Pending
    }

    fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    /// Waits until everything has arrived at the other side.
    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut state = self.shared.lock();
        if state.outgoing.has_all_arrived() {
            return Poll::Ready(Ok(()));
        }
        if state.end.is_some() {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }

        state.outgoing.writer_waker = Some(context.waker().clone());
        Poll::Pending
    }
}
