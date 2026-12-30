//! The receiving half of a stream, which puts the pieces of all connections back in order.

use std::{collections::BTreeMap, sync::Arc, task::Waker};

use tokio::sync::Notify;
use tokio_util::bytes::Bytes;

use super::{ConnectionId, MAX_WINDOW, StreamError, record::Acknowledgement, weight};

#[cfg(test)]
mod tests;

/// Weight that the reader takes before we report it over connections without new pieces too. The smallest
/// window is several times larger, so the other side never waits for a report that isn't sent.
const DELIVERY_STEP: u64 = 1024 * 1024;

#[derive(Default)]
pub struct Incoming {
    /// Number of the piece that the reader takes next.
    next: u64,

    /// Pieces that the reader hasn't taken. Those after a missing piece have to wait for it.
    waiting: BTreeMap<u64, Bytes>,
    waiting_weight: usize,

    /// Weight of all pieces that the reader has taken since the stream began.
    delivered_weight: u64,

    connections: BTreeMap<ConnectionId, Connection>,

    /// Wakes the reader when the next piece has arrived or the stream has ended.
    pub reader_waker: Option<Waker>,
}

struct Connection {
    /// Number of pieces that have arrived over this connection.
    received: u64,
    /// State at the last acknowledgement over this connection, or `None` before the first.
    reported: Option<Reported>,
    /// Wakes the task that writes to this connection.
    wake: Arc<Notify>,
}

struct Reported {
    received: u64,
    delivered_weight: u64,
}

impl Incoming {
    pub fn add(&mut self, id: ConnectionId, wake: Arc<Notify>) {
        let connection = Connection {
            received: 0,
            reported: None,
            wake,
        };
        self.connections.insert(id, connection);
    }

    pub fn remove(&mut self, id: ConnectionId) {
        self.connections.remove(&id);
    }

    /// Stores a piece until the reader takes it, or drops it if the same piece has already arrived.
    pub fn receive(
        &mut self,
        id: ConnectionId,
        number: u64,
        bytes: Bytes,
    ) -> Result<(), StreamError> {
        if let Some(connection) = self.connections.get_mut(&id) {
            connection.received += 1;
            connection.wake.notify_one();
        }

        if number < self.next || self.waiting.contains_key(&number) {
            return Ok(());
        }

        let weight = weight(&bytes);
        if self.waiting_weight + weight > MAX_WINDOW {
            return Err(StreamError::WindowExceeded);
        }

        self.waiting.insert(number, bytes);
        self.waiting_weight += weight;
        if number == self.next {
            self.wake_reader();
        }

        Ok(())
    }

    /// Returns the next piece of the stream if it has arrived.
    pub fn take(&mut self) -> Option<Bytes> {
        let bytes = self.waiting.remove(&self.next)?;
        let weight = weight(&bytes);
        self.next += 1;
        self.waiting_weight -= weight;
        self.delivered_weight += weight as u64;

        for connection in self.connections.values() {
            if connection.has_news(self.delivered_weight) {
                connection.wake.notify_one();
            }
        }

        Some(bytes)
    }

    /// Whether [`acknowledgement`](Self::acknowledgement) would return one.
    pub fn has_news(&self, id: ConnectionId) -> bool {
        let connection = self.connections.get(&id);
        connection.is_some_and(|connection| connection.has_news(self.delivered_weight))
    }

    /// Returns what to acknowledge over a connection, or `None` if the other side already knows enough.
    pub fn acknowledgement(&mut self, id: ConnectionId) -> Option<Acknowledgement> {
        let delivered_weight = self.delivered_weight;
        let connection = self.connections.get_mut(&id)?;
        if !connection.has_news(delivered_weight) {
            return None;
        }

        connection.reported = Some(Reported {
            received: connection.received,
            delivered_weight,
        });
        Some(Acknowledgement {
            received: connection.received,
            delivered: self.next,
        })
    }

    pub fn wake_reader(&mut self) {
        if let Some(reader) = self.reader_waker.take() {
            reader.wake();
        }
    }
}

impl Connection {
    /// The first acknowledgement is always due, because the other side gives an extra connection no piece
    /// before it.
    fn has_news(&self, delivered_weight: u64) -> bool {
        self.reported.as_ref().is_none_or(|reported| {
            self.received > reported.received
                || delivered_weight - reported.delivered_weight >= DELIVERY_STEP
        })
    }
}
