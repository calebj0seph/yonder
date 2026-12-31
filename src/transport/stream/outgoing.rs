//! The sending half of a stream, which divides its pieces among the connections.
//!
//! A piece is given to a connection, which holds it until the other side acknowledges it there. A piece has
//! arrived once we know that the other side has it, and is delivered once the other side's reader has taken
//! it.
//!
//! Each piece goes to the connection with the largest free share of its allowance (the weight at which it
//! gets no more pieces until some are acknowledged). When a connection becomes slow or is lost, its pieces go
//! to other connections again, before anything new.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
    task::Waker,
    time::Duration,
};

use tokio::{sync::Notify, time::Instant};
use tokio_util::bytes::Bytes;

use super::{
    CONNECTION_LIMIT, ConnectionId, MAX_CONNECTIONS, StreamError,
    record::{Acknowledgement, MAX_PIECE_LENGTH},
    weight,
};
use crate::transport::link::SILENCE_LIMIT;

#[cfg(test)]
mod tests;

/// Least allowance of a connection, so that a new or idle one can show what it carries.
const LEAST_ALLOWANCE: usize = 32 * 1024;

/// Shortest period for the allowance of a connection. The allowance is what the connection lately carried in
/// the period, so the delay of the line can grow to this without slowing the stream. With a shorter period, a
/// connection could then hold less than it carries in one round trip, and each measurement would lower the
/// allowance further.
const LEAST_PERIOD: Duration = Duration::from_millis(500);

/// Shortest time between two measurements of a connection. After a pause, many pieces are acknowledged within
/// moments, and each of them would raise `piece_time` if we measured it.
const MEASUREMENT_PERIOD: Duration = Duration::from_millis(100);

/// Longest wait that [`patience`](Outgoing::patience) learns from earlier pieces. It is well below
/// [`SILENCE_LIMIT`], so that we notice a slow connection before the stream counts as silent.
const LONGEST_LEARNED_WAIT: Duration = Duration::from_secs(8);

#[derive(Default)]
pub struct Outgoing {
    /// Number of the next new piece.
    next: u64,

    /// Weights of the pieces that aren't delivered as far as we know, oldest first. The last one belongs to
    /// the piece before `next`.
    undelivered: VecDeque<usize>,
    undelivered_weight: usize,

    /// Bytes of each piece that hasn't arrived.
    unarrived: BTreeMap<u64, Bytes>,

    /// Pieces of slow and lost connections that wait for room on another one. All of them are in `unarrived`.
    /// They get room first, so while there are any, no connection has room for a new piece.
    to_send_again: BTreeSet<u64>,

    connections: BTreeMap<ConnectionId, Connection>,

    /// Shortest time between giving a piece to a connection and its acknowledgement.
    round_trip: Option<Duration>,

    progress: Progress,
    /// Since when the writer waits for room.
    waiting_since: Option<Instant>,

    /// Wakes the writer when there may be room for a new piece or the stream has ended.
    pub writer_waker: Option<Waker>,
}

/// What a stream has sent since it began.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Progress {
    /// Bytes that have arrived at the other side. Those sent again count once.
    pub arrived: u64,
    /// Time during which the writer waited for room.
    pub waited: Duration,
}

struct Connection {
    /// Whether the other side has sent anything over this connection. Until then it may not read from it yet,
    /// so the connection gets no pieces.
    is_confirmed: bool,

    /// Pieces given to this connection and not acknowledged over it, oldest first.
    held: VecDeque<Held>,
    held_weight: usize,
    /// Number of pieces at the start of `held` that have been written to the connection.
    written: usize,

    /// Number of pieces acknowledged over this connection.
    acknowledged: u64,

    /// Since when this connection gets no pieces, because it is slow or not confirmed yet. A slow connection
    /// gets some again once it holds none.
    unusable_since: Option<Instant>,

    /// Time that pieces lately took from being given to this connection to being acknowledged.
    piece_time: Option<Duration>,

    /// Weight that the connection lately carried in a second.
    rate: f64,
    /// When this connection was last measured, or when it was added.
    measured_at: Instant,
    /// Weight acknowledged since the last measurement.
    measured_weight: usize,

    /// Wakes the task that writes to this connection.
    wake: Arc<Notify>,
}

struct Held {
    number: u64,
    weight: usize,
    given: Instant,
}

impl Outgoing {
    pub fn add(&mut self, id: ConnectionId, is_confirmed: bool, wake: Arc<Notify>) {
        let connection = Connection {
            is_confirmed,
            held: VecDeque::new(),
            held_weight: 0,
            written: 0,
            acknowledged: 0,
            unusable_since: (!is_confirmed).then(Instant::now),
            piece_time: None,
            rate: 0.0,
            measured_at: Instant::now(),
            measured_weight: 0,
            wake,
        };
        self.connections.insert(id, connection);
        // The connection makes the window larger.
        self.wake_writer();
    }

    /// Removes a connection and sends its pieces again.
    pub fn remove(&mut self, id: ConnectionId) {
        let Some(connection) = self.connections.remove(&id) else {
            return;
        };

        // The pieces of a slow connection are already being sent again.
        if connection.is_usable() {
            self.queue_again(connection.held.iter().map(|held| held.number));
        }
        self.use_room();
    }

    /// Notes that the other side reads from a connection.
    pub fn confirm(&mut self, id: ConnectionId) {
        if let Some(connection) = self.connections.get_mut(&id)
            && !connection.is_confirmed
        {
            connection.is_confirmed = true;
            connection.unusable_since = None;
            self.use_room();
        }
    }

    /// Adds the start of `bytes` to the stream as a new piece. Returns the length of that piece, or `None` if
    /// the writer has to wait for room.
    pub fn push(&mut self, bytes: &[u8]) -> Option<usize> {
        let bytes = &bytes[..bytes.len().min(MAX_PIECE_LENGTH)];
        let weight = weight(bytes);
        let is_window_full = self.undelivered_weight + weight > self.window();
        if is_window_full || !self.give(self.next, weight) {
            self.waiting_since.get_or_insert_with(Instant::now);
            return None;
        }

        if let Some(since) = self.waiting_since.take() {
            self.progress.waited += since.elapsed();
        }

        self.unarrived
            .insert(self.next, Bytes::copy_from_slice(bytes));
        self.undelivered.push_back(weight);
        self.undelivered_weight += weight;
        self.next += 1;
        Some(bytes.len())
    }

    /// Maximum weight of the undelivered pieces. It has room for one connection more than there are, because
    /// pieces that overtook a missing one count until the missing one arrives. The other side accepts no more
    /// than [`MAX_WINDOW`](super::MAX_WINDOW), so more than [`MAX_CONNECTIONS`] don't raise it.
    fn window(&self) -> usize {
        CONNECTION_LIMIT * (self.connections.len().min(MAX_CONNECTIONS) + 1)
    }

    /// Returns the next piece to write to a connection, and counts it as written.
    pub fn next_to_write(&mut self, id: ConnectionId) -> Option<(u64, Bytes)> {
        let connection = self.connections.get_mut(&id)?;

        // Skip pieces that have arrived over another connection while this one was slow.
        let unwritten = connection.held.iter().skip(connection.written);
        let has_arrived = |held: &&Held| !self.unarrived.contains_key(&held.number);
        let arrived = unwritten.take_while(has_arrived).count();
        let first = connection.written;
        for held in connection.held.drain(first..first + arrived) {
            connection.held_weight -= held.weight;
        }

        let next = connection.held.get(first).map(|held| held.number);
        connection.written += usize::from(next.is_some());
        if arrived > 0 {
            connection.recover_if_empty();
            self.use_room();
        }

        next.map(|number| (number, self.unarrived[&number].clone()))
    }

    pub fn acknowledge(
        &mut self,
        id: ConnectionId,
        acknowledgement: Acknowledgement,
    ) -> Result<(), StreamError> {
        let Acknowledgement {
            received,
            delivered,
        } = acknowledgement;
        let Some(connection) = self.connections.get_mut(&id) else {
            return Ok(());
        };

        let written = connection.acknowledged + connection.written as u64;
        if !(connection.acknowledged..=written).contains(&received) || delivered > self.next {
            return Err(StreamError::Acknowledgement);
        }

        let pieces = connection.acknowledge(received);
        if let Some(newest) = pieces.last() {
            let time = newest.given.elapsed();
            self.round_trip = Some(self.round_trip.map_or(time, |least| least.min(time)));
        }
        for piece in pieces {
            self.arrive(piece.number);
        }
        self.deliver(delivered);
        self.use_room();

        Ok(())
    }

    /// Forgets the delivered pieces, which are those before number `delivered`.
    fn deliver(&mut self, delivered: u64) {
        let first = self.next - self.undelivered.len() as u64;
        for number in first..delivered {
            let weight = self.undelivered.pop_front();
            self.undelivered_weight -= weight.expect("`acknowledge` has checked the number");
            self.arrive(number);
        }
    }

    /// Forgets the bytes of a piece that has arrived, unless another connection has already reported it.
    fn arrive(&mut self, number: u64) {
        if let Some(bytes) = self.unarrived.remove(&number) {
            self.progress.arrived += bytes.len() as u64;
            self.to_send_again.remove(&number);
        }
    }

    pub fn progress(&self) -> Progress {
        let waiting = self.waiting_since.map(|since| since.elapsed());
        Progress {
            waited: self.progress.waited + waiting.unwrap_or_default(),
            ..self.progress
        }
    }

    pub fn has_all_arrived(&self) -> bool {
        self.unarrived.is_empty()
    }

    /// Finds connections that have become slow and sends their pieces again over the others.
    pub fn relieve_slow_connections(&mut self) {
        let patience = self.patience();
        let mut pieces = Vec::new();
        for connection in self.connections.values_mut() {
            let wait = connection.oldest_wait();
            if connection.is_usable() && wait > patience {
                connection.unusable_since = Some(Instant::now());
                // Count only the wait so far, because the whole time of a long pause would hide the next one.
                connection.count_piece_time(wait);
                pieces.extend(connection.held.iter().map(|held| held.number));
            }
        }

        if !pieces.is_empty() {
            self.queue_again(pieces);
            self.use_room();
        }
    }

    /// Returns the connections that have been unusable for [`SILENCE_LIMIT`]. A confirmed connection that
    /// dies while it holds no pieces is found when it next gets some.
    pub fn unusable_for_too_long(&self) -> Vec<ConnectionId> {
        let is_over_limit = |since: Instant| since.elapsed() >= SILENCE_LIMIT;
        self.connections
            .iter()
            .filter(|(_, connection)| connection.unusable_since.is_some_and(is_over_limit))
            .map(|(id, _)| *id)
            .collect()
    }

    /// How long the oldest piece of a connection can wait before the connection counts as slow.
    ///
    /// The time is relative to what the connections usually take, and to the one that waits least now. When
    /// the whole line becomes slower, every connection takes longer, and sending pieces again would only add
    /// to the load. The connection that waits least never counts as slow, so one always stays in use.
    fn patience(&self) -> Duration {
        let mut times: Vec<_> = self
            .connections
            .values()
            .filter_map(|connection| connection.piece_time)
            .collect();
        times.sort_unstable();
        let usual = times.get(times.len() / 2).copied().unwrap_or_default();

        let usable = self.connections.values().filter(|c| c.is_usable());
        let shortest_wait = usable.map(Connection::oldest_wait).min();

        let least = 8 * self.round_trip() + Duration::from_millis(200);
        let learned = least.max(2 * usual).min(LONGEST_LEARNED_WAIT);
        learned.max(2 * shortest_wait.unwrap_or_default())
    }

    fn round_trip(&self) -> Duration {
        self.round_trip.unwrap_or_default()
    }

    fn queue_again(&mut self, numbers: impl IntoIterator<Item = u64>) {
        let unarrived = &self.unarrived;
        let missing = numbers
            .into_iter()
            .filter(|number| unarrived.contains_key(number));
        self.to_send_again.extend(missing);
    }

    /// Gives the pieces that go again to connections with room, and then wakes the writer.
    fn use_room(&mut self) {
        while let Some(number) = self.to_send_again.first().copied() {
            if !self.give(number, weight(&self.unarrived[&number])) {
                break;
            }
            self.to_send_again.pop_first();
        }

        self.wake_writer();
    }

    /// Gives a piece to the connection with the largest free share of its allowance. Returns whether any has
    /// room.
    fn give(&mut self, number: u64, weight: usize) -> bool {
        let round_trip = self.round_trip();
        let is_alone = self.connections.values().filter(|c| c.is_confirmed).count() == 1;
        let used_share = |connection: &Connection| {
            // One connection has nothing to share, so it takes as much at once as it would without a stream.
            let allowance = if is_alone {
                CONNECTION_LIMIT
            } else {
                connection.allowance(round_trip)
            };
            connection.held_weight as f64 / allowance as f64
        };

        let roomiest = self
            .connections
            .values_mut()
            .filter(|connection| connection.is_usable())
            .map(|connection| (used_share(connection), connection))
            .filter(|(used, _)| *used < 1.0)
            .min_by(|(one, _), (other, _)| one.total_cmp(other));
        let Some((_, connection)) = roomiest else {
            return false;
        };

        connection.held.push_back(Held {
            number,
            weight,
            given: Instant::now(),
        });
        connection.held_weight += weight;
        connection.wake.notify_one();
        true
    }

    pub fn wake_writer(&mut self) {
        if let Some(writer) = self.writer_waker.take() {
            writer.wake();
        }
    }
}

impl Connection {
    fn is_usable(&self) -> bool {
        self.unusable_since.is_none()
    }

    /// Weight at which this connection gets no more pieces, which is what it lately carried in four round
    /// trips and 100 ms, or in [`LEAST_PERIOD`] if that is longer. `ssh` can hold back the end of a burst for
    /// a round trip, so with a shorter period the allowance would never grow, even on a line with room.
    fn allowance(&self, round_trip: Duration) -> usize {
        let period = LEAST_PERIOD.max(4 * round_trip + Duration::from_millis(100));
        ((self.rate * period.as_secs_f64()) as usize).clamp(LEAST_ALLOWANCE, CONNECTION_LIMIT)
    }

    fn oldest_wait(&self) -> Duration {
        let oldest = self.held.front();
        oldest.map_or(Duration::ZERO, |held| held.given.elapsed())
    }

    /// Removes and returns the pieces that the other side has newly acknowledged. `received` is the number of
    /// all pieces acknowledged over this connection.
    fn acknowledge(&mut self, received: u64) -> Vec<Held> {
        let count = (received - self.acknowledged) as usize;
        let pieces: Vec<_> = self.held.drain(..count).collect();
        let weight: usize = pieces.iter().map(|piece| piece.weight).sum();
        self.held_weight -= weight;
        self.written -= count;
        self.acknowledged = received;

        if let Some(newest) = pieces.last() {
            self.measure(weight, newest.given.elapsed());
        }
        self.recover_if_empty();

        pieces
    }

    /// Makes a slow connection usable again once it holds no pieces.
    fn recover_if_empty(&mut self) {
        if self.held.is_empty() {
            self.unusable_since = None;
        }
    }

    fn measure(&mut self, weight: usize, time: Duration) {
        self.measured_weight += weight;
        let period = self.measured_at.elapsed();
        if period < MEASUREMENT_PERIOD {
            return;
        }

        let rate = self.measured_weight as f64 / period.as_secs_f64();
        self.rate = match self.rate {
            0.0 => rate,
            before => (before + rate) / 2.0,
        };
        self.measured_at = Instant::now();
        self.measured_weight = 0;

        if self.is_usable() {
            self.count_piece_time(time);
        }
    }

    fn count_piece_time(&mut self, time: Duration) {
        self.piece_time = Some(match self.piece_time {
            Some(before) => (3 * before + time) / 4,
            None => time,
        });
    }
}
