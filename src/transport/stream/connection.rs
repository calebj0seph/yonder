//! Moving records between a stream and one of its connections.

use std::{convert::Infallible, io, mem, sync::Arc, time::Duration};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Notify,
    time::{Instant, sleep_until},
};
use tokio_util::{
    bytes::BytesMut,
    codec::{Decoder, FramedRead},
    sync::CancellationToken,
};

use super::{
    Added, ConnectionId, Shared, StreamError,
    record::{Record, RecordDecoder, encode_acknowledgement, encode_piece},
};
use crate::transport::process::{Reader, Writer};

/// Encoded pieces are collected up to about this length and written at once.
const WRITE_LENGTH: usize = 256 * 1024;

/// Minimum time between an acknowledgement and the next one without a piece, because that one costs a packet
/// of its own.
const ACKNOWLEDGEMENT_INTERVAL: Duration = Duration::from_millis(1);

/// Both directions of one connection.
pub struct Connection {
    pub reader: FramedRead<Reader, RecordDecoder>,
    pub writer: Writer,
}

impl Connection {
    pub fn new(reader: Reader, writer: Writer) -> Self {
        Self {
            reader: FramedRead::new(reader, RecordDecoder),
            writer,
        }
    }

    /// Returns a connection that has carried the hello. Records can already have been read together with the
    /// hello, so this keeps the bytes in `frames` and replaces only the decoder.
    pub fn after_hello<D>(frames: FramedRead<Reader, D>, writer: Writer) -> Self {
        Self {
            reader: frames.map_decoder(|_| RecordDecoder),
            writer,
        }
    }
}

pub struct Signals {
    /// Notified when there may be something to write.
    pub wake: Arc<Notify>,
    /// Cancelled when the connection is no longer part of the stream.
    pub closed: CancellationToken,
}

/// Carries records until the connection ends or is closed.
pub(super) async fn carry(shared: &Shared, added: Added) {
    let Added {
        id,
        connection: Connection { reader, writer },
        signals,
    } = added;

    let carried = async {
        let read = read(shared, id, reader);
        tokio::pin!(read);

        tokio::select! {
            result = &mut read => result,
            Err(error) = write(shared, id, writer, &signals.wake) => {
                // The other side closed the connection, so receive what was already on the way.
                if error.kind() == io::ErrorKind::BrokenPipe {
                    read.await
                } else {
                    Err(error.into())
                }
            }
        }
    };

    tokio::select! {
        result = carried => shared.lock().end_connection(id, result),
        () = signals.closed.cancelled() => {}
    }
}

async fn read(
    shared: &Shared,
    id: ConnectionId,
    mut records: FramedRead<Reader, RecordDecoder>,
) -> Result<(), StreamError> {
    // Read without `FramedRead` from here on, because it doesn't tell when a part of a record arrives.
    let mut buffer = mem::take(records.read_buffer_mut());
    let mut reader = records.into_inner();

    loop {
        {
            let mut state = shared.lock();
            if !state.is_open(id) {
                return Ok(());
            }
            state.last_arrival = Instant::now();

            while let Some(record) = RecordDecoder.decode(&mut buffer)? {
                state.outgoing.confirm(id);

                match record {
                    Record::Piece { number, bytes } => state.incoming.receive(id, number, bytes)?,
                    Record::Acknowledgement(acknowledgement) => {
                        state.outgoing.acknowledge(id, acknowledgement)?;
                    }
                }
            }
        }

        if reader.read_buf(&mut buffer).await? == 0 {
            // Ignore a record that is cut off, because the other side can end while it writes one that no
            // longer matters, such as an acknowledgement. This also hides a piece that is cut off, so
            // whoever reads the stream has to notice missing bytes.
            return Ok(());
        }
    }
}

async fn write(
    shared: &Shared,
    id: ConnectionId,
    mut writer: Writer,
    wake: &Notify,
) -> io::Result<Infallible> {
    let mut buffer = BytesMut::new();
    let mut next_acknowledgement = Instant::now();

    loop {
        let is_acknowledgement_due = {
            let mut state = shared.lock();
            while buffer.len() < WRITE_LENGTH
                && let Some((number, bytes)) = state.outgoing.next_to_write(id)
            {
                encode_piece(number, &bytes, &mut buffer);
            }

            let may_acknowledge = !buffer.is_empty() || Instant::now() >= next_acknowledgement;
            if may_acknowledge && let Some(acknowledgement) = state.incoming.acknowledgement(id) {
                next_acknowledgement = Instant::now() + ACKNOWLEDGEMENT_INTERVAL;
                encode_acknowledgement(acknowledgement, &mut buffer);
            }
            state.incoming.has_news(id)
        };

        if !buffer.is_empty() {
            writer.write_all(&buffer).await?;
            writer.flush().await?;
            buffer.clear();
            continue;
        }

        tokio::select! {
            () = wake.notified() => {}
            () = sleep_until(next_acknowledgement), if is_acknowledgement_due => {}
        }
    }
}
