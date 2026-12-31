use std::path::Path;

use futures_util::{FutureExt, future};
use proptest::prelude::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex, split},
    task::{JoinHandle, yield_now},
    time::{sleep, timeout},
};
use tokio_util::bytes::BytesMut;

use super::{
    record::{
        Acknowledgement, MAX_PIECE_LENGTH, Record, encode_acknowledgement, encode_piece,
        take_record,
    },
    *,
};
use crate::{
    protocol::hello::{ClientDetails, Role, greet_client, greet_server},
    server::tests::server_details,
    transport::process::{Reader, Writer},
};
use wire::{Condition, Wire, connect, connection, delayed};

mod wire;

const MIB: usize = 1024 * 1024;
const DELAY: Duration = Duration::from_millis(50);

/// Both sides of a stream and the wires of its connections, the first one first.
struct Pair {
    near: Stream,
    far: Stream,
    wires: Vec<Wire>,
}

/// Returns the connections of a stream that carries nothing.
pub fn no_connections() -> Connections {
    let (near, _, _) = connect(delayed(0));
    stream(near).0.connections
}

/// Starts a stream with one connection for each condition.
fn start(conditions: impl IntoIterator<Item = Condition>) -> Pair {
    let mut connections = conditions.into_iter().map(connect);

    let (near, far, first) = connections.next().unwrap();
    let (near, carry_near) = stream(near);
    let (far, carry_far) = stream(far);
    tokio::spawn(carry_near);
    tokio::spawn(carry_far);

    let mut wires = vec![first];
    for (near_end, far_end, wire) in connections {
        near.connections.add(near_end);
        far.connections.add(far_end);
        wires.push(wire);
    }

    Pair { near, far, wires }
}

/// Bytes in which every four are different, so that a missing, repeated or misplaced piece shows.
fn content(length: usize) -> Vec<u8> {
    let numbers = 0..u32::try_from(length.div_ceil(4)).unwrap();
    let mut bytes: Vec<_> = numbers.flat_map(u32::to_be_bytes).collect();
    bytes.truncate(length);
    bytes
}

async fn send(writer: &mut StreamWriter, sent: &[u8]) {
    writer.write_all(sent).await.unwrap();
    writer.shutdown().await.unwrap();
}

async fn expect(reader: &mut StreamReader, sent: &[u8]) {
    let mut received = vec![0; sent.len()];
    reader.read_exact(&mut received).await.unwrap();
    assert!(received == sent, "the bytes differ");
}

impl Pair {
    /// Sends `length` bytes in each direction at the same time and checks what arrives.
    async fn exchange(&mut self, length: usize) {
        let sent = content(length);
        future::join4(
            send(&mut self.near.writer, &sent),
            expect(&mut self.near.reader, &sent),
            send(&mut self.far.writer, &sent),
            expect(&mut self.far.reader, &sent),
        )
        .await;
    }

    /// Ends the stream and checks that no side gets more bytes than it has already read.
    async fn end(mut self) {
        self.near.connections.close(FIRST);
        for reader in [&mut self.near.reader, &mut self.far.reader] {
            let mut rest = Vec::new();
            let read = timeout(2 * SILENCE_LIMIT, reader.read_to_end(&mut rest)).await;
            read.expect("the stream goes on").unwrap();
            assert!(rest.is_empty(), "{} bytes too many", rest.len());
        }
    }

    fn carried(&self) -> usize {
        self.wires.iter().map(Wire::carried).sum()
    }
}

/// One side of a stream whose other side is the test itself, one raw connection at a time.
struct Raw {
    stream: Stream,
    ended: JoinHandle<()>,
    peers: Vec<Peer>,
}

struct Peer {
    reader: DuplexStream,
    writer: DuplexStream,
}

impl Peer {
    fn new() -> (Self, Connection) {
        let (writer, near_reader) = duplex(MIB);
        let (near_writer, reader) = duplex(MIB);
        let peer = Self { reader, writer };
        (peer, connection(near_reader, near_writer))
    }

    async fn write(&mut self, encode: impl FnOnce(&mut BytesMut)) {
        let mut buffer = BytesMut::new();
        encode(&mut buffer);
        self.writer.write_all(&buffer).await.unwrap();
    }

    async fn piece(&mut self, number: u64, bytes: &[u8]) {
        self.write(|buffer| encode_piece(number, bytes, buffer))
            .await;
    }

    async fn acknowledge(&mut self, received: u64, delivered: u64) {
        let acknowledgement = Acknowledgement {
            received,
            delivered,
        };
        self.write(|buffer| encode_acknowledgement(acknowledgement, buffer))
            .await;
    }
}

impl Raw {
    fn start(count: usize) -> Self {
        let (first, near) = Peer::new();
        let (stream, carry) = stream(near);
        let mut peers = vec![first];
        for _ in 1..count {
            let (peer, near) = Peer::new();
            stream.connections.add(near);
            peers.push(peer);
        }

        Self {
            stream,
            ended: tokio::spawn(carry),
            peers,
        }
    }

    /// Waits for the end of the stream and returns its error.
    async fn error(mut self) -> io::Error {
        self.ended.await.unwrap();
        let mut rest = Vec::new();
        let read = self.stream.reader.read_to_end(&mut rest).await;
        read.unwrap_err()
    }
}

mod order {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn is_kept_over_1_to_16_connections_with_different_delays() {
        for count in 1..=MAX_CONNECTIONS as u64 {
            let mut pair = start((0..count).map(|number| delayed(20 + number * 37 % 100)));
            // Until the other side has confirmed them, extra connections carry nothing.
            sleep(Duration::from_millis(200)).await;
            pair.exchange(2 * MIB).await;

            let used = pair
                .wires
                .iter()
                .filter(|wire| wire.carried() > MAX_PIECE_LENGTH);
            assert_eq!(used.count() as u64, count);
            pair.end().await;
        }
    }

    /// What happens to one of the extra connections during a transfer.
    #[derive(Clone, Debug)]
    struct Event {
        after: Duration,
        connection: prop::sample::Index,
        condition: Condition,
    }

    fn conditions() -> impl Strategy<Value = Condition> {
        prop_oneof![
            2 => (0..300_u64, 5e4..5e7).prop_map(|(delay, speed)| Condition::Flowing {
                delay: Duration::from_millis(delay),
                speed,
            }),
            1 => Just(Condition::Frozen),
            1 => Just(Condition::Cut),
        ]
    }

    fn events() -> impl Strategy<Value = Vec<Event>> {
        let event = (0..2000_u64, any::<prop::sample::Index>(), conditions()).prop_map(
            |(after, connection, condition)| Event {
                after: Duration::from_millis(after),
                connection,
                condition,
            },
        );
        prop::collection::vec(event, 0..12)
    }

    async fn write_in_parts(writer: &mut StreamWriter, sent: &[u8], lengths: &[usize]) {
        let mut rest = sent;
        for length in lengths {
            let (part, after) = rest.split_at(*length);
            writer.write_all(part).await.unwrap();
            rest = after;
        }
        writer.shutdown().await.unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]

        #[test]
        fn survives_random_delays_writes_and_losses(
            first_delay in 0..300_u64,
            extras in prop::collection::vec(conditions(), 1..6),
            lengths in prop::collection::vec(1..100_000_usize, 1..30),
            events in events(),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();

            runtime.block_on(async {
                let first = Condition::Flowing {
                    delay: Duration::from_millis(first_delay),
                    speed: 1e6,
                };
                let mut pair = start([first].into_iter().chain(extras));
                let wires = pair.wires.split_off(1);
                let sent = content(lengths.iter().sum());

                // Let the other side confirm the extra connections. Otherwise the first one would get
                // everything at once, and the others would only carry copies.
                sleep(Duration::from_secs(1)).await;

                let disturb = async {
                    for event in events {
                        sleep(event.after).await;
                        event.connection.get(&wires).set(event.condition);
                    }
                    future::pending().await
                };
                let exchange = future::join4(
                    write_in_parts(&mut pair.near.writer, &sent, &lengths),
                    expect(&mut pair.near.reader, &sent),
                    write_in_parts(&mut pair.far.writer, &sent, &lengths),
                    expect(&mut pair.far.reader, &sent),
                );
                // Later events would only leave the stream silent for too long.
                tokio::select! {
                    _ = exchange => {}
                    () = disturb => {}
                }
                pair.end().await;
            });
        }
    }
}

mod one_connection {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn sends_a_burst_without_waiting_for_an_acknowledgement() {
        let mut pair = start([Condition::Flowing {
            delay: DELAY,
            speed: f64::INFINITY,
        }]);
        let sent = content(2 * MIB);

        let started = Instant::now();
        future::join(
            async { pair.near.writer.write_all(&sent).await.unwrap() },
            expect(&mut pair.far.reader, &sent),
        )
        .await;

        assert_eq!(started.elapsed().as_millis(), DELAY.as_millis());
    }

    #[tokio::test(start_paused = true)]
    async fn sends_a_small_write_at_once_after_a_pause() {
        let mut pair = start([delayed(50)]);

        for _ in 0..3 {
            sleep(Duration::from_secs(3)).await;
            let started = Instant::now();
            pair.near.writer.write_all(b"urgent").await.unwrap();
            expect(&mut pair.far.reader, b"urgent").await;
            assert_eq!(started.elapsed().as_millis(), DELAY.as_millis());
        }
    }
}

mod trouble {
    use super::*;

    const FAST: Condition = Condition::Flowing {
        delay: DELAY,
        speed: 5e6,
    };

    /// Runs an exchange during which something happens to a connection. Returns how long the exchange took.
    async fn exchange_with(pair: &mut Pair, length: usize, event: impl FnOnce(&Pair)) -> Duration {
        // Extra connections carry nothing until they are confirmed, and little until they have shown their
        // speed.
        sleep(4 * DELAY).await;
        pair.exchange(4 * MIB).await;
        event(pair);

        let started = Instant::now();
        pair.exchange(length).await;
        started.elapsed()
    }

    #[tokio::test(start_paused = true)]
    async fn of_one_slow_connection_does_not_slow_the_others() {
        let mut pair = start([FAST; 4]);
        let took = exchange_with(&mut pair, 8 * MIB, |pair| {
            pair.wires[2].set(Condition::Flowing {
                delay: DELAY,
                speed: 20e3,
            });
        })
        .await;

        assert!(took < Duration::from_secs(3), "{took:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn of_one_frozen_connection_does_not_stop_the_stream() {
        for frozen in [0, 2] {
            let mut pair = start([FAST; 4]);
            let took = exchange_with(&mut pair, 8 * MIB, |pair| {
                pair.wires[frozen].set(Condition::Frozen);
            })
            .await;

            assert!(took < Duration::from_secs(3), "{took:?}");
        }
    }

    /// For example, when the line changes to another route.
    #[tokio::test(start_paused = true)]
    async fn of_a_longer_route_does_not_slow_the_stream() {
        let near = Condition::Flowing {
            delay: Duration::from_millis(5),
            speed: 5e6,
        };
        let mut pair = start([near; 2]);
        let took = exchange_with(&mut pair, 16 * MIB, |pair| {
            for wire in &pair.wires {
                wire.set(Condition::Flowing {
                    delay: Duration::from_millis(100),
                    speed: 5e6,
                });
            }
        })
        .await;

        assert!(took < Duration::from_secs(4), "{took:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn of_a_cut_connection_loses_nothing() {
        let mut pair = start([FAST; 4]);
        let wire = pair.wires[2].clone();

        let cut = async {
            sleep(Duration::from_millis(200)).await;
            wire.set(Condition::Cut);
        };
        future::join(cut, pair.exchange(8 * MIB)).await;
        pair.end().await;
    }

    #[tokio::test(start_paused = true)]
    async fn of_a_slow_line_sends_little_again() {
        const LENGTH: usize = 16 * MIB;

        let mut pair = start([FAST; 8]);
        let before = pair.carried();
        exchange_with(&mut pair, LENGTH, |pair| {
            for wire in &pair.wires {
                wire.set(Condition::Flowing {
                    delay: DELAY,
                    speed: 5e6 / 20.0,
                });
            }
        })
        .await;

        let needed = 2 * (LENGTH + 4 * MIB);
        let again = pair.carried() - before - needed;
        assert!(again < needed / 4, "{} MiB went again", again / MIB);
    }

    #[tokio::test(start_paused = true)]
    async fn of_a_line_with_more_delay_repeats_small_writes_only_at_first() {
        let sent = content(1000);
        for count in [2, 4] {
            let mut pair = start(vec![delayed(5); count]);
            // Every connection gets to know how long its pieces take.
            sleep(Duration::from_secs(1)).await;
            pair.exchange(count * MIB).await;
            for wire in &pair.wires {
                wire.set(delayed(400));
            }

            let mut carried = Vec::new();
            for _ in 0..25 {
                let before = pair.carried();
                pair.near.writer.write_all(&sent).await.unwrap();
                expect(&mut pair.far.reader, &sent).await;
                sleep(Duration::from_secs(5)).await;
                carried.push(pair.carried() - before);
            }
            let last = &carried[20..];
            assert!(last.iter().all(|bytes| *bytes < 1100), "{carried:?}");
        }
    }

    /// Many pieces wait during the first pause and arrive together after it.
    #[tokio::test(start_paused = true)]
    async fn of_a_second_pause_is_noticed_as_fast_as_the_first() {
        let flowing = Condition::Flowing {
            delay: Duration::from_millis(10),
            speed: 5e6,
        };
        let mut pair = start([flowing; 2]);
        sleep(Duration::from_millis(100)).await;
        pair.exchange(2 * MIB).await;

        for _ in 0..2 {
            pair.wires[0].set(Condition::Frozen);
            let started = Instant::now();
            pair.exchange(MIB).await;
            let took = started.elapsed();
            assert!(took < Duration::from_secs(2), "{took:?}");

            sleep(Duration::from_secs(9)).await;
            pair.wires[0].set(flowing);
            sleep(Duration::from_millis(200)).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn of_all_connections_at_once_does_not_hide_a_later_pause() {
        let flowing = Condition::Flowing {
            delay: Duration::from_millis(10),
            speed: 5e6,
        };
        // The pieces of the first pause are also the first ones that are measured.
        for length in [1000, MIB] {
            let mut pair = start([flowing; 2]);
            sleep(Duration::from_millis(250)).await;

            for wire in pair.wires.clone() {
                wire.set(Condition::Frozen);
                tokio::spawn(async move {
                    sleep(Duration::from_secs(11)).await;
                    wire.set(flowing);
                });
            }
            pair.exchange(length).await;

            sleep(Duration::from_secs(1)).await;
            pair.wires[0].set(Condition::Frozen);
            let started = Instant::now();
            pair.exchange(1000).await;
            let took = started.elapsed();
            assert!(took < Duration::from_secs(9), "{took:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn closes_an_extra_connection_that_stays_frozen() {
        let mut pair = start([FAST; 3]);
        pair.exchange(MIB).await;

        // The first connection carries nothing either, but the stream needs it.
        pair.wires[0].set(Condition::Frozen);
        pair.wires[1].set(Condition::Frozen);
        pair.exchange(MIB).await;
        assert_eq!(pair.near.connections.shared.lock().open.len(), 3);

        for _ in 0..4 {
            sleep(Duration::from_secs(5)).await;
            pair.exchange(1000).await;
        }
        assert_eq!(pair.near.connections.shared.lock().open.len(), 2);

        pair.wires[0].set(FAST);
        pair.exchange(MIB).await;
        pair.end().await;
    }
}

mod changes {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn to_the_connections_lose_nothing_while_data_flows() {
        let line = Condition::Flowing {
            delay: DELAY,
            speed: 5e6,
        };
        let mut pair = start([line]);
        let sent = content(16 * MIB);

        let change = async {
            for _ in 0..6 {
                let (near, far, _wire) = connect(delayed(30));
                let near_id = pair.near.connections.add(near);
                sleep(DELAY).await;
                pair.far.connections.add(far);
                sleep(4 * DELAY).await;
                pair.near.connections.close(near_id);
            }
        };
        future::join5(
            change,
            send(&mut pair.near.writer, &sent),
            expect(&mut pair.near.reader, &sent),
            send(&mut pair.far.writer, &sent),
            expect(&mut pair.far.reader, &sent),
        )
        .await;

        sleep(DELAY).await;
        assert_eq!(pair.near.connections.shared.lock().open.len(), 1);
        assert_eq!(pair.far.connections.shared.lock().open.len(), 1);
        pair.end().await;
    }

    #[tokio::test(start_paused = true)]
    async fn close_a_connection_whose_other_side_stopped_reading() {
        let mut raw = Raw::start(2);
        let Peer { reader, mut writer } = raw.peers.remove(1);
        drop(reader);
        sleep(DELAY).await;
        writer.write_all(&[0]).await.unwrap();

        raw.stream.connections.close(ConnectionId(1));
        sleep(DELAY).await;
        assert!(writer.write_all(&[0]).await.is_err());
    }

    /// The task of a connection can read a record before it notices that the connection was closed. `select!`
    /// picks randomly between the two, so repeat this to catch a piece that still counts.
    #[tokio::test(start_paused = true)]
    async fn drop_what_arrives_over_a_closed_connection() {
        for _ in 0..32 {
            let mut raw = Raw::start(2);
            sleep(DELAY).await;
            raw.peers[1].piece(0, b"too late").await;
            raw.stream.connections.close(ConnectionId(1));

            let read = timeout(DELAY, raw.stream.reader.read_u8()).await;
            assert!(read.is_err(), "the piece still counts");
        }
    }

    /// The other side can send records before this side adds the connection.
    #[tokio::test(start_paused = true)]
    async fn keep_what_arrived_together_with_the_hello() {
        let details = ClientDetails { role: Role::Extra };
        let mut raw = Raw::start(1);
        let (near, mut far) = duplex(MIB);

        // The hello of the client. The server is not there to answer it.
        let mut hello = Vec::new();
        let unanswered = greet_server::<_, _, ()>(&[][..], &mut hello, &details).await;
        assert!(unanswered.is_err());

        let server = server_details(Path::new("/srv/yonder"), None);
        greet_client::<_, _, ()>(&hello[..], &mut far, &server)
            .await
            .unwrap();
        let mut record = BytesMut::new();
        encode_piece(0, b"early", &mut record);
        far.write_all(&record).await.unwrap();

        let (reader, writer) = split(near);
        let (reader, mut writer): (Reader, Writer) = (Box::new(reader), Box::new(writer));
        let greeting = greet_server::<_, _, ()>(reader, &mut writer, &details)
            .await
            .unwrap();
        assert_eq!(greeting.frames.read_buffer().len(), record.len());

        let connection = Connection::after_hello(greeting.frames, writer);
        raw.stream.connections.add(connection);
        expect(&mut raw.stream.reader, b"early").await;
    }

    /// The other side adds the connection only when a message in the stream asks for it, so pieces given to
    /// the connection before that would hold up the message.
    #[tokio::test(start_paused = true)]
    async fn give_a_connection_nothing_before_the_other_side_reads_it() {
        let mut pair = start([delayed(50)]);
        let (near, far, wire) = connect(delayed(50));
        pair.near.connections.add(near);
        pair.exchange(MIB).await;
        assert!(wire.carried() < 100, "{} bytes", wire.carried());

        pair.far.connections.add(far);
        sleep(DELAY).await;
        pair.exchange(MIB).await;
        assert!(wire.carried() > MAX_PIECE_LENGTH);
    }
}

mod ending {
    use super::*;

    /// Whoever owns the `ssh` of a connection waits for its end.
    #[tokio::test(start_paused = true)]
    async fn is_noticed_when_the_future_is_dropped() {
        let raw = Raw::start(2);
        let closed = raw.stream.connections.closed(ConnectionId(1));
        raw.ended.abort();
        timeout(DELAY, closed).await.expect("nobody is told");

        let (_peer, late) = Peer::new();
        let id = raw.stream.connections.add(late);
        let closed = raw.stream.connections.closed(id);
        timeout(DELAY, closed).await.expect("nobody is told");
    }

    #[tokio::test(start_paused = true)]
    async fn with_the_first_connection_ends_both_sides() {
        let mut pair = start([delayed(50); 3]);
        pair.exchange(1000).await;

        pair.wires[0].set(Condition::Cut);
        for side in [&mut pair.near, &mut pair.far] {
            let mut rest = Vec::new();
            side.reader.read_to_end(&mut rest).await.unwrap();
            assert!(rest.is_empty());

            let error = side.writer.write_all(b"more").await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn inside_a_record_is_not_an_error() {
        let mut record = BytesMut::new();
        encode_piece(1, b"never needed", &mut record);
        for length in 0..record.len() {
            let mut raw = Raw::start(1);
            raw.peers[0].piece(0, b"last words").await;
            raw.peers[0]
                .writer
                .write_all(&record[..length])
                .await
                .unwrap();
            raw.peers.clear();

            let mut received = Vec::new();
            let read = raw.stream.reader.read_to_end(&mut received);
            read.await.unwrap();
            assert_eq!(received, b"last words");
        }
    }

    /// The first acknowledgement fails because the other side has closed the connection. `select!` picks
    /// randomly between reading and writing, so repeat this to catch a lost piece.
    #[tokio::test(start_paused = true)]
    async fn returns_what_the_other_side_sent_before_it_left() {
        for _ in 0..32 {
            let mut raw = Raw::start(1);
            raw.peers[0].piece(0, b"last words").await;
            raw.peers.clear();

            let mut received = Vec::new();
            let read = raw.stream.reader.read_to_end(&mut received);
            read.await.unwrap();
            assert_eq!(received, b"last words");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stops_a_writer_that_waits_for_room() {
        let mut raw = Raw::start(1);
        let written = tokio::spawn(async move {
            let sent = content(8 * MIB);
            raw.stream.writer.write_all(&sent).await
        });

        // Nobody acknowledges anything, so the stream ends because of the silence.
        let written = timeout(2 * SILENCE_LIMIT, written).await;
        let error = written.expect("the writer still waits").unwrap();
        assert_eq!(error.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    }

    #[tokio::test(start_paused = true)]
    async fn waits_until_everything_has_arrived() {
        let mut pair = start([delayed(50); 3]);
        pair.near.writer.write_all(b"last words").await.unwrap();

        let started = Instant::now();
        pair.near.writer.shutdown().await.unwrap();
        assert_eq!(started.elapsed().as_millis(), 2 * DELAY.as_millis());
        expect(&mut pair.far.reader, b"last words").await;
    }
}

mod window {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn stops_the_writer_until_a_slow_reader_goes_on() {
        let mut pair = start([delayed(50); 2]);
        let sent = content(16 * MIB);

        let read = async {
            sleep(Duration::from_secs(5)).await;
            let window = 3 * CONNECTION_LIMIT as u64;
            let arrived = pair.near.connections.progress().arrived;
            assert!(
                (window - MIB as u64..=window).contains(&arrived),
                "{arrived}"
            );

            expect(&mut pair.far.reader, &sent).await;
        };
        future::join(send(&mut pair.near.writer, &sent), read).await;
    }

    /// All pieces in the window have arrived, so no connection holds one and none can count as slow.
    #[tokio::test(start_paused = true)]
    async fn opens_again_although_a_connection_froze_while_it_was_full() {
        for frozen in 0..2 {
            let mut pair = start([delayed(50); 2]);
            let sent = content(16 * MIB);

            let read = async {
                sleep(Duration::from_secs(5)).await;
                pair.wires[frozen].set(Condition::Frozen);
                expect(&mut pair.far.reader, &sent).await;
            };
            future::join(send(&mut pair.near.writer, &sent), read).await;
        }
    }
}

mod silence {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn on_every_connection_ends_the_stream() {
        let mut pair = start([delayed(50); 3]);
        pair.exchange(1000).await;
        for wire in &pair.wires {
            wire.set(Condition::Frozen);
        }

        let started = Instant::now();
        let read = pair.near.reader.read_u8();
        let error = timeout(2 * SILENCE_LIMIT, read)
            .await
            .expect("the stream stays open")
            .unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(started.elapsed().as_secs(), SILENCE_LIMIT.as_secs());
    }

    #[tokio::test(start_paused = true)]
    async fn is_broken_by_any_connection_while_the_oldest_piece_is_missing() {
        let mut raw = Raw::start(2);
        let mut expected = b"stuck".to_vec();

        for number in 1..=30_u8 {
            sleep(Duration::from_secs(1)).await;
            raw.peers[1].piece(number.into(), &[number]).await;
            expected.push(number);
        }
        assert!(!raw.ended.is_finished());

        raw.peers[0].piece(0, b"stuck").await;
        expect(&mut raw.stream.reader, &expected).await;
    }

    #[tokio::test(start_paused = true)]
    async fn is_broken_by_each_part_of_a_slow_record() {
        let mut raw = Raw::start(1);
        let mut record = BytesMut::new();
        encode_piece(0, b"slow", &mut record);
        for byte in record {
            raw.peers[0].writer.write_all(&[byte]).await.unwrap();
            sleep(Duration::from_secs(10)).await;
        }
        expect(&mut raw.stream.reader, b"slow").await;
    }

    /// The task of the closed connection can still read. `select!` picks randomly, so repeat this.
    #[tokio::test(start_paused = true)]
    async fn is_not_broken_by_a_closed_connection() {
        for _ in 0..32 {
            let mut raw = Raw::start(2);
            sleep(Duration::from_secs(10)).await;
            raw.peers[1].piece(0, b"too late").await;
            raw.stream.connections.close(ConnectionId(1));

            sleep(SILENCE_LIMIT - Duration::from_secs(9)).await;
            assert!(
                raw.ended.is_finished(),
                "the piece counts as a sign of life"
            );
        }
    }

    /// `select!` picks a random branch when several are ready, so repeat this to catch a wrong end.
    #[tokio::test(start_paused = true)]
    async fn of_a_suspended_process_does_not_end_the_stream() {
        for _ in 0..32 {
            let (mut peer, near) = Peer::new();
            let (mut stream, carry) = stream(near);
            tokio::pin!(carry);
            assert!(future::poll_immediate(&mut carry).await.is_none());

            peer.piece(0, b"meanwhile").await;
            sleep(2 * SILENCE_LIMIT).await;

            assert!(future::poll_immediate(&mut carry).await.is_none());
            expect(&mut stream.reader, b"meanwhile").await;
        }
    }
}

/// Each test sends something that no correct side would send.
mod invalid_input {
    use super::*;

    fn assert_fault(error: &io::Error, message: &str) {
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(error.to_string(), message);
    }

    #[tokio::test(start_paused = true)]
    async fn that_is_no_record_ends_the_stream() {
        for connection in 0..2 {
            let mut raw = Raw::start(2);
            let peer = &mut raw.peers[connection];
            peer.writer.write_all(&[0, 1, 9]).await.unwrap();

            let error = raw.error().await;
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert!(error.to_string().starts_with("could not decode a record"));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn beyond_the_window_ends_the_stream() {
        let mut raw = Raw::start(1);
        let piece = vec![0; MAX_PIECE_LENGTH];
        // The reader can never take these pieces, so all of them stay in memory.
        let fitting = MAX_WINDOW / weight(&piece);
        for number in (0..=u64::MAX).rev().take(fitting) {
            raw.peers[0].piece(number, &piece).await;
        }
        sleep(DELAY).await;
        assert!(!raw.ended.is_finished());

        raw.peers[0].piece(0, &piece).await;
        let message = "received more data than fits into the window";
        assert_fault(&raw.error().await, message);
    }

    #[tokio::test(start_paused = true)]
    async fn acknowledgement_ends_the_stream() {
        // The stream has sent two pieces, and the first one is acknowledged.
        for (received, delivered) in [(3, 1), (0, 1), (u64::MAX, 1), (2, 3), (2, u64::MAX)] {
            let mut raw = Raw::start(1);
            raw.stream.writer.write_all(b"one").await.unwrap();
            raw.stream.writer.write_all(b"two").await.unwrap();
            sleep(DELAY).await;
            raw.peers[0].acknowledge(1, 1).await;
            sleep(DELAY).await;
            assert!(!raw.ended.is_finished());

            raw.peers[0].acknowledge(received, delivered).await;
            let message = "received an acknowledgement that does not match the pieces sent";
            assert_fault(&raw.error().await, message);
        }
    }
}

mod acknowledgements {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn that_carry_no_piece_are_at_least_a_millisecond_apart() {
        let mut raw = Raw::start(1);
        let mut received = BytesMut::new();
        let mut times = Vec::new();
        for number in 0..1000 {
            raw.peers[0].piece(number, b"small").await;
            // Let the stream answer each piece on its own.
            for _ in 0..10 {
                yield_now().await;
            }
            let reader = &mut raw.peers[0].reader;
            while let Some(read) = reader.read_buf(&mut received).now_or_never() {
                assert!(read.unwrap() > 0);
            }
            while let Some(record) = take_record(&mut received).unwrap() {
                assert!(matches!(record, Record::Acknowledgement(_)));
                times.push(Instant::now());
            }

            if number % 10 == 0 {
                sleep(Duration::from_millis(1)).await;
            }
        }

        assert!(times.len() > 10, "{} acknowledgements", times.len());
        let distances = times.windows(2).map(|pair| pair[1] - pair[0]);
        assert!(distances.min() >= Some(Duration::from_millis(1)));
    }
}
