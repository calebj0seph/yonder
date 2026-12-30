use futures_util::future;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf, duplex, split},
    time::sleep,
};
use tokio_util::bytes::BytesMut;

use super::{
    super::stream::record::{Acknowledgement, encode_acknowledgement, encode_piece},
    *,
};

type Codec = FrameCodec<Message<String>>;

/// Starts one side of a connection whose messages are text.
fn start(
    stream: DuplexStream,
) -> (
    Link<String, String>,
    impl Future<Output = Result<(), LinkError>>,
) {
    let (reader, writer) = split(stream);
    let reader = Box::pin(TimeoutReader::new(reader));

    link(
        FramedRead::new(reader, FrameCodec::new()),
        writer,
        Some(SILENCE_LIMIT),
        QUEUE_LENGTH,
    )
}

/// Raw peer end of a connection driven directly by a test.
struct Peer {
    reader: FramedRead<ReadHalf<DuplexStream>, Codec>,
    writer: FramedWrite<WriteHalf<DuplexStream>, Codec>,
}

impl Peer {
    fn new(stream: DuplexStream) -> Self {
        let (reader, writer) = split(stream);
        Self {
            reader: FramedRead::new(reader, FrameCodec::new()),
            writer: FramedWrite::new(writer, FrameCodec::new()),
        }
    }

    async fn receive(&mut self) -> Frame<Message<String>> {
        self.reader.next().await.unwrap().unwrap()
    }
}

fn frame<M>(request_id: u64, message: M) -> Frame<M> {
    Frame {
        request_id,
        message,
    }
}

fn assert_cut(error: &LinkError) {
    assert!(
        matches!(error, LinkError::Frame(FrameError::Io(error))
            if error.kind() == io::ErrorKind::UnexpectedEof),
        "{error}"
    );
}

mod heartbeat {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn keeps_an_idle_connection_open() {
        let (near, far) = duplex(1024);
        let (_near, carry_near) = start(near);
        let (_far, carry_far) = start(far);

        tokio::select! {
            result = carry_near => panic!("the near side ended: {result:?}"),
            result = carry_far => panic!("the far side ended: {result:?}"),
            () = sleep(10 * SILENCE_LIMIT) => {}
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ends_a_connection_after_15_seconds_of_silence() {
        let (near, _far) = duplex(1024);
        let (_link, carry) = start(near);

        let started = Instant::now();
        let result = timeout(2 * SILENCE_LIMIT, carry)
            .await
            .expect("the connection stays open");

        assert!(matches!(result, Err(LinkError::Silent)));
        assert_eq!(started.elapsed().as_secs(), 15);
    }

    #[tokio::test(start_paused = true)]
    async fn waits_for_a_large_frame_that_arrives_slowly() {
        let (near, mut far) = duplex(1024);
        let (mut link, carry) = start(near);

        let mut bytes = FramedWrite::new(Vec::new(), Codec::new());
        let message = "a long message".to_owned();
        let sent = frame(1, Message::Content(message.clone()));
        bytes.send(sent).await.unwrap();

        let trickle = async {
            for byte in bytes.into_inner() {
                sleep(SILENCE_LIMIT - PING_INTERVAL).await;
                far.write_u8(byte).await.unwrap();
            }
            link.incoming.recv().await
        };

        tokio::select! {
            result = carry => panic!("the connection ended: {result:?}"),
            received = trickle => assert_eq!(received, Some(frame(1, message))),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn survives_a_side_that_takes_its_messages_late() {
        // Keep the duplex buffer small enough to exert backpressure on the sender as well.
        let (near, far) = duplex(64);
        let (near, carry_near) = start(near);
        let (mut far, carry_far) = start(far);

        let count = 4 * QUEUE_LENGTH as u64;
        let send = async {
            for id in 0..count {
                near.outgoing.send(frame(id, String::new())).await.unwrap();
            }
        };

        let receive = async {
            sleep(4 * SILENCE_LIMIT).await;
            for id in 0..count {
                assert_eq!(far.incoming.recv().await.unwrap().request_id, id);
            }
        };

        tokio::select! {
            result = carry_near => panic!("the sending side ended: {result:?}"),
            result = carry_far => panic!("the receiving side ended: {result:?}"),
            _ = future::join(send, receive) => {}
        }
    }

    #[tokio::test(start_paused = true)]
    async fn answers_a_ping_while_a_request_is_in_progress() {
        let (near, far) = duplex(1024);
        let (_link, carry) = start(near);
        let mut peer = Peer::new(far);

        let exchange = async {
            // Nobody takes this message from the queue.
            let request = frame(1, Message::Content("request".to_owned()));
            peer.writer.send(request).await.unwrap();
            peer.writer.send(frame(2, Message::Ping)).await.unwrap();
            while peer.receive().await != frame(2, Message::Pong) {}
        };

        tokio::select! {
            result = carry => panic!("no answer came: {result:?}"),
            () = exchange => {}
        }
    }

    #[tokio::test(start_paused = true)]
    async fn asks_at_once_for_a_sign_of_life() {
        let (near, far) = duplex(1024);
        let (mut link, carry) = start(near);
        let mut peer = Peer::new(far);
        tokio::spawn(carry);

        // The first ping is sent automatically. Its late pong does not prove the peer is still alive now.
        let first = peer.receive().await;
        sleep(Duration::from_secs(1)).await;

        let asked = Instant::now();
        let answer = tokio::spawn(async move { link.probe.is_answered().await });
        let second = peer.receive().await;
        assert_eq!(asked.elapsed(), Duration::ZERO);

        let pong = |ping: &Frame<_>| frame(ping.request_id, Message::Pong);
        peer.writer.send(pong(&first)).await.unwrap();
        sleep(Duration::from_secs(1)).await;
        assert!(!answer.is_finished());

        peer.writer.send(pong(&second)).await.unwrap();
        assert!(answer.await.unwrap());
    }

    /// The peer could send an unsolicited pong before any ping is sent.
    #[tokio::test(start_paused = true)]
    async fn ignores_an_answer_to_a_ping_that_was_never_sent() {
        let (near, far) = duplex(1024);
        let (mut link, carry) = start(near);
        let mut peer = Peer::new(far);
        tokio::spawn(carry);

        let early = frame(u64::MAX, Message::Pong);
        peer.writer.send(early).await.unwrap();
        sleep(Duration::from_secs(1)).await;

        let answer = timeout(Duration::from_secs(2), link.probe.is_answered()).await;
        assert!(answer.is_err(), "it counts");
        assert_eq!(*link.round_trip.borrow(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn has_no_sign_of_life_after_its_end() {
        let (near, far) = duplex(1024);
        let (mut link, carry) = start(near);
        tokio::spawn(carry);

        drop(far);
        assert!(!link.probe.is_answered().await);
    }

    #[tokio::test(start_paused = true)]
    async fn measures_the_round_trip() {
        const DELAY: Duration = Duration::from_millis(200);

        let (near, far) = duplex(1024);
        let (mut link, carry) = start(near);
        let mut peer = Peer::new(far);

        let answer = async {
            // A second ping checks that round-trip time is measured from each ping rather than connection
            // start.
            for _ in 0..2 {
                let ping = peer.receive().await;
                assert_eq!(ping.message, Message::Ping);

                sleep(DELAY).await;
                let pong = frame(ping.request_id, Message::Pong);
                peer.writer.send(pong).await.unwrap();

                link.round_trip.changed().await.unwrap();
                let measured = link.round_trip.borrow_and_update().unwrap();
                assert_eq!(measured.as_millis(), DELAY.as_millis());
            }
        };

        tokio::select! {
            result = carry => panic!("the connection ended: {result:?}"),
            () = answer => {}
        }
    }
}

/// Tests when one side stops reading incoming messages and its outgoing queue fills up.
mod full_queues {
    use super::*;

    /// Sends messages from both ends of a connection for as long as there is space.
    async fn fill(outgoing: mpsc::Sender<Frame<String>>, far: WriteHalf<DuplexStream>) {
        let near = async { while outgoing.send(frame(1, "to far".to_owned())).await.is_ok() {} };

        let mut writer = FramedWrite::new(far, Codec::new());
        let message = frame(1, Message::Content("to near".to_owned()));
        let far = async { while writer.send(message.clone()).await.is_ok() {} };

        future::join(near, far).await;
    }

    #[tokio::test(start_paused = true)]
    async fn end_the_connection_when_the_other_side_is_frozen() {
        let (near, far) = duplex(1024);
        let (link, carry) = start(near);
        let (_far_reader, far_writer) = split(far);
        tokio::spawn(fill(link.outgoing, far_writer));

        let started = Instant::now();
        let result = timeout(4 * SILENCE_LIMIT, carry)
            .await
            .expect("the connection stays open");

        assert!(matches!(result, Err(LinkError::Silent)));
        assert_eq!(started.elapsed().as_secs(), 15);

        drop(link.incoming);
    }

    #[tokio::test(start_paused = true)]
    async fn keep_the_connection_while_the_other_side_reads_slowly() {
        let (near, far) = duplex(1024);
        let (link, carry) = start(near);
        let (mut far_reader, far_writer) = split(far);
        tokio::spawn(fill(link.outgoing, far_writer));

        let read = async {
            for _ in 0..10 {
                sleep(SILENCE_LIMIT - PING_INTERVAL).await;
                far_reader.read_u8().await.unwrap();
            }
        };

        tokio::select! {
            result = carry => panic!("the connection ended: {result:?}"),
            () = read => {}
        }

        drop(link.incoming);
    }

    /// The peer stays quiet until right before the silence limit, sends messages, and reads a byte after
    /// the limit.
    #[tokio::test(start_paused = true)]
    async fn keep_the_connection_when_messages_have_just_arrived() {
        let (near, far) = duplex(1024);
        let (link, carry) = start(near);
        let (mut far_reader, far_writer) = split(far);
        let outgoing = link.outgoing.clone();

        let exchange = async {
            sleep(SILENCE_LIMIT - Duration::from_secs(1)).await;
            tokio::spawn(fill(outgoing, far_writer));
            sleep(Duration::from_secs(2)).await;
            far_reader.read_u8().await.unwrap();
        };

        let block = async {
            while link
                .outgoing
                .send(frame(1, "to far".to_owned()))
                .await
                .is_ok()
            {}
        };

        tokio::select! {
            result = carry => panic!("the connection ended: {result:?}"),
            () = block => unreachable!("the other side takes nothing"),
            () = exchange => {}
        }

        drop(link.incoming);
    }
}

mod ending {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn sends_the_messages_that_wait_before_it_ends() {
        let (near, far) = duplex(1024);
        let (link, carry) = start(near);

        let send = async move {
            for id in 0..3 {
                let message = frame(id, "last words".to_owned());
                link.outgoing.send(message).await.unwrap();
            }
            drop(link);
        };
        let (result, ()) = future::join(carry, send).await;
        result.unwrap();

        let mut peer = Peer::new(far);
        let mut ids = Vec::new();
        while let Some(frame) = peer.reader.next().await {
            let frame = frame.unwrap();
            if matches!(frame.message, Message::Content(_)) {
                ids.push(frame.request_id);
            }
        }

        assert_eq!(ids, [0, 1, 2]);
    }

    /// The first ping fails because the peer has already closed its end. Because `select!` chooses
    /// randomly between reading and writing, repeat 32 times to catch any lost message.
    #[tokio::test(start_paused = true)]
    async fn receives_what_the_other_side_sent_before_it_left() {
        for _ in 0..32 {
            let (near, far) = duplex(1024);
            let mut peer = Peer::new(far);
            let message = frame(1, Message::Content("last words".to_owned()));
            peer.writer.send(message).await.unwrap();
            drop(peer);

            let (mut link, carry) = start(near);
            carry.await.unwrap();
            let received = link.incoming.recv().await;
            assert_eq!(received, Some(frame(1, "last words".to_owned())));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn reports_a_connection_that_is_cut_inside_a_message() {
        let (near, mut far) = duplex(1024);
        let (_link, carry) = start(near);

        // A 4-byte frame header announcing a 9-byte payload, with no payload following it.
        far.write_all(&[0, 0, 0, 9]).await.unwrap();
        far.shutdown().await.unwrap();

        assert_cut(&carry.await.unwrap_err());
    }
}

mod over_a_stream {
    use super::*;

    fn start(
        connection: DuplexStream,
    ) -> (
        Link<String, String>,
        impl Future<Output = Result<(), LinkError>>,
    ) {
        let (reader, writer) = split(connection);
        let reader: Reader = Box::new(reader);
        let frames = FramedRead::new(reader, FrameCodec::new());
        let (link, _, carry) = link_over_stream(frames, Box::new(writer), QUEUE_LENGTH);
        (link, carry)
    }

    /// Sends a record every 10 seconds, which carries no bytes and confirms none.
    async fn stay_without_receiving(mut peer: DuplexStream) {
        let nothing = Acknowledgement {
            received: 0,
            delivered: 0,
        };
        let mut record = BytesMut::new();
        encode_acknowledgement(nothing, &mut record);

        while peer.write_all(&record).await.is_ok() {
            sleep(Duration::from_secs(10)).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stays_open_while_records_arrive_without_a_message() {
        let (near, far) = duplex(1024);
        let (_link, carry) = start(near);
        tokio::spawn(stay_without_receiving(far));

        let ended = timeout(4 * SILENCE_LIMIT, carry).await;
        assert!(ended.is_err(), "the connection ended: {ended:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn loses_no_message_when_it_ends() {
        let (near, far) = duplex(1024);
        let (near, carry_near) = start(near);
        let (mut far, carry_far) = start(far);
        let ended = tokio::spawn(future::join(carry_near, carry_far));

        let count = 2 * QUEUE_LENGTH as u64;
        for id in 0..count {
            let message = frame(id, "x".repeat(100_000));
            near.outgoing.send(message).await.unwrap();
        }
        drop(near);

        // The connection has ended by the time that the last messages are taken.
        sleep(SILENCE_LIMIT).await;
        for id in 0..count {
            assert_eq!(far.incoming.recv().await.unwrap().request_id, id);
        }
        assert!(matches!(ended.await.unwrap(), (Ok(()), Ok(()))));
    }

    #[tokio::test(start_paused = true)]
    async fn ends_after_15_seconds_when_the_last_message_is_never_received() {
        let (near, far) = duplex(1024);
        let (link, carry) = start(near);
        tokio::spawn(stay_without_receiving(far));

        let message = frame(1, "last words".to_owned());
        link.outgoing.send(message).await.unwrap();
        let started = Instant::now();
        drop(link);
        let result = timeout(2 * SILENCE_LIMIT, carry)
            .await
            .expect("the connection stays open");

        assert!(matches!(result, Err(LinkError::Silent)));
        assert_eq!(started.elapsed().as_secs(), 15);
    }

    #[tokio::test(start_paused = true)]
    async fn reports_a_connection_that_is_cut_inside_a_message() {
        let (near, mut far) = duplex(1024);
        let (_link, carry) = start(near);

        let mut record = BytesMut::new();
        encode_piece(0, &[0, 0, 0, 9], &mut record);
        far.write_all(&record).await.unwrap();
        far.shutdown().await.unwrap();

        assert_cut(&carry.await.unwrap_err());
    }
}
