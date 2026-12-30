use std::time::Duration;

use futures_util::{SinkExt, future};
use proptest::prelude::*;
use tokio::{
    io::{AsyncReadExt, BufWriter, duplex, sink, split},
    time::timeout,
};
use tokio_util::codec::FramedWrite;

use super::*;
use crate::protocol::frame::Frame;

const CLIENT: ClientDetails = ClientDetails {
    role: Role::Bulk,
    session: SessionId([7; 16]),
};

fn server_details() -> ServerDetails {
    ServerDetails {
        root: "/srv/yonder".to_owned(),
        home: Some("/home/user".to_owned()),
        is_sandboxed: true,
        boot_id: None,
        ignores_case: false,
    }
}

/// Encodes the `ServerDetails` payload a server sends after its version header when accepting a client.
fn accepted() -> Vec<u8> {
    postcard::to_stdvec(&Ok::<_, Refusal>(server_details())).unwrap()
}

/// Our protocol version, which takes one byte.
const OURS: u8 = PROTOCOL_VERSION as u8;
const OTHER: u8 = OURS + 1;

/// Timeout to fail a test if the two sides deadlock. With a paused clock, it fires immediately.
const TIME_LIMIT: Duration = Duration::from_secs(1);

/// Feeds `bytes` to `greet_server` as the server's output and then closes the stream.
async fn greet_server_that_sends(
    bytes: &[u8],
) -> Result<Greeting<ServerDetails, &[u8], ()>, HelloError> {
    greet_server(bytes, &mut sink(), &CLIENT).await
}

/// Builds a hello from the documented layout.
fn hello(protocol: u8, software: &str, details: &[u8]) -> Vec<u8> {
    let software_length = u8::try_from(software.len()).unwrap();
    let body = [&[protocol, software_length], software.as_bytes(), details].concat();
    let length = u8::try_from(body.len()).unwrap();
    [b"\0yonder\n\0", &[length][..], &body].concat()
}

mod exchange {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn tells_each_side_about_the_other() {
        let (client, server) = duplex(1024);
        let (client_reader, client_writer) = split(client);
        let (server_reader, server_writer) = split(server);

        // A buffered writer holds a hello back until it is flushed.
        let mut client_writer = BufWriter::new(client_writer);
        let mut server_writer = BufWriter::new(server_writer);

        let (from_server, from_client) = timeout(
            TIME_LIMIT,
            future::try_join(
                greet_server::<_, _, ()>(client_reader, &mut client_writer, &CLIENT),
                greet_client::<_, _, ()>(server_reader, &mut server_writer, &server_details()),
            ),
        )
        .await
        .expect("each side waits for the other")
        .unwrap();

        assert_eq!(from_server.software_version, env!("CARGO_PKG_VERSION"));
        assert_eq!(from_client.software_version, env!("CARGO_PKG_VERSION"));
        assert_eq!(from_client.details, CLIENT);
        assert_eq!(from_server.details, server_details());
    }

    #[tokio::test]
    async fn accepts_a_hello_that_arrives_in_two_parts() {
        let bytes = hello(OURS, "0.1.0", &accepted());
        for middle in 1..bytes.len() {
            let (start, end) = bytes.split_at(middle);
            let greeting =
                greet_server::<_, _, ()>(AsyncReadExt::chain(start, end), &mut sink(), &CLIENT)
                    .await
                    .unwrap();
            assert_eq!(greeting.software_version, "0.1.0");
        }
    }

    #[tokio::test]
    async fn keeps_a_frame_that_arrives_with_the_hello() {
        let frame = Frame {
            request_id: 5,
            message: "first".to_owned(),
        };
        let mut writer = FramedWrite::new(hello(OURS, "0.1.0", &accepted()), FrameCodec::new());
        writer.send(frame.clone()).await.unwrap();

        let bytes = writer.into_inner();
        let mut greeting = greet_server(&bytes[..], &mut sink(), &CLIENT)
            .await
            .unwrap();
        assert_eq!(greeting.frames.next().await.unwrap().unwrap(), frame);
    }

    #[tokio::test]
    async fn reports_the_reason_for_a_refusal() {
        let refusal = Refusal::SandboxUnavailable("reason".to_owned());
        let mut sent = Vec::new();
        refuse_client(&mut sent, &refusal).await.unwrap();

        let error = greet_server_that_sends(&sent).await.unwrap_err();
        assert!(matches!(error, HelloError::Refused(received) if received == refusal));
    }

    /// Server paths appear in CLI messages and logs, so control characters must be rejected.
    #[tokio::test]
    async fn refuses_a_path_with_a_control_character() {
        let bad = || "/srv/\u{1b}[2J\nyonder".to_owned();
        for details in [
            ServerDetails {
                root: bad(),
                ..server_details()
            },
            ServerDetails {
                home: Some(bad()),
                ..server_details()
            },
        ] {
            let encoded_details = postcard::to_stdvec(&Ok::<_, Refusal>(details)).unwrap();
            let hello = hello(OURS, "0.1.0", &encoded_details);
            let error = greet_server_that_sends(&hello).await.unwrap_err();
            assert!(matches!(error, HelloError::ControlCharacter));
        }
    }

    #[tokio::test]
    async fn reports_a_connection_that_closes_first() {
        let error = greet_server_that_sends(b"").await.unwrap_err();
        assert!(matches!(error, HelloError::Closed));
    }

    #[tokio::test]
    async fn rejects_details_meant_for_the_other_side() {
        let from_client = encode(MAGIC, &CLIENT).unwrap();
        let error = greet_server_that_sends(&from_client).await.unwrap_err();
        assert!(matches!(error, HelloError::Encoding(_)));
    }
}

mod versions {
    use super::*;

    #[test]
    fn keeps_the_encoding_that_every_version_reads() {
        let details = [&[1][..], &[7; 16]].concat();
        let expected = hello(OURS, env!("CARGO_PKG_VERSION"), &details);
        assert_eq!(encode(MAGIC, &CLIENT).unwrap(), expected);
    }

    #[tokio::test]
    async fn reports_both_versions_when_the_details_are_unknown() {
        let newer = hello(OTHER, "9.0.0\x1b", b"details from a later version");
        let error = greet_server_that_sends(&newer).await.unwrap_err();

        assert_eq!(
            error.to_string(),
            format!(
                "protocol version mismatch: this side uses version {OURS} (yonder {}), \
                 and the other side uses version {OTHER} (yonder 9.0.0\\u{{1b}})",
                env!("CARGO_PKG_VERSION")
            )
        );
    }

    #[tokio::test]
    async fn answers_a_client_with_another_version() {
        let mut sent = Vec::new();
        let newer = hello(OTHER, "9.0.0", &[]);
        let result = greet_client::<_, _, ()>(&newer[..], &mut sent, &server_details()).await;

        assert!(matches!(result, Err(HelloError::VersionMismatch { .. })));
        assert_eq!(sent, hello(OURS, env!("CARGO_PKG_VERSION"), &accepted()));
    }
}

mod other_output {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn reports_short_text_while_the_connection_stays_open() {
        let (client, mut server) = duplex(1024);
        server.write_all(b"hi\n").await.unwrap();
        let (reader, mut writer) = split(client);

        let result = timeout(
            TIME_LIMIT,
            greet_server::<_, _, ()>(reader, &mut writer, &CLIENT),
        )
        .await
        .expect("the client waits for more output");

        assert_eq!(
            result.unwrap_err().to_string(),
            r#"expected a hello, received "hi\n""#
        );
    }

    #[tokio::test]
    async fn limits_the_sample() {
        let text = [b'x'; 1000];
        let error = greet_server_that_sends(&text).await.unwrap_err();
        assert!(matches!(error, HelloError::NotHello { sample } if sample == [b'x'; 256]));
    }

    proptest! {
        #[test]
        fn never_panics(content in prop::collection::vec(any::<u8>(), 0..64)) {
            let length = u16::try_from(content.len()).unwrap().to_be_bytes();
            for bytes in [
                [MAGIC, &content].concat(),
                [MAGIC, &length, &content].concat(),
            ] {
                let mut decoder = HelloDecoder::<ClientDetails> {
                    magic: MAGIC,
                    details: PhantomData,
                };
                let _ = decoder.decode(&mut BytesMut::from(&bytes[..]));
            }
        }
    }
}
