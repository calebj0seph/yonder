use std::time::Duration;

use futures_util::future::{join, join_all};
use tokio::{
    io::{AsyncWriteExt, duplex, split},
    sync::watch,
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_util::codec::FramedRead;

use super::*;
use crate::{
    protocol::{frame::FrameCodec, hello::ServerDetails},
    server::index::tests::many_files,
    transport::{
        link::{Link, LinkError, Probe, QUEUE_LENGTH, link_over_stream},
        process::Reader,
        stream::{Connections, tests::no_connections},
    },
};

fn connection(
    link: Link<Request, Reply>,
    connections: Connections,
    ended: JoinHandle<Result<(), LinkError>>,
) -> Connection {
    Connection {
        software_version: String::new(),
        server: ServerDetails {
            root: "/srv/yonder".to_owned(),
            home: None,
            is_sandboxed: true,
            boot_id: None,
            ignores_case: false,
            pipes: None,
        },
        round_trip: Default::default(),
        link,
        connections,
        ended,
        ssh: None,
    }
}

/// Fake server side of a primary connection driven directly by the test.
struct Server {
    requests: mpsc::Receiver<Frame<Request>>,
    replies: mpsc::Sender<Frame<Reply>>,
}

impl Server {
    fn connect() -> (Primary, Self) {
        let (outgoing, requests) = mpsc::channel(100);
        let (replies, incoming) = mpsc::channel(1);

        let link = Link {
            outgoing,
            incoming,
            round_trip: watch::channel(None).1,
            probe: Probe::new().0,
        };
        let connection = connection(link, no_connections(), tokio::spawn(std::future::pending()));

        let primary = Primary::new("devbox".to_owned(), connection, Budget::default());
        (primary, Self { requests, replies })
    }

    async fn reply(&self, request_id: u64, message: Reply) {
        let reply = Frame {
            request_id,
            message,
        };
        self.replies.send(reply).await.unwrap();
    }
}

/// After a restart, several syncs can request the server's index concurrently.
#[tokio::test]
async fn large_indexes_of_several_syncs_arrive_at_the_same_time() {
    const COUNT: usize = 3;

    // Each index takes about 11 MiB, fitting together within the 48 MiB test budget.
    let index = many_files(10_000);
    let entries: Vec<_> = index.clone().into_iter().collect();

    let (primary, mut server) = Server::connect();
    let compare = async |number| {
        let key = SyncKey {
            name: format!("sync-{number}").try_into().unwrap(),
            id: Id::random(),
        };
        let digest = Digest::of(&Index::new());
        primary.compare_index(key, digest, FileCheck::Changed).await
    };

    let serve = async {
        let mut ids = Vec::new();
        for _ in 0..COUNT {
            ids.push(server.requests.recv().await.unwrap().request_id);
        }

        for part in entries.chunks(500) {
            for id in &ids {
                server.reply(*id, Reply::IndexPart(part.to_vec())).await;
            }
        }

        for id in ids {
            server.reply(id, Reply::IndexEnd).await;
        }
    };

    let (compared, ()) = tokio::join!(join_all((0..COUNT).map(compare)), serve);
    for result in compared {
        let received = result.unwrap().index.unwrap();
        assert!(**received == index, "an index is wrong");
    }
}

#[tokio::test(start_paused = true)]
async fn a_data_root_of_a_newer_version_has_the_same_error_as_before_the_connection() {
    let (primary, mut server) = Server::connect();
    let answer = async {
        let request = server.requests.recv().await.unwrap();
        let reason = Failure("a newer version of Yonder has used it".to_owned());
        server
            .reply(request.request_id, Reply::RootTooNew(reason))
            .await;
    };

    let (opened, ()) = tokio::join!(primary.open_root(Id::random()), answer);
    let error = opened.unwrap_err();
    assert_eq!(error.code, "server-root-unusable");
    assert!(error.message.contains("newer version"), "{error:?}");
    assert!(error.hint.unwrap().contains("that version or a newer one"));
}

/// The hello refuses a data root with control characters, but not with characters that hide or reorder text.
#[tokio::test(start_paused = true)]
async fn a_data_root_of_another_client_is_shown_with_its_invisible_characters() {
    let (mut primary, mut server) = Server::connect();
    primary.root = "/srv/yon\u{202e}der".to_owned();

    let answer = async {
        let request = server.requests.recv().await.unwrap();
        server
            .reply(request.request_id, Reply::RootOfOtherClient)
            .await;
    };
    let (checked, ()) = tokio::join!(primary.check_owner(Id::random(), ""), answer);
    let message = checked.unwrap_err().message;
    assert!(message.contains(r"`/srv/yon\u{202e}der`"), "{message}");
}

/// Without closing the connection, a misbehaving server could keep sending unwanted parts.
#[tokio::test(start_paused = true)]
async fn an_unexpected_part_closes_the_connection() {
    let (primary, mut server) = Server::connect();
    let list = primary.list_syncs();

    let answer = async {
        let request = server.requests.recv().await.unwrap();
        let part = many_files(1).into_iter().collect();
        server
            .reply(request.request_id, Reply::IndexPart(part))
            .await;
        server.replies.closed().await;
    };

    let exchange = async { tokio::join!(list, answer) };
    let (listed, ()) = timeout(Duration::from_secs(10), exchange)
        .await
        .expect("the connection stays open");

    let error = listed.unwrap_err();
    assert_eq!(error.code, SERVER_FAILED);
    assert!(error.message.contains("devbox"), "{error:?}");
}

/// The link reports no error when the cut is between two messages, even if it is inside a record of the
/// stream.
#[tokio::test(start_paused = true)]
async fn a_request_that_waits_fails_when_the_connection_is_cut() {
    let (near, mut far) = duplex(1024);
    let (reader, writer) = split(near);
    let reader: Reader = Box::new(reader);
    let (link, connections, carry) = link_over_stream(
        FramedRead::new(reader, FrameCodec::new()),
        Box::new(writer),
        QUEUE_LENGTH,
    );
    let connection = connection(link, connections, tokio::spawn(carry));
    let primary = Primary::new("devbox".to_owned(), connection, Budget::default());

    let cut = async {
        sleep(Duration::from_secs(1)).await;
        // The length of a record with 9 bytes, of which only one follows.
        far.write_all(&[0, 9, 0]).await.unwrap();
        drop(far);
    };
    let (answer, ()) = join(primary.list_syncs(), cut).await;

    let error = answer.unwrap_err();
    assert_eq!(error.code, CONNECTION_LOST);
    assert!(
        error.message.ends_with("connection closed"),
        "{}",
        error.message
    );
}
