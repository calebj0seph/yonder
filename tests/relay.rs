//! Tests of extra connections with real `yonder serve` processes in their sandbox.
#![cfg(has_server)]

use std::{process::Stdio, time::Duration};

use tempfile::TempDir;
use tokio::{
    process::{Child, ChildStdin, Command},
    time::timeout,
};
use yonder::{
    protocol::{
        content::{Compressed, MAX_CONTENT_LENGTH},
        frame::Frame,
        hello::{ClientDetails, Greeting, Role, ServerDetails, greet_server},
        message::{Message, Reply, Request, SyncKey},
    },
    sync::{
        id::Id,
        index::{ContentId, Entry},
    },
    transport::{
        link::{Link, QUEUE_LENGTH, link_over_stream},
        process::Reader,
        stream::{Connection, Connections, MAX_CONNECTIONS},
    },
};

const TIME_LIMIT: Duration = Duration::from_secs(10);

/// A `yonder serve` process that has answered the hello.
struct Server {
    process: Child,
    input: ChildStdin,
    greeting: Greeting<ServerDetails, Reader, Message<Reply>>,
}

impl Server {
    async fn start(root: &TempDir, role: Role) -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_yonder"))
            .args(["serve", "--stdio", "--root"])
            .arg(root.path().join("root"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut input = process.stdin.take().unwrap();
        let output: Reader = Box::new(process.stdout.take().unwrap());

        let details = ClientDetails { role };
        let greeting = greet_server(output, &mut input, &details).await.unwrap();
        assert!(greeting.details.is_sandboxed);
        Self {
            process,
            input,
            greeting,
        }
    }

    fn pipes(&self) -> Id {
        self.greeting.details.pipes.clone().unwrap()
    }

    async fn end(mut self) {
        let ended = timeout(TIME_LIMIT, self.process.wait()).await;
        assert!(ended.expect("the process goes on").unwrap().success());
    }
}

/// The process that serves the client, with the data root open.
struct First {
    link: Link<Request, Reply>,
    connections: Connections,
    process: Child,
}

impl First {
    async fn start(root: &TempDir) -> Self {
        let Server {
            process,
            input,
            greeting,
        } = Server::start(root, Role::Primary).await;
        let (link, connections, carry) =
            link_over_stream(greeting.frames, Box::new(input), QUEUE_LENGTH);
        tokio::spawn(carry);

        let mut first = Self {
            link,
            connections,
            process,
        };
        let client = Id::random();
        let opened = first.request(Request::OpenRoot { client }).await;
        assert_eq!(opened, Reply::RootOpened);
        first
    }

    async fn request(&mut self, message: Request) -> Reply {
        self.send(message).await;
        self.receive().await
    }

    async fn send(&self, message: Request) {
        let request = Frame {
            request_id: 1,
            message,
        };
        self.link.outgoing.send(request).await.unwrap();
    }

    async fn receive(&mut self) -> Reply {
        let reply = timeout(TIME_LIMIT, self.link.incoming.recv()).await;
        reply.expect("no reply came").unwrap().message
    }

    async fn add(&mut self, relay: &Server) -> Reply {
        let name = relay.pipes();
        self.request(Request::AddRelay { name }).await
    }

    /// Starts a relay and adds its connection on both sides. Returns its process.
    async fn join(&mut self, root: &TempDir) -> Child {
        let relay = Server::start(root, Role::Extra).await;
        assert_eq!(self.add(&relay).await, Reply::RelayAdded);
        let connection = Connection::after_hello(relay.greeting.frames, Box::new(relay.input));
        self.connections.add(connection);
        relay.process
    }
}

#[tokio::test]
async fn a_relay_joins_the_first_process_until_that_ends() {
    let root = tempfile::tempdir().unwrap();
    let mut first = First::start(&root).await;
    let relay = Server::start(&root, Role::Extra).await;

    let pipes = root.path().join("root/.yonder/pipes");
    let up = pipes.join(format!("{}.up", relay.pipes().as_str()));
    assert!(up.exists());
    assert_eq!(first.add(&relay).await, Reply::RelayAdded);

    first.process.kill().await.unwrap();
    relay.end().await;
    assert!(!up.exists());
}

#[tokio::test]
async fn refuses_a_17th_connection_of_a_client() {
    let root = tempfile::tempdir().unwrap();
    let mut first = First::start(&root).await;

    let mut relays = Vec::new();
    for _ in 1..MAX_CONNECTIONS {
        let relay = Server::start(&root, Role::Extra).await;
        assert_eq!(first.add(&relay).await, Reply::RelayAdded);
        relays.push(relay);
    }

    let one_too_many = Server::start(&root, Role::Extra).await;
    let refused = first.add(&one_too_many).await;
    assert!(matches!(refused, Reply::Failed(_)), "{refused:?}");

    // The place of a relay that has ended is free again.
    relays.remove(0).process.kill().await.unwrap();
    let added = async { while first.add(&one_too_many).await != Reply::RelayAdded {} };
    timeout(TIME_LIMIT, added).await.expect("no place is free");
}

#[tokio::test]
async fn a_large_file_arrives_complete_when_a_relay_dies_meanwhile() {
    const PART_COUNT: usize = 200;
    /// Parts that can wait for their reply at once without going over the limit of the server.
    const UNANSWERED: usize = 20;

    let root = tempfile::tempdir().unwrap();
    let mut first = First::start(&root).await;
    let mut relays = Vec::new();
    for _ in 0..3 {
        relays.push(first.join(&root).await);
    }

    let mut content = vec![0; PART_COUNT * MAX_CONTENT_LENGTH];
    getrandom::fill(&mut content).unwrap();
    let key = SyncKey {
        name: "my-project".to_owned().try_into().unwrap(),
        id: Id::random(),
    };
    let created = first.request(Request::CreateSync(key.clone())).await;
    assert_eq!(created, Reply::SyncCreated(Vec::new()));

    let start = Request::StartFile {
        key: key.clone(),
        number: 1,
        path: "file".to_owned().try_into().unwrap(),
        size: content.len() as u64,
        block_length: 8192,
        copies: Vec::new(),
    };
    let parts = content.chunks(MAX_CONTENT_LENGTH).map(|part| {
        let (key, content) = (key.clone(), Compressed::new(part));
        Request::FileData { key, content }
    });
    let end = Request::EndFile {
        key: key.clone(),
        entry: Entry::file(ContentId::of(&content)),
    };
    let place = Request::PlaceFiles {
        key: key.clone(),
        first: 1,
    };

    let stored = Reply::Changed {
        failed: Vec::new(),
        overwritten: Vec::new(),
    };
    let requests = std::iter::once(start).chain(parts).chain([end, place]);
    for (number, request) in requests.enumerate() {
        if number == PART_COUNT / 2 {
            relays[1].kill().await.unwrap();
        }
        if number >= UNANSWERED {
            assert_eq!(first.receive().await, stored);
        }
        first.send(request).await;
    }
    for _ in 0..UNANSWERED {
        assert_eq!(first.receive().await, stored);
    }

    let copied = std::fs::read(root.path().join("root/my-project/file")).unwrap();
    assert!(copied == content, "the copy differs");
}
