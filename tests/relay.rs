//! Tests of extra connections with real `yonder serve` processes in their sandbox.
#![cfg(has_server)]

use std::{process::Stdio, time::Duration};

use tempfile::TempDir;
use tokio::{
    process::{Child, ChildStdin, ChildStdout, Command},
    time::timeout,
};
use tokio_io_timeout::TimeoutReader;
use yonder::{
    protocol::{
        frame::Frame,
        hello::{ClientDetails, Greeting, Role, ServerDetails, greet_server},
        message::{Message, Reply, Request},
    },
    sync::id::Id,
    transport::{
        link::{LimitedReader, Link, QUEUE_LENGTH, link},
        stream::MAX_CONNECTIONS,
    },
};

const TIME_LIMIT: Duration = Duration::from_secs(10);

/// A `yonder serve` process that has answered the hello.
struct Server {
    process: Child,
    input: ChildStdin,
    greeting: Greeting<ServerDetails, LimitedReader<ChildStdout>, Message<Reply>>,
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
        let output = Box::pin(TimeoutReader::new(process.stdout.take().unwrap()));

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
    process: Child,
}

impl First {
    async fn start(root: &TempDir) -> Self {
        let Server {
            process,
            input,
            greeting,
        } = Server::start(root, Role::Primary).await;
        let (link, carry) = link(greeting.frames, input, QUEUE_LENGTH);
        tokio::spawn(carry);

        let mut first = Self { link, process };
        let client = Id::random();
        let opened = first.request(Request::OpenRoot { client }).await;
        assert_eq!(opened, Reply::RootOpened);
        first
    }

    async fn request(&mut self, message: Request) -> Reply {
        let request = Frame {
            request_id: 1,
            message,
        };
        self.link.outgoing.send(request).await.unwrap();
        let reply = timeout(TIME_LIMIT, self.link.incoming.recv()).await;
        reply.expect("no reply came").unwrap().message
    }

    async fn add(&mut self, relay: &Server) -> Reply {
        let name = relay.pipes();
        self.request(Request::AddRelay { name }).await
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
}
