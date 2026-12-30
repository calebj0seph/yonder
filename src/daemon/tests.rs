use std::{cell::Cell, future::pending};

use futures_util::future::join_all;
use serde::de::IgnoredAny;
use tokio::sync::oneshot;

use super::{fake::Network, *};
use crate::{
    daemon::{fake::Condition, servers::DialHelper},
    ipc::{
        exec::ExecRequest,
        flush::FlushReport,
        sync::{FlushedSyncs, Reports, Stopped, SyncRequest},
    },
    protocol::{
        exec::ShellCommand,
        message::{self as protocol, Reply},
    },
    sync::{index::Entry, name::SyncName},
    test_directory::TestDirectory,
};

/// Serves the endpoint of a daemon in a temporary directory. The daemon ends with the test.
async fn serving(syncs: Arc<Syncs>) -> (TestDirectory, StateDirectory) {
    let parent = TestDirectory::new();
    let directory = StateDirectory::at(parent.path().join("yonder")).unwrap();

    let endpoint = Endpoint::new(directory.path()).unwrap();
    endpoint.write(&directory.endpoint()).unwrap();
    let lock = directory.lock().await.unwrap();
    let mut listener = endpoint.listen().unwrap();

    tokio::spawn(async move {
        serve(&mut listener, endpoint, syncs).await;
        drop(lock);
    });

    (parent, directory)
}

#[tokio::test]
async fn answers_many_commands_that_stay_connected() {
    let (_parent, directory) = serving(Network::new(&[]).syncs()).await;

    let mut commands = Vec::new();
    for _ in 0..200 {
        let daemon = connect(&directory).await.unwrap().unwrap();
        commands.push(daemon.require_our_build().unwrap());
    }

    for command in &mut commands {
        let status = command.status().await.unwrap();
        assert_eq!(status.process_id, std::process::id());
    }
}

/// A sandbox can hide the endpoint file from a program and still let it connect.
#[tokio::test]
async fn answers_nothing_to_a_program_that_does_not_know_the_key() {
    let (_parent, directory) = serving(Network::new(&[]).syncs()).await;
    let endpoint = Endpoint::read(&directory.endpoint()).unwrap();
    let mut program = endpoint.open().await.unwrap();

    program.send(&[0; 32]).await.unwrap();
    let greeting = program.receive::<IgnoredAny>().await;
    assert!(matches!(greeting, Ok(Some(_))), "{greeting:?}");

    program.send(&[0; 32]).await.unwrap();
    // Sending fails when the daemon has closed the connection already.
    let _ = program.send(&Request::Status).await;

    let answer = program.receive::<IgnoredAny>().await;
    assert!(!matches!(answer, Ok(Some(_))), "{answer:?}");
}

#[tokio::test]
async fn closes_the_connection_of_a_program_that_proves_nothing() {
    let (_parent, directory) = serving(Network::new(&[]).syncs()).await;
    let endpoint = Endpoint::read(&directory.endpoint()).unwrap();
    let mut program = endpoint.open().await.unwrap();

    let closed =
        tokio::time::timeout(Duration::from_secs(10), program.receive::<IgnoredAny>()).await;
    let closed = closed.expect("the connection stays open");
    assert!(!matches!(closed, Ok(Some(_))), "{closed:?}");
}

#[tokio::test]
async fn answers_a_command_while_many_programs_prove_nothing() {
    let (_parent, directory) = serving(Network::new(&[]).syncs()).await;
    let endpoint = Endpoint::read(&directory.endpoint()).unwrap();

    // A Windows named pipe allows fewer than 300 instances, so 300 stalled peers would exhaust it without
    // timeouts. On macOS, a socket refuses connections once 128 wait in the backlog, and real commands retry.
    let count = if cfg!(target_os = "macos") { 100 } else { 300 };
    let programs = join_all((0..count).map(|_| endpoint.open()));

    let connected = async { tokio::join!(programs, connect(&directory)) };
    let connected = tokio::time::timeout(Duration::from_secs(10), connected).await;
    let (programs, daemon) = connected.expect("the programs hold every connection");
    assert!(programs.iter().all(Result::is_ok));

    let mut daemon = daemon.unwrap().unwrap().require_our_build().unwrap();
    daemon.status().await.unwrap();
}

#[tokio::test]
async fn finishes_a_request_of_a_command_that_has_gone() {
    let network = Network::new(&["devbox"]);
    let (_parent, directory) = serving(network.syncs()).await;

    let request = SyncRequest::Create {
        base: None,
        skipped: None,
        is_watched: false,
        name: "my-project".to_owned().try_into().unwrap(),
        directory: network.path("devbox"),
        servers: network.config().servers.into_keys().collect(),
    };

    let endpoint = Endpoint::read(&directory.endpoint()).unwrap();
    let (mut command, _) = endpoint.connect().await.unwrap();
    command.send(&Request::Sync(request)).await.unwrap();
    drop(command);

    let created = network.path("devbox/my-project");
    let wait = async {
        while !created.exists() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(10), wait).await;
    waited.expect("the daemon gave up");

    let daemon = connect(&directory).await.unwrap().unwrap();
    let mut daemon = daemon.require_our_build().unwrap();
    let reports: Reports = daemon.ask(SyncRequest::List).await.unwrap();
    assert_eq!(reports.syncs.len(), 1);
}

fn my_project() -> SyncName {
    "my-project".to_owned().try_into().unwrap()
}

fn flush_request() -> Request {
    Request::Sync(SyncRequest::Flush {
        syncs: FlushedSyncs::Named([my_project()].into()),
        servers: Default::default(),
        time_limit: None,
    })
}

/// Creates a network with `my-project` on `devbox`, then configures `devbox` to reply using `answer`.
async fn with_strange_server(answer: fn(&protocol::Request) -> Vec<Reply>) -> Network {
    let network = Network::new(&["devbox"]);
    std::fs::create_dir(network.path("my-project")).unwrap();

    let create = SyncRequest::Create {
        base: None,
        skipped: None,
        is_watched: false,
        name: my_project(),
        directory: network.path("my-project"),
        servers: network.config().servers.into_keys().collect(),
    };
    let created = network.syncs().answer(create).await;
    assert!(created.text.starts_with(r#"{"Ok""#));

    network.set("devbox", Condition::Answers(answer));
    network
}

/// Otherwise an abandoned verification would block subsequent commands for as long as the server takes.
#[tokio::test]
async fn ends_a_verification_when_its_command_has_gone() {
    // The server never answers a comparison.
    let network = with_strange_server(|_| Vec::new()).await;
    let (_parent, directory) = serving(network.syncs()).await;

    let endpoint = Endpoint::read(&directory.endpoint()).unwrap();
    let (mut command, _) = endpoint.connect().await.unwrap();
    let verify = SyncRequest::Verify {
        name: my_project(),
        servers: Default::default(),
    };
    command.send(&Request::Sync(verify)).await.unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(command);

    let daemon = connect(&directory).await.unwrap().unwrap();
    let mut daemon = daemon.require_our_build().unwrap();
    let stop = daemon.ask::<Stopped>(SyncRequest::Stop { name: my_project() });
    let stopped = tokio::time::timeout(Duration::from_secs(10), stop).await;
    stopped.expect("the sync is still in use").unwrap();
}

/// The server can stall while working, or send `Reply::Working` indefinitely on purpose.
#[tokio::test]
async fn a_flush_whose_command_has_gone_gives_way_to_other_commands() {
    thread_local!(static HAS_STARTED: Cell<bool> = const { Cell::new(false) });

    let exec = || {
        Request::Exec(ExecRequest {
            sync: my_project(),
            server: "devbox".to_owned().try_into().unwrap(),
            command: ShellCommand::Text(b"true".to_vec()),
            has_input: false,
        })
    };
    let stop = || SyncRequest::Stop { name: my_project() };
    let start = || SyncRequest::Start {
        name: my_project(),
        is_watched: false,
    };
    let delete = || SyncRequest::Delete {
        name: my_project(),
        servers: [].into(),
        skips_unreachable: false,
        is_confirmed: true,
    };

    for request in [flush_request(), exec()] {
        for next in [stop(), start(), delete()] {
            HAS_STARTED.set(false);
            let network = with_strange_server(|request| match request {
                protocol::Request::CompareIndex { .. } => {
                    HAS_STARTED.set(true);
                    let file = ("file".to_owned().try_into().unwrap(), Entry::Directory);
                    vec![Reply::IndexPart(vec![file]), Reply::Working]
                }
                protocol::Request::DeleteSync(_) => vec![Reply::SyncDeleted {
                    had_directory: true,
                }],
                _ => Vec::new(),
            })
            .await;

            let helper: DialHelper = Box::new(|_| Box::pin(pending()));
            let (_parent, directory) = serving(network.syncs_with_helper(helper)).await;

            let endpoint = Endpoint::read(&directory.endpoint()).unwrap();
            let (mut command, _) = endpoint.connect().await.unwrap();
            command.send(&request).await.unwrap();
            while !HAS_STARTED.get() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            drop(command);

            let daemon = connect(&directory).await.unwrap().unwrap();
            let mut daemon = daemon.require_our_build().unwrap();

            let case = format!("{next:?} after {request:?}");
            let answer = tokio::spawn(async move { daemon.ask::<IgnoredAny>(next).await });

            // `stop` waits up to a minute for the server's last answer.
            tokio::time::pause();
            for _ in 0..120 {
                tokio::time::advance(Duration::from_secs(1)).await;
                // Yield between ticks so in-flight messages are processed before the paused clock triggers
                // timeouts.
                for _ in 0..100 {
                    tokio::task::yield_now().await;
                }
            }

            tokio::time::resume();
            // Resume real time because disk I/O runs outside the paused clock.
            let answer = tokio::time::timeout(Duration::from_secs(10), answer).await;
            answer.expect(&case).unwrap().unwrap();
        }
    }
}

/// A command can disconnect after the daemon has already sent the flush report.
#[tokio::test]
async fn what_a_flush_restored_is_known_until_a_command_has_it() {
    let network = Network::new(&["devbox"]);
    std::fs::create_dir(network.path("my-project")).unwrap();
    std::fs::write(network.path("my-project/file"), "ours").unwrap();
    let (_parent, directory) = serving(network.syncs()).await;

    let daemon = async || {
        let daemon = connect(&directory).await.unwrap().unwrap();
        daemon.require_our_build().unwrap()
    };

    let create = SyncRequest::Create {
        base: None,
        skipped: None,
        is_watched: false,
        name: my_project(),
        directory: network.path("my-project"),
        servers: network.config().servers.into_keys().collect(),
    };
    let _: IgnoredAny = daemon().await.ask(create).await.unwrap();

    let flush = async |is_confirmed: bool| {
        let request = SyncRequest::Flush {
            syncs: FlushedSyncs::Named([my_project()].into()),
            servers: Default::default(),
            time_limit: None,
        };

        let mut daemon = daemon().await;
        let mut report: FlushReport = daemon.ask(request).await.unwrap();
        if is_confirmed {
            daemon.confirm().await;
        }

        let copy = report.syncs.remove(0).servers.remove(0);
        copy.changes.unwrap().restored.paths
    };

    assert_eq!(flush(true).await, [""; 0]);

    std::fs::write(network.path("devbox/my-project/file"), "theirs").unwrap();
    assert_eq!(flush(false).await, ["file"]);
    assert_eq!(flush(true).await, ["file"]);
    assert_eq!(flush(true).await, [""; 0]);

    // Disconnect while the flush is in progress, so it finishes on its own and keeps the restored path until
    // confirmed.
    let theirs = network.path("devbox/my-project/file");
    std::fs::write(&theirs, "theirs").unwrap();

    let (has_started, started) = oneshot::channel();
    let is_meant =
        |request: &protocol::Request| matches!(request, protocol::Request::CompareIndex { .. });
    network.before("devbox", is_meant, || has_started.send(()).unwrap());

    let endpoint = Endpoint::read(&directory.endpoint()).unwrap();
    let (mut command, _) = endpoint.connect().await.unwrap();
    command.send(&flush_request()).await.unwrap();
    started.await.unwrap();
    drop(command);

    while std::fs::read_to_string(&theirs).ok().as_deref() != Some("ours") {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    assert_eq!(flush(true).await, ["file"]);
    assert_eq!(flush(true).await, [""; 0]);
}
