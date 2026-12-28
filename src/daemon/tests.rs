use super::{fake::Network, *};
use crate::{
    daemon::fake::Condition,
    ipc::{
        flush::FlushReport,
        sync::{FlushedSyncs, Reports, SyncRequest},
    },
    test_directory::TestDirectory,
};

/// Serves the endpoint of a daemon in a temporary directory. The daemon ends with the test.
async fn serving(syncs: Arc<Syncs>) -> (TestDirectory, StateDirectory) {
    let parent = TestDirectory::new();
    let directory = StateDirectory::at(parent.path().join("yonder")).unwrap();
    let endpoint = Endpoint::new(directory.path()).unwrap();
    endpoint.write(&directory.endpoint()).unwrap();
    let lock = directory.lock().await.unwrap();
    let listener = endpoint.listen().unwrap();
    tokio::spawn(async move {
        serve(listener, endpoint, syncs).await;
        drop(lock);
    });
    (parent, directory)
}

#[tokio::test]
async fn answers_many_commands_that_stay_connected() {
    let (_parent, directory) = serving(Network::new(&[]).syncs()).await;
    let mut commands = Vec::new();
    for _ in 0..300 {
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
async fn answers_nothing_to_a_program_that_does_not_know_the_secret_of_commands() {
    let (_parent, directory) = serving(Network::new(&[]).syncs()).await;
    let file = std::fs::read(directory.endpoint()).unwrap();
    let mut endpoint: serde_json::Value = serde_json::from_slice(&file).unwrap();
    endpoint["command_secret"] = "guessed".into();
    let endpoint: Endpoint = serde_json::from_value(endpoint).unwrap();
    let (mut program, _) = endpoint.connect().await.unwrap();
    // Sending fails when the daemon has closed the connection already.
    let _ = program.send(&Request::Status).await;
    let answer = program.receive::<Status>().await;
    assert!(!matches!(answer, Ok(Some(_))), "{answer:?}");
}

#[tokio::test]
async fn finishes_a_request_of_a_command_that_has_gone() {
    let network = Network::new(&["devbox"]);
    let (_parent, directory) = serving(network.syncs()).await;
    let request = SyncRequest::Create {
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

/// The command would otherwise hold up the next ones for as long as the server takes.
#[tokio::test]
async fn ends_a_request_that_only_reads_when_its_command_has_gone() {
    let network = Network::new(&["devbox"]);
    let name = || "my-project".to_owned().try_into().unwrap();
    std::fs::create_dir(network.path("my-project")).unwrap();
    let syncs = network.syncs();
    let create = SyncRequest::Create {
        name: name(),
        directory: network.path("my-project"),
        servers: network.config().servers.into_keys().collect(),
    };
    assert!(syncs.answer(create).await.text.starts_with(r#"{"Ok""#));
    drop(syncs);

    // The server never answers a comparison.
    network.set("devbox", Condition::Answers(|_| Vec::new()));
    let (_parent, directory) = serving(network.syncs()).await;
    let endpoint = Endpoint::read(&directory.endpoint()).unwrap();
    let (mut command, _) = endpoint.connect().await.unwrap();
    let verify = SyncRequest::Verify {
        name: name(),
        servers: Default::default(),
    };
    command.send(&Request::Sync(verify)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(command);

    let daemon = connect(&directory).await.unwrap().unwrap();
    let mut daemon = daemon.require_our_build().unwrap();
    let stop = daemon.ask::<()>(SyncRequest::Stop { name: name() });
    let stopped = tokio::time::timeout(Duration::from_secs(10), stop).await;
    stopped.expect("the sync is still in use").unwrap();
}

/// A command can go away after the daemon has sent the result.
#[tokio::test]
async fn what_a_flush_restored_is_known_until_a_command_has_it() {
    let network = Network::new(&["devbox"]);
    let name = || "my-project".to_owned().try_into().unwrap();
    std::fs::create_dir(network.path("my-project")).unwrap();
    std::fs::write(network.path("my-project/file"), "ours").unwrap();
    let (_parent, directory) = serving(network.syncs()).await;
    let daemon = async || {
        let daemon = connect(&directory).await.unwrap().unwrap();
        daemon.require_our_build().unwrap()
    };
    let create = SyncRequest::Create {
        name: name(),
        directory: network.path("my-project"),
        servers: network.config().servers.into_keys().collect(),
    };
    let _: serde::de::IgnoredAny = daemon().await.ask(create).await.unwrap();
    let flush = async |is_confirmed: bool| {
        let request = SyncRequest::Flush {
            syncs: FlushedSyncs::Named([name()].into()),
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
}
