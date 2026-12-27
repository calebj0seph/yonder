use super::{fake::Network, *};
use crate::ipc::sync::{Reports, SyncRequest};

/// Serves the endpoint of a daemon in a temporary directory. The daemon ends with the test.
async fn serving(syncs: Syncs) -> (tempfile::TempDir, StateDirectory) {
    let parent = tempfile::tempdir().unwrap();
    let directory = StateDirectory::at(parent.path().join("yonder")).unwrap();
    let endpoint = Endpoint::new(directory.path()).unwrap();
    endpoint.write(&directory.endpoint()).unwrap();
    let lock = directory.lock().await.unwrap();
    let listener = endpoint.listen().unwrap();
    tokio::spawn(async move {
        serve(listener, endpoint.greeting(), syncs).await;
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
