use super::*;

/// Serves the endpoint of a daemon in a temporary directory. The daemon ends with the test.
async fn serving() -> (tempfile::TempDir, StateDirectory) {
    let parent = tempfile::tempdir().unwrap();
    let directory = StateDirectory::at(parent.path().join("yonder")).unwrap();
    let endpoint = Endpoint::new(directory.path()).unwrap();
    endpoint.write(&directory.endpoint()).unwrap();
    let lock = directory.lock().await.unwrap();
    tokio::spawn(async move {
        serve(endpoint.listen().unwrap(), endpoint.greeting()).await;
        drop(lock);
    });
    (parent, directory)
}

#[tokio::test]
async fn answers_many_commands_that_stay_connected() {
    let (_parent, directory) = serving().await;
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
