use std::fs::{self, File};

use tokio::time;

use super::*;
use crate::{
    daemon::{fake::Network, serve},
    ipc,
    test_directory::TestDirectory,
};

fn directory() -> (TestDirectory, StateDirectory) {
    let parent = TestDirectory::new();
    let directory = StateDirectory::at(parent.path().join("yonder")).unwrap();
    (parent, directory)
}

#[tokio::test]
async fn stop_waits_for_a_daemon_that_is_starting() {
    let (_parent, directory) = directory();
    let lock = directory.lock().await.unwrap();
    let mut stop = Box::pin(stop(&directory));
    let early = time::timeout(Duration::ZERO, &mut stop).await;
    assert!(early.is_err(), "{early:?}");

    let endpoint = Endpoint::new(directory.path()).unwrap();
    let listener = endpoint.listen().unwrap();
    endpoint.write(&directory.endpoint()).unwrap();
    let syncs = Network::new(&[]).syncs();
    let daemon = async {
        let last_connection = serve(listener, endpoint.greeting(), syncs).await;
        drop(lock);
        drop(last_connection);
    };
    let (stopped, ()) = tokio::join!(stop, daemon);
    assert!(stopped.unwrap());
}

#[tokio::test(start_paused = true)]
async fn reports_an_endpoint_file_that_stays_unreadable() {
    let (_parent, directory) = directory();
    let _lock = directory.lock().await.unwrap();
    fs::write(directory.endpoint(), "{").unwrap();
    let error = connect(&directory).await.err().unwrap().to_string();
    assert!(error.contains("daemon.json"), "{error}");
}

/// Tests of a program that holds the lock and listens, and then does not do what a daemon does.
mod silence {
    use super::*;

    /// Turns a wait without a limit into a failure.
    const FAR_TOO_LONG: Duration = Duration::from_secs(3600);

    async fn pretending() -> (TestDirectory, StateDirectory, Option<File>, Endpoint) {
        let (parent, directory) = directory();
        let lock = directory.lock().await.unwrap();
        let endpoint = Endpoint::new(directory.path()).unwrap();
        endpoint.write(&directory.endpoint()).unwrap();
        (parent, directory, lock, endpoint)
    }

    #[tokio::test(start_paused = true)]
    async fn gives_up_when_no_greeting_comes() {
        let (_parent, directory, _lock, endpoint) = pretending().await;
        let _listener = endpoint.listen().unwrap();
        let daemon = time::timeout(FAR_TOO_LONG, connect(&directory)).await;
        let error = daemon.unwrap().err();
        assert!(
            matches!(error, Some(DaemonError::NotAnswering)),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn gives_up_when_no_status_comes() {
        let (_parent, directory, _lock, endpoint) = pretending().await;
        let listener = endpoint.listen().unwrap();
        let greet = async {
            let mut connection = ipc::accept(&listener).await.unwrap();
            connection.send(&endpoint.greeting()).await.unwrap();
            connection
        };
        let (_connection, daemon) = tokio::join!(greet, connect(&directory));
        let mut daemon = daemon.unwrap().unwrap().require_our_build().unwrap();
        time::pause();
        let status = time::timeout(FAR_TOO_LONG, daemon.status()).await;
        assert!(
            matches!(status, Ok(Err(DaemonError::NotAnswering))),
            "{status:?}"
        );
    }
}
