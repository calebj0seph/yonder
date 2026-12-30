use std::{
    cell::Cell,
    fs::{self, File},
    future::poll_fn,
    pin::pin,
    thread,
};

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
    let mut listener = endpoint.listen().unwrap();
    endpoint.write(&directory.endpoint()).unwrap();
    let syncs = Network::new(&[]).syncs();

    let daemon = async {
        let stopping = serve(&mut listener, endpoint, syncs).await;
        drop(lock);
        drop((stopping, listener));
    };

    let (stopped, ()) = tokio::join!(stop, daemon);
    assert!(stopped.unwrap());
}

/// Closing the connection tells the command that the daemon has finished stopping and another can start.
#[tokio::test]
async fn stop_waits_for_a_daemon_that_another_command_stops() {
    let (_parent, directory) = directory();
    let lock = directory.lock().await.unwrap();
    let endpoint = Endpoint::new(directory.path()).unwrap();
    let mut listener = endpoint.listen().unwrap();
    endpoint.write(&directory.endpoint()).unwrap();
    let syncs = Network::new(&[]).syncs();

    let is_free = Cell::new(false);
    let daemon = async {
        let stopping = serve(&mut listener, endpoint, syncs).await;
        // The daemon still has state to finish writing before releasing the lock.
        sleep(Duration::from_millis(300)).await;
        is_free.set(true);
        drop(lock);
        drop((stopping, listener));
    };

    let commands = async {
        let first = connect(&directory).await.unwrap().unwrap();
        let second = connect(&directory).await.unwrap().unwrap();

        let later = async {
            sleep(Duration::from_millis(100)).await;
            second.stop().await.unwrap();
            assert!(is_free.get(), "the second command did not wait");
        };
        let (stopped, ()) = tokio::join!(first.stop(), later);
        stopped.unwrap();
    };

    tokio::join!(daemon, commands);
}

/// The machine can stall between the daemon's greeting and the command's proof.
#[tokio::test]
async fn stop_reaches_a_daemon_that_gave_up_on_its_first_connection() {
    let (_parent, directory) = directory();
    let lock = directory.lock().await.unwrap();
    let endpoint = Endpoint::new(directory.path()).unwrap();
    let mut listener = endpoint.listen().unwrap();
    endpoint.write(&directory.endpoint()).unwrap();
    let syncs = Network::new(&[]).syncs();

    let daemon = async {
        let mut connection = ipc::accept(&mut listener).await.unwrap();
        // The command's challenge arrives during this pause.
        sleep(Duration::from_millis(50)).await;

        let greeted = {
            let mut greeting = pin!(endpoint.greet(&mut connection));
            let stalling = poll_fn(|context| {
                let greeted = greeting.as_mut().poll(context);
                thread::sleep(Duration::from_millis(300));
                greeted
            });
            stalling.await
        };
        assert_eq!(greeted.unwrap_err().kind(), io::ErrorKind::TimedOut);

        let proof = connection.receive::<[u8; 32]>().await;
        assert!(matches!(proof, Ok(Some(_))), "{proof:?}");
        drop(connection);

        let stopping = serve(&mut listener, endpoint, syncs).await;
        drop(lock);
        drop((stopping, listener));
    };

    let ended = async { tokio::join!(stop(&directory), daemon) };
    let ended = timeout(Duration::from_secs(10), ended).await;
    let (stopped, ()) = ended.expect("the daemon still runs");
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

/// Tests of a process that holds the lock and listens, but never sends a greeting or a status reply.
mod silence {
    use super::*;

    /// Upper bound so an accidental unbounded wait fails the test.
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
        let mut listener = endpoint.listen().unwrap();

        let greet = async {
            let mut connection = ipc::accept(&mut listener).await.unwrap();
            endpoint.greet(&mut connection).await.unwrap();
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
