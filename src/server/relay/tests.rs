use std::{
    io::{Read, Write},
    sync::{Arc, mpsc},
    time::SystemTime,
};

use cap_std::fs::OpenOptions;
use rustix::fs::{AtFlags, Timespec, Timestamps, utimensat};
use tokio::{
    io::{AsyncReadExt, DuplexStream, duplex, split},
    sync::Semaphore,
    task::JoinHandle,
    time::{advance, pause, sleep},
};

use super::*;
use crate::test_directory::TestDirectory;

/// Longest wait for a relay that does come.
const LIMIT: Duration = Duration::from_secs(5);

/// Room for a single relay.
fn places() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(1))
}

fn only_place(places: &Arc<Semaphore>) -> OwnedSemaphorePermit {
    Arc::clone(places).try_acquire_owned().unwrap()
}

/// A data root with the pipes of one relay.
struct Place {
    root: TestDirectory,
    name: Id,
}

impl Place {
    fn new() -> Self {
        let root = TestDirectory::new();
        let name = create_pipes(root.path().to_str().unwrap()).unwrap();
        Self { root, name }
    }

    /// Starts a relay and returns the client's end of its connection.
    fn relay(&self, read_ahead: &'static [u8]) -> (DuplexStream, JoinHandle<io::Result<()>>) {
        let (client, server) = duplex(1024);
        let (reader, writer) = split(server);
        let root = self.root.path().to_str().unwrap().to_owned();
        let relayed = relay(reader, writer, read_ahead, root, self.name.clone());
        (client, tokio::spawn(relayed))
    }

    /// Opens the first process's ends.
    async fn open(&self) -> io::Result<Ends> {
        let (private, name) = (self.private(), self.name.clone());
        let opened =
            spawn_blocking(move || open_first_ends(&private, &name, only_place(&places()), LIMIT));
        opened.await.unwrap().map(|(ends, _)| ends)
    }

    fn private(&self) -> Dir {
        let path = self.root.path().join(".yonder");
        Dir::open_ambient_dir(path, ambient_authority()).unwrap()
    }

    fn pipes(&self) -> usize {
        self.private().read_dir(DIRECTORY).unwrap().count()
    }
}

/// Runs an asynchronous test with a time limit. The test gets its own thread, because a runtime can't end
/// while one of its threads waits for a pipe.
fn run(test: impl Future<Output = ()> + Send + 'static) {
    let (finished, result) = mpsc::channel();
    thread::spawn(move || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        runtime.enable_time().build().unwrap().block_on(test);
        let _ = finished.send(());
    });

    let ended = result.recv_timeout(Duration::from_secs(10));
    ended.expect("the test failed or did not end");
}

#[test]
fn carries_bytes_both_ways_and_deletes_the_names() {
    run(async {
        let place = Place::new();
        let (mut client, _relay) = place.relay(b"early ");
        let mut first = place.open().await.unwrap();

        client.write_all(b"to first").await.unwrap();
        let mut received = [0; 14];
        let received =
            spawn_blocking(move || first.reader.read_exact(&mut received).map(|()| received));
        assert_eq!(&received.await.unwrap().unwrap(), b"early to first");

        first.writer.write_all(b"to client").unwrap();
        let mut received = [0; 9];
        client.read_exact(&mut received).await.unwrap();
        assert_eq!(&received, b"to client");

        assert_eq!(place.pipes(), 0);
    });
}

#[test]
fn ends_when_the_first_process_closes_its_ends() {
    run(async {
        let place = Place::new();
        let (mut client, relay) = place.relay(b"");
        let mut first = place.open().await.unwrap();
        first.writer.write_all(b"last words").unwrap();
        drop(first);

        let mut received = Vec::new();
        client.read_to_end(&mut received).await.unwrap();
        assert_eq!(received, b"last words");
        relay.await.unwrap().unwrap();
    });
}

#[test]
fn ends_when_its_client_leaves() {
    run(async {
        let place = Place::new();
        let (mut client, relay) = place.relay(b"");
        let mut first = place.open().await.unwrap();
        client.write_all(b"last words").await.unwrap();
        drop(client);

        relay.await.unwrap().unwrap();
        let mut received = Vec::new();
        first.reader.read_to_end(&mut received).unwrap();
        assert_eq!(received, b"last words");
    });
}

/// The thread that waits for the relay stays, so the relay has to keep its place. Otherwise a client could
/// leave behind any number of threads.
#[test]
fn gives_up_a_relay_that_ends_between_its_two_opens_but_not_its_place() {
    run(async {
        let place = Place::new();
        let pipes = place.private().open_dir(DIRECTORY).unwrap();
        let path = down(&place.name);
        thread::spawn(move || drop(pipes.open(path)));

        let places = places();
        let limit = Duration::from_millis(200);
        let (private, name) = (place.private(), &place.name);
        let opened = open_first_ends(&private, name, only_place(&places), limit);
        assert_eq!(opened.err().unwrap().kind(), io::ErrorKind::TimedOut);
        assert_eq!(places.available_permits(), 0);

        let path = format!("{DIRECTORY}/{}", up(name));
        private
            .open_with(path, OpenOptions::new().write(true))
            .unwrap();
        while places.available_permits() == 0 {
            sleep(Duration::from_millis(1)).await;
        }
    });
}

#[test]
fn opens_nothing_under_an_unknown_name() {
    let place = Place::new();
    let error = open_first_ends(
        &place.private(),
        &Id::random(),
        only_place(&places()),
        LIMIT,
    )
    .err()
    .unwrap();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
}

#[test]
fn deletes_pipes_that_nobody_opened_in_time() {
    let place = Place::new();
    let directory = place.private().open_dir(DIRECTORY).unwrap();
    let old = SystemTime::now() - USE_TIME_LIMIT - Duration::from_secs(1);
    let old = old.duration_since(SystemTime::UNIX_EPOCH).unwrap();
    let old = Timespec::try_from(old).unwrap();
    let times = Timestamps {
        last_access: old,
        last_modification: old,
    };
    for path in [up(&place.name), down(&place.name)] {
        utimensat(&directory, path, &times, AtFlags::empty()).unwrap();
    }

    let root = place.root.path().to_str().unwrap();
    for _ in 0..2 {
        create_pipes(root).unwrap();
    }
    assert_eq!(place.pipes(), 4);
    assert!(!directory.exists(up(&place.name)));
}

#[test]
fn gives_up_when_the_first_process_never_comes() {
    run(async {
        pause();
        let place = Place::new();
        let (_client, relay) = place.relay(b"");
        let started = tokio::time::Instant::now();
        while !relay.is_finished() {
            advance(Duration::from_secs(1)).await;
        }
        assert!(started.elapsed() < 2 * OPEN_TIME_LIMIT);

        let error = relay.await.unwrap().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);

        // Release the thread that still waits.
        drop(place.open().await);
    });
}
