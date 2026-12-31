use std::{future::pending, path::PathBuf, sync::Arc, time::Duration};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, duplex, split},
    sync::Notify,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};
use tokio_util::io::InspectReader;

use super::*;
use crate::{
    protocol::{
        hello::{ClientDetails, Role, greet_server},
        message::SyncKey,
    },
    test_directory::TestDirectory,
    transport::{link::SILENCE_LIMIT, stream::tests::no_connections},
};

fn data_root() -> TestDirectory {
    TestDirectory::new()
}

/// Builds [`ServerDetails`] for `root` with an optional `boot_id`.
pub fn server_details(root: &Path, boot_id: Option<&str>) -> ServerDetails {
    ServerDetails {
        root: root.to_str().unwrap().to_owned(),
        home: None,
        is_sandboxed: true,
        boot_id: boot_id.map(str::to_owned),
        ignores_case: cfg!(any(windows, target_os = "macos")),
        pipes: None,
    }
}

fn no_relays() -> OpenRelay {
    Arc::new(|_, _| Err(io::ErrorKind::NotFound.into()))
}

/// Relays for a data root that no connection serves.
pub(super) fn relays() -> Arc<Relays> {
    Arc::new(Relays::new(no_connections(), no_relays()))
}

async fn stopped(stop: &Notify) -> ServeError {
    stop.notified().await;
    ServeError::Signal
}

/// Connected test client after the handshake, together with its spawned server task.
struct Client {
    client: Id,
    link: Link<Request, Reply>,
    /// Stops the client link task without closing the connection, simulating a frozen peer.
    freeze: Arc<Notify>,
    /// Signals the server to shut down, as a termination signal does.
    stop: Arc<Notify>,
    served: JoinHandle<Result<(), ServeError>>,
}

impl Client {
    async fn connect(root: &TestDirectory) -> Self {
        Self::connect_as(root, Id::random()).await
    }

    async fn connect_as(root: &TestDirectory, client: Id) -> Self {
        let (client_stream, server_stream) = duplex(1024);
        let (reader, writer) = split(server_stream);
        let stop = Arc::new(Notify::new());
        let served = tokio::spawn({
            let details = server_details(root.path(), Some("boot"));
            let stop = Arc::clone(&stop);
            async move { serve(reader, writer, Ok(details), no_relays(), stopped(&stop)).await }
        });

        let (reader, writer) = split(client_stream);
        let (reader, mut writer): (Reader, Writer) = (Box::new(reader), Box::new(writer));
        let details = ClientDetails {
            role: Role::Primary,
        };
        let greeting = greet_server(reader, &mut writer, &details).await.unwrap();
        let (link, _, carry) = link_over_stream(greeting.frames, writer, QUEUE_LENGTH);

        let freeze = Arc::new(Notify::new());
        let frozen = Arc::clone(&freeze);
        tokio::spawn(async move {
            tokio::pin!(carry);
            tokio::select! {
                _ = &mut carry => {}
                () = frozen.notified() => pending().await,
            }
        });

        Self {
            client,
            link,
            freeze,
            stop,
            served,
        }
    }

    async fn send(&self, message: Request) {
        let request = Frame {
            request_id: 7,
            message,
        };
        self.link.outgoing.send(request).await.unwrap();
    }

    /// Waits for the server task to exit and returns its result.
    async fn end(&mut self) -> Result<(), ServeError> {
        timeout(Duration::from_secs(10), &mut self.served)
            .await
            .expect("the server goes on")
            .unwrap()
    }

    async fn ask_for_root(&self) {
        let client = self.client.clone();
        self.send(Request::OpenRoot { client }).await;
    }

    async fn receive(&mut self) -> Reply {
        let reply = self.link.incoming.recv().await.unwrap();
        assert_eq!(reply.request_id, 7);
        reply.message
    }

    async fn open_root(&mut self) -> Reply {
        self.ask_for_root().await;
        self.receive().await
    }

    async fn create_sync(&mut self) -> Reply {
        let sync = SyncKey {
            name: "my-project".to_owned().try_into().unwrap(),
            id: Id::random(),
        };
        self.request(Request::CreateSync(sync)).await
    }

    async fn request(&mut self, message: Request) -> Reply {
        self.send(message).await;
        self.receive().await
    }
}

mod connection {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn serves_an_idle_client_until_it_leaves() {
        let root = data_root();
        let mut client = Client::connect(&root).await;

        let early = timeout(10 * SILENCE_LIMIT, &mut client.served).await;
        assert!(early.is_err(), "the server left before the client");

        drop(client.link);
        client.served.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn stops_waiting_for_a_client_that_sends_nothing() {
        let (mut client, server) = duplex(1024);
        let (reader, writer) = split(server);
        let root = data_root();

        let error = serve(
            reader,
            writer,
            Ok(server_details(root.path(), Some("boot"))),
            no_relays(),
            pending(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, ServeError::NoHello));

        // The server still sent its hello before waiting for the client's.
        assert_eq!(client.read_u8().await.unwrap(), 0);
    }

    #[cfg(has_server)]
    #[tokio::test]
    async fn refuses_an_extra_connection_when_it_has_no_pipes() {
        use crate::protocol::{hello::Greeting, message::Message};

        let root = data_root();
        let (client, server) = duplex(1024);
        let (reader, writer) = split(server);
        let served = tokio::spawn({
            let details = server_details(root.path(), Some("boot"));
            async move { serve(reader, writer, Ok(details), no_relays(), pending()).await }
        });

        let (reader, mut writer) = split(client);
        let details = ClientDetails { role: Role::Extra };
        let greeting: Greeting<_, _, Message<Reply>> =
            greet_server(reader, &mut writer, &details).await.unwrap();
        assert_eq!(greeting.details.pipes, None);

        let ended = timeout(Duration::from_secs(10), served).await;
        let error = ended.expect("the server goes on").unwrap().unwrap_err();
        assert!(matches!(error, ServeError::Relay(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn refuses_a_client_without_reading_its_hello() {
        let (mut client, server) = duplex(1024);
        client.write_all(b"from the client").await.unwrap();
        let (reader, writer) = split(server);
        let reader = InspectReader::new(reader, |_| panic!("the server reads"));
        let refusal = Refusal::RootUnusable("reason".to_owned());

        let error = serve(reader, writer, Err(refusal), no_relays(), pending())
            .await
            .unwrap_err();
        assert!(matches!(error, ServeError::Refused(_)));
    }
}

#[cfg(has_server)]
#[test]
fn leaves_a_data_root_of_a_newer_version_alone() {
    use std::os::unix::fs::PermissionsExt;

    let root = data_root();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let private = root.path().join(".yonder");
    std::fs::create_dir(&private).unwrap();
    std::fs::write(private.join("format"), "2").unwrap();

    let path = root.path().to_str().unwrap().to_owned();
    let refusal = prepare(&path.try_into().unwrap(), false).unwrap_err();
    assert!(matches!(refusal, Refusal::RootTooNew(_)), "{refusal}");

    let left: Vec<_> = std::fs::read_dir(&private)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(left, ["format"]);
}

#[cfg(has_server)]
#[test]
fn only_a_kernel_without_mount_ids_is_too_old() {
    use rustix::io::Errno;

    let error = io::Error::new(io::ErrorKind::Unsupported, "reason");
    let refusal = without_mount_id("/srv/yonder", error);
    assert_eq!(refusal, Refusal::KernelTooOld("reason".to_owned()));

    for error in [Errno::PERM, Errno::IO, Errno::OPNOTSUPP] {
        let refusal = without_mount_id("/srv/yonder", error.into());
        let reason = format!(
            "could not use the data root `/srv/yonder`: {}",
            io::Error::from(error)
        );
        assert_eq!(refusal, Refusal::RootUnusable(reason));
    }
}

mod end {
    use tokio::{
        sync::{Mutex, OwnedMutexGuard, mpsc},
        task::yield_now,
        time::{advance, pause},
    };

    use super::*;
    use crate::{
        protocol::{
            change::{Changes, ContentSource, Put},
            content::Compressed,
        },
        sync::index::{ContentId, Entry},
        test_moments::{self, Moment},
    };

    /// Test server paused at a chosen [`test_moments`] point.
    struct Halted {
        root: TestDirectory,
        client: Client,
        key: SyncKey,
        /// Key under which [`test_moments`] intercepts the server.
        place: PathBuf,
        halt: Option<OwnedMutexGuard<()>>,
        reached: mpsc::UnboundedReceiver<()>,
    }

    impl Halted {
        /// Starts a server halted after committing ten files to the index and before moving them into place.
        async fn before_placing() -> Self {
            let mut server = Self::at(|key| key.name.as_str().into()).await;
            server.client.send(put_files(&server.key, "first")).await;
            server.wait().await;
            server
        }

        /// Starts a server configured to halt right before closing its sync's index on shutdown.
        async fn before_closing() -> Self {
            let mut server = Self::at(|key| index::path(&key.id).into()).await;
            let put = put_files(&server.key, "first");
            let changed = server.client.request(put).await;
            assert!(matches!(changed, Reply::Changed { .. }), "{changed:?}");
            server
        }

        async fn at(place_of: impl Fn(&SyncKey) -> PathBuf) -> Self {
            let root = data_root();
            let mut client = Client::connect(&root).await;
            client.open_root().await;

            let id = Id::random();
            // `test_moments` hooks are keyed by sync name or ID, so each test uses a unique name.
            let name = format!("sync-{}", id.as_str()).try_into().unwrap();
            let key = SyncKey { name, id };
            client.request(Request::CreateSync(key.clone())).await;

            let gate = Arc::new(Mutex::new(()));
            let halt = Arc::clone(&gate).lock_owned().await;
            let (reaches, reached) = mpsc::unbounded_channel();
            let wait = move |moment| {
                if moment == Moment::Uncommitted {
                    return;
                }
                let _ = reaches.send(());
                drop(gate.blocking_lock());
            };

            let place = place_of(&key);
            test_moments::set(&place, Some(Arc::new(wait)));

            Self {
                root,
                client,
                key,
                place,
                halt: Some(halt),
                reached,
            }
        }

        async fn wait(&mut self) {
            timeout(Duration::from_secs(10), self.reached.recv())
                .await
                .expect("the moment does not come")
                .unwrap();
        }

        /// Releases the halt gate and waits for the server to finish.
        async fn end(&mut self) -> Result<(), ServeError> {
            self.halt = None;
            self.client.end().await
        }

        fn file_count(&self, prefix: &str) -> usize {
            let directory = self.root.path().join(self.key.name.as_str());
            std::fs::read_dir(directory)
                .unwrap()
                .map(|file| file.unwrap().file_name().into_string().unwrap())
                .filter(|name| name.starts_with(prefix))
                .count()
        }

        #[track_caller]
        fn expect_running(&self) {
            assert!(!self.client.served.is_finished(), "the server has ended");
        }
    }

    impl Drop for Halted {
        fn drop(&mut self) {
            test_moments::set(&self.place, None);
        }
    }

    fn put_files(key: &SyncKey, prefix: &str) -> Request {
        let entry = Entry::file(ContentId::of(b"x"));
        let puts = (0..10).map(|number| Put {
            path: format!("{prefix}-{number}").try_into().unwrap(),
            entry,
            source: ContentSource::Sent(1),
        });

        Request::Apply {
            key: key.clone(),
            base: None,
            changes: Changes {
                removals: Vec::new(),
                puts: puts.collect(),
                contents: Compressed::new(&[b'x'; 10]),
            },
        }
    }

    #[tokio::test]
    async fn puts_every_file_into_place_after_the_client_has_gone() {
        let mut server = Halted::before_placing().await;

        // Drop the client's sender so the connection closes.
        server.client.link.outgoing = mpsc::channel(1).0;
        sleep(Duration::from_millis(50)).await;
        server.expect_running();

        server.end().await.unwrap();
        assert_eq!(server.file_count("first"), 10);
    }

    #[tokio::test]
    async fn puts_every_file_into_place_after_a_signal() {
        let mut server = Halted::before_placing().await;

        server.client.stop.notify_one();
        sleep(Duration::from_millis(50)).await;
        server.expect_running();

        let error = server.end().await.unwrap_err();
        assert!(matches!(error, ServeError::Signal), "{error}");
        assert_eq!(server.file_count("first"), 10);

        let client = server.client.client.clone();
        let mut next = Client::connect_as(&server.root, client).await;
        assert_eq!(next.open_root().await, Reply::RootOpened);
    }

    #[tokio::test]
    async fn starts_no_request_that_waits() {
        let mut server = Halted::before_placing().await;

        server.client.send(put_files(&server.key, "second")).await;
        sleep(Duration::from_millis(50)).await;
        server.client.stop.notify_one();
        sleep(Duration::from_millis(50)).await;

        server.end().await.unwrap_err();
        assert_eq!(
            [server.file_count("first"), server.file_count("second")],
            [10, 0]
        );
    }

    /// Closing an idle index must not block the event loop, otherwise the shutdown deadline could not fire.
    #[tokio::test]
    async fn keeps_the_lock_until_an_idle_index_is_closed() {
        let mut server = Halted::before_closing().await;

        server.client.stop.notify_one();
        server.wait().await;
        sleep(Duration::from_millis(50)).await;
        server.expect_running();

        server.end().await.unwrap_err();

        let client = server.client.client.clone();
        let mut next = Client::connect_as(&server.root, client).await;
        assert_eq!(next.open_root().await, Reply::RootOpened);
    }

    /// Asserts that a halted server exits at the 3-second shutdown deadline after a signal.
    async fn expect_end_at_limit(client: &mut Client) {
        // Yield repeatedly so ready tasks run at the current virtual time.
        let settle = async || {
            for _ in 0..100 {
                yield_now().await;
            }
        };

        // Pause the clock so virtual time advances only via `advance`, while the halted blocking task waits
        // on another thread.
        pause();
        client.stop.notify_one();
        settle().await;

        advance(Duration::from_millis(2_998)).await;
        settle().await;
        assert!(!client.served.is_finished(), "the server has ended");

        advance(Duration::from_millis(4)).await;
        settle().await;
        assert!(client.served.is_finished(), "the server goes on");

        let error = (&mut client.served).await.unwrap().unwrap_err();
        assert!(matches!(error, ServeError::Signal), "{error}");
    }

    #[tokio::test]
    async fn does_not_wait_longer_for_a_request() {
        let mut server = Halted::before_placing().await;
        expect_end_at_limit(&mut server.client).await;
        assert_eq!(server.file_count("first"), 0);
    }

    /// When the server exits at the deadline, the copy stops with the process and the next connection cleans
    /// up staging.
    #[tokio::test]
    async fn does_not_wait_longer_for_a_copy() {
        // Derive the new sync's ID deterministically from the base ID so `Halted::at` can register the hook
        // ahead of time.
        let new_id = |key: &SyncKey| key.id.as_str().chars().rev().collect::<String>();
        let mut server = Halted::at(|key| new_id(key).into()).await;

        let base = server.root.path().join(server.key.name.as_str());
        std::fs::write(base.join("cache"), "content").unwrap();

        let new = SyncKey {
            name: format!("new-{}", server.key.name).try_into().unwrap(),
            id: new_id(&server.key).try_into().unwrap(),
        };

        let list = Request::ListPaths {
            key: server.key.clone(),
            new: new.id.clone(),
        };
        assert_eq!(server.client.request(list).await, Reply::PathsListed);

        let create = Request::CreateWithCopy {
            key: new.clone(),
            base: server.key.clone(),
            skipped: Vec::new(),
        };
        server.client.send(create).await;
        server.wait().await;
        expect_end_at_limit(&mut server.client).await;

        let private = server.root.path().join(".yonder");
        let copy = private.join("staging").join(new.id.as_str()).join("copy");
        assert!(copy.join("cache").exists());

        let lock = std::fs::File::open(private.join("lock")).unwrap();
        assert!(lock.try_lock().is_err(), "the lock is free during the copy");
    }

    #[tokio::test]
    async fn does_not_wait_longer_for_an_idle_index() {
        let mut server = Halted::before_closing().await;
        expect_end_at_limit(&mut server.client).await;
    }

    /// Opening a FIFO with no writer blocks until a writer appears, simulating a hung `open_root`.
    #[cfg(unix)]
    #[tokio::test]
    async fn does_not_wait_longer_for_the_data_root_to_open() {
        let root = data_root();
        let private = root.path().join(".yonder");
        std::fs::create_dir(&private).unwrap();
        let pipe = private.join("client.json");
        let made = std::process::Command::new("mkfifo").arg(&pipe).status();
        assert!(made.unwrap().success());

        let (finish, finished) = std::sync::mpsc::channel::<()>();
        let mut client = Client::connect(&root).await;
        let id = serde_json::to_vec(&client.client).unwrap();
        let writer = std::thread::spawn(move || {
            // The server reads the file before it takes the lock and once more afterwards.
            std::fs::write(&pipe, id).unwrap();

            // Open the FIFO after a timeout anyway so a regression that blocks the event loop cannot hang
            // the test forever.
            let _ = finished.recv_timeout(Duration::from_secs(2));
            std::fs::File::options().write(true).open(pipe).unwrap();
        });

        client.ask_for_root().await;

        let lock_path = private.join("lock");
        let is_locked = || {
            let lock = std::fs::File::open(&lock_path);
            lock.is_ok_and(|lock| lock.try_lock().is_err())
        };

        let until_locked = async {
            while !is_locked() {
                sleep(Duration::from_millis(1)).await;
            }
        };
        timeout(Duration::from_secs(10), until_locked)
            .await
            .expect("the server blocks its event loop, or takes no lock");

        sleep(Duration::from_millis(50)).await;
        expect_end_at_limit(&mut client).await;
        assert!(is_locked(), "the lock is free, and the server still works");

        drop(finish);
        writer.join().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn comes_at_once_when_nothing_happens() {
        let root = data_root();
        let mut client = Client::connect(&root).await;
        client.open_root().await;

        let started = Instant::now();
        client.stop.notify_one();
        client.end().await.unwrap_err();
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[tokio::test]
    async fn comes_before_the_hello_too() {
        let (_client, server) = duplex(1024);
        let (reader, writer) = split(server);
        let root = data_root();
        let stop = Notify::new();
        stop.notify_one();
        let details = server_details(root.path(), None);

        let served = serve(reader, writer, Ok(details), no_relays(), stopped(&stop)).await;
        assert!(matches!(served, Err(ServeError::Signal)));
    }
}

mod owner {
    use super::*;

    /// Returns a data root, and the client that owns it and is still connected.
    async fn owned() -> (TestDirectory, Client) {
        let root = data_root();
        let mut owner = Client::connect(&root).await;
        assert_eq!(owner.open_root().await, Reply::RootOpened);

        assert_eq!(owner.create_sync().await, Reply::SyncCreated(Vec::new()));
        (root, owner)
    }

    async fn check(client: &mut Client) -> Reply {
        let id = client.client.clone();
        client.request(Request::CheckOwner { client: id }).await
    }

    #[tokio::test]
    async fn is_checked_although_it_is_connected() {
        let (root, owner) = owned().await;
        let mut other = Client::connect(&root).await;
        assert_eq!(check(&mut other).await, Reply::RootOfOtherClient);

        let mut same = Client::connect_as(&root, owner.client.clone()).await;
        assert_eq!(check(&mut same).await, Reply::RootAvailable);
    }

    #[tokio::test]
    async fn does_not_change_through_a_check() {
        let root = data_root();
        let mut first = Client::connect(&root).await;
        assert_eq!(check(&mut first).await, Reply::RootAvailable);
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }

    /// Otherwise the client would wait for the lock, and then hear only that someone holds it.
    #[tokio::test(start_paused = true)]
    async fn is_the_reason_for_a_refusal_even_while_it_holds_the_lock() {
        let (root, _owner) = owned().await;
        let mut other = Client::connect(&root).await;
        let started = Instant::now();
        assert_eq!(other.open_root().await, Reply::RootOfOtherClient);
        assert!(started.elapsed() < Duration::from_secs(1));
    }
}

mod root_lock {
    use super::*;

    /// Two clients can create their first sync at the same time.
    #[tokio::test(start_paused = true)]
    async fn names_a_client_that_claims_the_data_root_during_the_wait() {
        let root = data_root();
        let mut holder = Client::connect(&root).await;
        assert_eq!(holder.open_root().await, Reply::RootOpened);
        let mut next = Client::connect(&root).await;
        next.ask_for_root().await;
        sleep(Duration::from_secs(1)).await;

        assert_eq!(holder.create_sync().await, Reply::SyncCreated(Vec::new()));
        assert_eq!(next.receive().await, Reply::RootOfOtherClient);
    }

    #[tokio::test(start_paused = true)]
    async fn passes_from_a_frozen_client_to_the_next_one() {
        let root = data_root();
        let mut frozen = Client::connect(&root).await;
        assert_eq!(frozen.open_root().await, Reply::RootOpened);
        let mut next = Client::connect(&root).await;

        frozen.freeze.notify_one();
        let started = Instant::now();
        assert_eq!(next.open_root().await, Reply::RootOpened);
        assert_eq!(started.elapsed().as_secs(), SILENCE_LIMIT.as_secs());

        let error = frozen.served.await.unwrap().unwrap_err();
        assert!(matches!(error, ServeError::Link(LinkError::Silent)));
    }

    #[tokio::test(start_paused = true)]
    async fn passes_on_from_a_frozen_client_that_left_all_queues_full() {
        let root = data_root();
        let mut frozen = Client::connect(&root).await;
        assert_eq!(frozen.open_root().await, Reply::RootOpened);

        // Never read replies so requests back up and fill every intermediate queue.
        let fill = async {
            loop {
                frozen.ask_for_root().await;
            }
        };
        timeout(Duration::from_secs(1), fill).await.unwrap_err();
        frozen.freeze.notify_one();

        let mut next = Client::connect(&root).await;
        assert_eq!(next.open_root().await, Reply::RootOpened);

        let error = frozen.served.await.unwrap().unwrap_err();
        assert!(matches!(error, ServeError::Link(LinkError::Silent)));
    }

    #[tokio::test(start_paused = true)]
    async fn tells_the_client_why_it_cannot_be_taken() {
        let root = data_root();
        std::fs::create_dir_all(root.path().join(".yonder/lock")).unwrap();
        let mut client = Client::connect(&root).await;

        let Reply::Failed(failure) = client.open_root().await else {
            panic!("the server took the lock");
        };
        assert!(failure.to_string().contains(".yonder"), "{failure}");

        let error = client.served.await.unwrap().unwrap_err();
        assert!(matches!(error, ServeError::Lock(LockError::Io { .. })));
    }

    #[tokio::test(start_paused = true)]
    async fn stays_with_a_client_that_is_alive() {
        let root = data_root();
        let mut holder = Client::connect(&root).await;
        assert_eq!(holder.open_root().await, Reply::RootOpened);

        let mut next = Client::connect(&root).await;
        let started = Instant::now();
        let reply = next.open_root().await;
        assert!(matches!(reply, Reply::RootLocked { .. }), "{reply:?}");
        assert_eq!(started.elapsed().as_secs(), 20);

        // Windows does not let another handle read a locked file.
        #[cfg(unix)]
        {
            let process_id = Some(std::process::id());
            assert_eq!(reply, Reply::RootLocked { process_id });
        }

        let error = next.served.await.unwrap().unwrap_err();
        assert!(matches!(error, ServeError::Lock(LockError::Held { .. })));
    }

    /// Otherwise an older server would damage the files, and mark them with its own format.
    #[tokio::test(start_paused = true)]
    async fn is_useless_when_a_newer_version_has_used_the_data_root_meanwhile() {
        let root = data_root();
        let mut holder = Client::connect(&root).await;
        assert_eq!(holder.open_root().await, Reply::RootOpened);
        let mut next = Client::connect(&root).await;
        next.ask_for_root().await;
        sleep(Duration::from_secs(1)).await;

        let private = root.path().join(".yonder");
        std::fs::write(private.join("format"), "2").unwrap();
        // Windows does not let anyone change files that the holder has open.
        #[cfg(unix)]
        {
            std::fs::remove_dir(private.join("syncs")).unwrap();
            std::fs::write(private.join("lock"), "newer").unwrap();
        }
        holder.stop.notify_one();
        holder.end().await.unwrap_err();

        let reply = next.receive().await;
        assert!(matches!(reply, Reply::RootTooNew), "{reply:?}");
        assert_eq!(std::fs::read(private.join("format")).unwrap(), b"2");
        #[cfg(unix)]
        {
            assert!(!private.join("syncs").exists());
            assert_eq!(std::fs::read(private.join("lock")).unwrap(), b"newer");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_stop_the_pings_of_a_client_that_waits_for_it() {
        let root = data_root();
        let mut holder = Client::connect(&root).await;
        assert_eq!(holder.open_root().await, Reply::RootOpened);

        let mut waiting = Client::connect(&root).await;
        waiting.ask_for_root().await;
        sleep(Duration::from_secs(1)).await;

        waiting.link.round_trip.mark_unchanged();
        waiting.link.round_trip.changed().await.unwrap();
        assert!(waiting.link.incoming.is_empty());
    }
}

/// A staged large file left by a disconnected client might never be touched again, so the next connection
/// must delete it.
#[tokio::test]
async fn a_new_connection_deletes_the_files_that_an_earlier_one_left() {
    let root = data_root();
    let mut first = Client::connect(&root).await;
    first.open_root().await;

    let key = SyncKey {
        name: "my-project".to_owned().try_into().unwrap(),
        id: Id::random(),
    };
    first.request(Request::CreateSync(key.clone())).await;

    let start = Request::StartFile {
        key: key.clone(),
        number: 1,
        path: "file".to_owned().try_into().unwrap(),
        size: 100,
        block_length: 8192,
        copies: Vec::new(),
    };
    first.request(start).await;

    let staged = || {
        let directory = root.path().join(".yonder/staging").join(key.id.as_str());
        std::fs::read_dir(directory).map_or(0, Iterator::count)
    };

    drop(first.link);
    first.served.await.unwrap().unwrap();
    assert_eq!(staged(), 1);

    let mut other = Client::connect(&root).await;
    assert_eq!(other.open_root().await, Reply::RootOfOtherClient);
    other.served.await.unwrap().unwrap_err();
    assert_eq!(staged(), 1);

    let mut next = Client::connect_as(&root, first.client).await;
    assert_eq!(next.open_root().await, Reply::RootOpened);
    assert_eq!(staged(), 0);
}

mod syncs {
    use super::*;
    use crate::protocol::message::{RecordState, ServerSync};

    fn key(name: &str) -> SyncKey {
        SyncKey {
            name: name.to_owned().try_into().unwrap(),
            id: Id::random(),
        }
    }

    #[tokio::test]
    async fn exist_from_creation_to_deletion() {
        let root = data_root();
        let mut client = Client::connect(&root).await;
        client.open_root().await;

        let key = key("my-project");
        let create = Request::CreateSync(key.clone());
        assert_eq!(client.request(create).await, Reply::SyncCreated(Vec::new()));
        assert!(root.path().join("my-project").is_dir());

        let created = ServerSync {
            key: key.clone(),
            state: RecordState::Created,
        };

        let list = client.request(Request::ListSyncs).await;
        assert_eq!(list, Reply::Syncs(vec![created]));

        let delete = Request::DeleteSync(key);
        let deleted = |had_directory| Reply::SyncDeleted { had_directory };
        assert_eq!(client.request(delete.clone()).await, deleted(true));
        assert!(!root.path().join("my-project").exists());
        let list = client.request(Request::ListSyncs).await;
        assert_eq!(list, Reply::Syncs(Vec::new()));

        assert_eq!(client.request(delete).await, deleted(false));
    }

    #[tokio::test]
    async fn can_be_created_at_the_same_time_in_a_new_data_root() {
        let root = data_root();
        let mut client = Client::connect(&root).await;
        client.open_root().await;

        for number in 0..10 {
            let key = key(&format!("sync-{number}"));
            client.send(Request::CreateSync(key)).await;
        }
        for _ in 0..10 {
            assert_eq!(client.receive().await, Reply::SyncCreated(Vec::new()));
        }
    }

    #[tokio::test]
    async fn need_an_open_data_root() {
        let root = data_root();
        let mut client = Client::connect(&root).await;

        let reply = client.request(Request::CreateSync(key("my-project"))).await;
        assert!(matches!(reply, Reply::Failed(_)), "{reply:?}");
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn belong_to_the_client_that_created_the_first_one() {
        let root = data_root();
        let mut first = Client::connect(&root).await;
        first.open_root().await;
        first.request(Request::CreateSync(key("first"))).await;
        drop(first.link);
        first.served.await.unwrap().unwrap();

        let mut other = Client::connect(&root).await;
        assert_eq!(other.open_root().await, Reply::RootOfOtherClient);
        let error = other.served.await.unwrap().unwrap_err();
        assert!(matches!(error, ServeError::OtherClient), "{error}");

        let mut again = Client::connect_as(&root, first.client).await;
        assert_eq!(again.open_root().await, Reply::RootOpened);
    }

    #[tokio::test]
    async fn leave_an_unused_data_root_to_every_client() {
        let root = data_root();
        for _ in 0..2 {
            let mut client = Client::connect(&root).await;
            assert_eq!(client.open_root().await, Reply::RootOpened);
            client.request(Request::ListSyncs).await;
            drop(client.link);
            client.served.await.unwrap().unwrap();
        }
    }
}

#[cfg(has_server)]
#[test]
fn tells_the_client_whether_its_file_system_ignores_capitals() {
    use std::fs;

    let directory = data_root();
    fs::write(directory.path().join("file"), "").unwrap();
    let expected = directory.path().join("FILE").exists();

    let root = directory.path().join("root").into_os_string().into_string();
    let (details, _) = prepare_root(&root.unwrap().try_into().unwrap()).unwrap();
    assert_eq!(details.ignores_case, expected);
}
