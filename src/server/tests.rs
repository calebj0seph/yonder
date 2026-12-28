use std::{future::pending, sync::Arc, time::Duration};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, duplex, split},
    sync::Notify,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

use super::*;
use crate::{
    protocol::{
        hello::{ClientDetails, Role, SessionId, greet_server},
        message::{SyncKey, Transfer},
    },
    test_directory::TestDirectory,
    transport::link::SILENCE_LIMIT,
};

fn data_root() -> TestDirectory {
    TestDirectory::new()
}

/// Returns what a server says about a data root on a machine that started with this ID, or that hides it.
pub fn server_details(root: &Path, boot_id: Option<&str>) -> ServerDetails {
    ServerDetails {
        root: root.to_str().unwrap().to_owned(),
        home: None,
        is_sandboxed: true,
        boot_id: boot_id.map(str::to_owned),
    }
}

/// A client that has finished the hello, and the server that serves it.
struct Client {
    client: Id,
    link: Link<Request, Reply>,
    /// Freezes the client, which leaves the connection open.
    freeze: Arc<Notify>,
    served: JoinHandle<Result<(), ServeError>>,
}

impl Client {
    async fn connect(root: &TestDirectory) -> Self {
        Self::connect_as(root, Id::random()).await
    }

    async fn connect_as(root: &TestDirectory, client: Id) -> Self {
        let (stream, server) = duplex(1024);
        let (reader, writer) = split(server);
        let served = tokio::spawn({
            let details = server_details(root.path(), Some("boot"));
            async move { serve(reader, writer, Ok(details)).await }
        });

        let (reader, mut writer) = split(stream);
        let details = ClientDetails {
            role: Role::Primary,
            session: SessionId([0; 16]),
        };
        let reader = Box::pin(TimeoutReader::new(reader));
        let greeting = greet_server(reader, &mut writer, &details).await.unwrap();
        let (link, carry) = link(greeting.frames, writer, QUEUE_LENGTH);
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
        )
        .await
        .unwrap_err();
        assert!(matches!(error, ServeError::NoHello));
        // The client got the server's hello all the same.
        assert_eq!(client.read_u8().await.unwrap(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn refuses_a_client_without_reading_its_hello() {
        let (mut client, server) = duplex(1024);
        client.write_all(b"from the client").await.unwrap();
        let (mut reader, writer) = split(server);
        let refusal = Refusal::RootUnusable("reason".to_owned());
        let error = serve(&mut reader, writer, Err(refusal)).await.unwrap_err();
        assert!(matches!(error, ServeError::Refused(_)));
        let mut unread = [0; 15];
        reader.read_exact(&mut unread).await.unwrap();
        assert_eq!(&unread, b"from the client");
    }
}

mod root_lock {
    use super::*;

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
        // The client takes no replies, so its requests fill every queue on the way.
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
        std::fs::write(root.path().join(".yonder"), "a file").unwrap();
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

/// Nobody may ever use the sync again, and the file can be very large.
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
        transfer: Transfer::Whole,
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
        assert_eq!(client.request(create).await, Reply::SyncCreated);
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
            assert_eq!(client.receive().await, Reply::SyncCreated);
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
