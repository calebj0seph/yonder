use std::{future::pending, sync::Arc, time::Duration};

use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, duplex, split},
    sync::Notify,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

use super::*;
use crate::{
    protocol::hello::{ClientDetails, Role, SessionId, greet_server},
    transport::link::SILENCE_LIMIT,
};

fn server_details(root: &Path) -> ServerDetails {
    ServerDetails {
        root: root.to_str().unwrap().to_owned(),
        home: None,
        is_sandboxed: true,
    }
}

/// A client that has finished the hello, and the server that serves it.
struct Client {
    link: Link<Request, Reply>,
    /// Freezes the client, which leaves the connection open.
    freeze: Arc<Notify>,
    served: JoinHandle<Result<(), ServeError>>,
}

impl Client {
    async fn connect(root: &TempDir) -> Self {
        let (client, server) = duplex(1024);
        let (reader, writer) = split(server);
        let served = tokio::spawn(serve(reader, writer, Ok(server_details(root.path()))));

        let (reader, mut writer) = split(client);
        let details = ClientDetails {
            role: Role::Primary,
            session: SessionId([0; 16]),
        };
        let reader = Box::pin(TimeoutReader::new(reader));
        let greeting = greet_server(reader, &mut writer, &details).await.unwrap();
        let (link, carry) = link(greeting.frames, writer);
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
            link,
            freeze,
            served,
        }
    }

    async fn ask_for_root(&self) {
        let request = Frame {
            request_id: 7,
            message: Request::OpenRoot,
        };
        self.link.outgoing.send(request).await.unwrap();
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
}

mod connection {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn serves_an_idle_client_until_it_leaves() {
        let root = tempfile::tempdir().unwrap();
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
        let error = serve(reader, writer, Ok(server_details(Path::new("/srv/yonder"))))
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
        let root = tempfile::tempdir().unwrap();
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
        let root = tempfile::tempdir().unwrap();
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
        let root = tempfile::tempdir().unwrap();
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
        let root = tempfile::tempdir().unwrap();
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
        let root = tempfile::tempdir().unwrap();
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
