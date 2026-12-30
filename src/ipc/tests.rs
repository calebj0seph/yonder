use super::*;
use crate::test_directory::TestDirectory;

fn listening() -> (TestDirectory, Endpoint, Listener) {
    let directory = TestDirectory::new();
    let endpoint = Endpoint::new(directory.path()).unwrap();
    let listener = endpoint.listen().unwrap();
    (directory, endpoint, listener)
}

/// Connects a daemon and a client command over `endpoint`. The daemon waits without a timeout, so a slow
/// machine does not affect the test.
async fn connected(
    endpoint: &Endpoint,
    listener: &mut Listener,
) -> (Connection<ServerStream>, Connection<ClientStream>) {
    let daemon = async {
        let mut connection = accept(listener).await?;
        endpoint.exchange_proofs(&mut connection).await?;
        connection.send(&()).await?;
        Ok(connection)
    };
    let (daemon, (command, _)) = tokio::try_join!(daemon, endpoint.connect()).unwrap();
    (daemon, command)
}

mod daemon {
    use super::*;

    const CHALLENGE: Challenge = [7; 32];

    /// Connects a client that replies to the daemon's greeting with `proof` and returns the daemon's
    /// result.
    async fn exchange_proofs(
        endpoint: &Endpoint,
        listener: &mut Listener,
        proof: impl FnOnce(&Greeting) -> [u8; 32],
    ) -> io::Result<()> {
        let program = async {
            let mut connection = endpoint.open().await?;
            connection.send(&CHALLENGE).await?;
            let greeting: Greeting = connection
                .receive()
                .await?
                .ok_or(io::ErrorKind::UnexpectedEof)?;
            connection.send(&proof(&greeting)).await?;
            Ok(connection)
        };

        let daemon = async {
            let mut connection = accept(listener).await?;
            endpoint.exchange_proofs(&mut connection).await
        };

        tokio::try_join!(program, daemon).map(|_| ())
    }

    #[track_caller]
    fn assert_refused(exchanged: io::Result<()>) {
        assert_eq!(
            exchanged.unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }

    #[tokio::test]
    async fn refuses_a_proof_with_another_key() {
        let (directory, endpoint, mut listener) = listening();
        let other = Endpoint::new(directory.path()).unwrap();

        let exchanged = exchange_proofs(&endpoint, &mut listener, |greeting| {
            let proof = other.proof(Side::Command, &CHALLENGE, &greeting.challenge);
            proof.into()
        });
        assert_refused(exchanged.await);
    }

    #[tokio::test]
    async fn refuses_a_proof_from_an_earlier_connection() {
        let (_directory, endpoint, mut listener) = listening();

        let mut earlier = [0; 32];
        let first_exchange = exchange_proofs(&endpoint, &mut listener, |greeting| {
            let proof = endpoint.proof(Side::Command, &CHALLENGE, &greeting.challenge);
            earlier = proof.into();
            earlier
        });
        first_exchange.await.unwrap();

        let exchanged = exchange_proofs(&endpoint, &mut listener, |_| earlier).await;
        assert_refused(exchanged);
    }

    #[tokio::test]
    async fn refuses_its_own_proof() {
        let (_directory, endpoint, mut listener) = listening();
        let exchanged = exchange_proofs(&endpoint, &mut listener, |greeting| greeting.proof).await;
        assert_refused(exchanged);
    }
}

mod command {
    use super::*;

    /// Replies to a command's challenge with `greeting` and verifies that the command sends nothing next.
    async fn refuses(
        endpoint: &Endpoint,
        mut listener: Listener,
        greeting: impl FnOnce(Challenge) -> Greeting,
    ) {
        let impostor = async {
            let mut connection = accept(&mut listener).await.unwrap();
            let challenge = connection.receive().await.unwrap().unwrap();
            connection.send(&greeting(challenge)).await.unwrap();

            let received = connection.receive::<serde_json::Value>().await;
            // If a command sends a message it will wait for a reply, so drop the listener to avoid hanging.
            drop((connection, listener));
            received
        };

        let command = async { endpoint.connect().await.map(|_| ()) };
        let (received, connected) = tokio::join!(impostor, command);
        assert!(matches!(received, Ok(None)), "{received:?}");
        assert_eq!(
            connected.unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }

    fn greeting(endpoint: &Endpoint, side: Side, theirs: Challenge) -> Greeting {
        let ours = [7; 32];
        Greeting {
            challenge: ours,
            proof: endpoint.proof(side, &theirs, &ours).into(),
            build: crate::BUILD.to_owned(),
        }
    }

    /// The daemon can give up before seeing the command's proof, which would drop any request sent early.
    #[tokio::test]
    async fn is_not_connected_before_the_daemon_accepts_its_proof() {
        let (_directory, endpoint, mut listener) = listening();

        let daemon = async {
            let mut connection = accept(&mut listener).await.unwrap();
            let challenge = connection.receive().await.unwrap().unwrap();
            let greeting = greeting(&endpoint, Side::Daemon, challenge);
            connection.send(&greeting).await.unwrap();

            let proof = connection.receive::<[u8; 32]>().await;
            assert!(matches!(proof, Ok(Some(_))), "{proof:?}");
            drop((connection, listener));
        };

        let command = async { endpoint.connect().await.map(|_| ()) };
        let ((), connected) = tokio::join!(daemon, command);
        assert_eq!(connected.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn sends_nothing_after_a_proof_with_another_key() {
        let (directory, endpoint, listener) = listening();
        let other = Endpoint::new(directory.path()).unwrap();

        refuses(&endpoint, listener, |theirs| {
            greeting(&other, Side::Daemon, theirs)
        })
        .await;
    }

    #[tokio::test]
    async fn sends_nothing_after_a_proof_from_an_earlier_connection() {
        let (_directory, endpoint, listener) = listening();
        refuses(&endpoint, listener, |_| {
            greeting(&endpoint, Side::Daemon, [8; 32])
        })
        .await;
    }

    #[tokio::test]
    async fn sends_nothing_after_the_proof_of_a_command() {
        let (_directory, endpoint, listener) = listening();
        refuses(&endpoint, listener, |theirs| {
            greeting(&endpoint, Side::Command, theirs)
        })
        .await;
    }
}

/// A command has to stop a daemon of any other build, so none of this can change.
mod what_every_build_shares {
    use serde_json::{json, to_value};

    use super::*;

    const KEY: [u8; 32] = [1; 32];

    #[test]
    fn is_the_endpoint_file() {
        let directory = TestDirectory::new();
        let path = directory.path().join("daemon.json");
        let content = json!({ "address": "an address", "key": KEY });
        fs::write(&path, content.to_string()).unwrap();

        let endpoint = Endpoint::read(&path).unwrap();
        assert_eq!((&*endpoint.address, endpoint.key), ("an address", KEY));
        assert_eq!(to_value(&endpoint).unwrap(), content);
    }

    #[test]
    fn is_the_greeting() {
        let greeting = Greeting {
            challenge: [2; 32],
            proof: [3; 32],
            build: "a build".to_owned(),
        };
        let expected =
            json!({ "challenge": vec![2; 32], "proof": vec![3; 32], "build": "a build" });
        assert_eq!(to_value(&greeting).unwrap(), expected);
    }

    #[test]
    fn are_the_proofs() {
        let endpoint = Endpoint {
            address: String::new(),
            key: KEY,
        };
        let proof = |side| endpoint.proof(side, &[2; 32], &[3; 32]).to_hex();
        assert_eq!(
            proof(Side::Daemon).as_str(),
            "2b9ddbc3ebce5464638c2342f4942b6a7f681974c8ccfb5c3c2e5223a95d294b"
        );
        assert_eq!(
            proof(Side::Command).as_str(),
            "d9259268235e10f79b48bdf045bcdffa38fe5ba35618998d105d1bfa8a008a77"
        );
    }

    #[test]
    fn is_the_request_to_stop() {
        assert_eq!(to_value(Request::Stop).unwrap(), json!("stop"));
    }
}

/// A reply listing many file names exceeds the handshake line limit.
#[tokio::test]
async fn a_command_receives_a_long_answer_of_the_daemon() {
    let (_directory, endpoint, mut listener) = listening();
    let (mut daemon, mut command) = connected(&endpoint, &mut listener).await;

    let answer = "a".repeat(2 * MAX_LINE_LENGTH);
    let (sent, received) = tokio::join!(daemon.send(&answer), command.receive::<String>());

    sent.unwrap();
    assert_eq!(received.unwrap().unwrap().len(), answer.len());
}

#[test]
fn an_endpoint_never_goes_into_an_older_file() {
    let directory = TestDirectory::new();
    let path = directory.path().join("daemon.json");
    fs::write(&path, "older").unwrap();

    let endpoint = Endpoint::new(directory.path()).unwrap();
    assert!(endpoint.write(&path).is_err());
    assert_eq!(fs::read_to_string(&path).unwrap(), "older");
}

/// The key would otherwise have only the state directory to protect it.
#[cfg(unix)]
#[test]
fn only_the_current_user_can_read_the_endpoint_file() {
    use std::os::unix::fs::PermissionsExt;

    let directory = TestDirectory::new();
    let path = directory.path().join("daemon.json");
    let endpoint = Endpoint::new(directory.path()).unwrap();
    endpoint.write(&path).unwrap();

    let mode = fs::metadata(path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
}

#[cfg(windows)]
mod windows {
    use tokio::{io::AsyncWriteExt, net::windows::named_pipe::ServerOptions};

    use super::*;
    use crate::windows::security::tests::rules;

    /// Windows lets another process request a different `max_instances` limit than the daemon used.
    #[tokio::test]
    async fn another_program_cannot_create_an_instance_of_the_pipe() {
        let (_directory, endpoint, mut listener) = listening();

        let refused = |when: &str| {
            for limit in [1, 253, 254] {
                let created = ServerOptions::new()
                    .max_instances(limit)
                    .create(&endpoint.address);
                assert!(created.is_err(), "{when}, {limit}: {created:?}");
            }

            let created = ServerOptions::new().create(&endpoint.address);
            assert!(created.is_err(), "{when}: {created:?}");
        };

        refused("at the start");

        let connections = connected(&endpoint, &mut listener).await;
        refused("while a command is connected");
        drop(connections);
        refused("after a command");
    }

    #[tokio::test]
    async fn the_daemon_does_not_share_a_pipe_with_another_program() {
        let directory = TestDirectory::new();
        let endpoint = Endpoint::new(directory.path()).unwrap();
        let _other = ServerOptions::new().create(&endpoint.address).unwrap();
        assert!(endpoint.listen().is_err());
    }

    #[tokio::test]
    async fn every_instance_has_the_same_rules_and_buffers() {
        let (_directory, endpoint, _listener) = listening();
        let mut programs = Vec::new();
        // `icacls` needs an instance as well.
        for _ in 0..250 {
            let program = endpoint.open().await.unwrap();
            let pipe = program.0.get_ref().info().unwrap();
            assert_eq!(pipe.max_instances, 254);
            assert_eq!([pipe.in_buffer_size, pipe.out_buffer_size], [65536; 2]);
            programs.push(program);
        }

        assert_eq!(rules(Path::new(&endpoint.address)), "D:P(A;;FA;;;USER)");
    }

    /// The buffers of the pipe's instances stay as large as the largest write.
    #[tokio::test]
    async fn the_daemon_writes_a_long_answer_in_pieces() {
        let (_directory, endpoint, mut listener) = listening();
        let _command = endpoint.open().await.unwrap();
        let mut stream = listener.accept().await.unwrap();

        let written = stream.write(&[0; 1024 * 1024]).await.unwrap();
        assert_eq!(written, 64 * 1024);
    }
}
