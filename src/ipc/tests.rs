use super::*;
use crate::test_directory::TestDirectory;

#[tokio::test]
async fn a_command_sends_nothing_to_a_program_that_does_not_know_the_secret() {
    let directory = TestDirectory::new();
    let endpoint = Endpoint::new(directory.path()).unwrap();
    let other = Endpoint::new(directory.path()).unwrap();
    let listener = endpoint.listen().unwrap();
    let impostor = async {
        let mut connection = accept(&listener).await.unwrap();
        let greeting = Greeting {
            secret: other.secret,
            build: crate::BUILD.to_owned(),
        };
        connection.send(&greeting).await.unwrap();
        connection.receive::<serde_json::Value>().await
    };
    let command = async { endpoint.connect().await.map(|_| ()) };
    let (received, connected) = tokio::join!(impostor, command);
    assert!(matches!(received, Ok(None)), "{received:?}");
    assert!(connected.is_err());
}

/// The names of many files take more than the limit before the greeting.
#[tokio::test]
async fn a_command_receives_a_long_answer_of_the_daemon() {
    let directory = TestDirectory::new();
    let endpoint = Endpoint::new(directory.path()).unwrap();
    let listener = endpoint.listen().unwrap();
    let answer = "a".repeat(2 * MAX_LINE_LENGTH);
    let daemon = async {
        let mut connection = accept(&listener).await.unwrap();
        endpoint.greet(&mut connection).await.unwrap();
        connection.send(&answer).await.unwrap();
    };
    let command = async {
        let (mut connection, _) = endpoint.connect().await.unwrap();
        connection.receive::<String>().await.unwrap()
    };
    let ((), received) = tokio::join!(daemon, command);
    assert_eq!(received.unwrap().len(), answer.len());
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
