use super::*;

#[tokio::test]
async fn a_command_sends_nothing_to_a_program_that_does_not_know_the_secret() {
    let directory = tempfile::tempdir().unwrap();
    let endpoint = Endpoint::new(directory.path()).unwrap();
    let other = Endpoint::new(directory.path()).unwrap();
    let listener = endpoint.listen().unwrap();
    let impostor = async {
        let mut connection = accept(&listener).await.unwrap();
        connection.send(&other.greeting()).await.unwrap();
        connection.receive::<Request>().await
    };
    let command = async { endpoint.connect().await.map(|_| ()) };
    let (received, connected) = tokio::join!(impostor, command);
    assert!(matches!(received, Ok(None)), "{received:?}");
    assert!(connected.is_err());
}

#[test]
fn an_endpoint_never_goes_into_an_older_file() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("daemon.json");
    fs::write(&path, "older").unwrap();
    let endpoint = Endpoint::new(directory.path()).unwrap();
    assert!(endpoint.write(&path).is_err());
    assert_eq!(fs::read_to_string(&path).unwrap(), "older");
}
