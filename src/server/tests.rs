use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, duplex, split},
    time::timeout,
};

use super::*;
use crate::protocol::hello::{ClientDetails, Role, SessionId, greet_server};

fn server_details() -> ServerDetails {
    ServerDetails {
        root: "/srv/yonder".to_owned(),
        home: None,
        is_sandboxed: true,
    }
}

#[tokio::test(start_paused = true)]
async fn serves_a_client_until_it_leaves() {
    let (client, server) = duplex(1024);
    let (server_reader, server_writer) = split(server);
    let mut served = tokio::spawn(serve(server_reader, server_writer, Ok(server_details())));

    let (reader, mut writer) = split(client);
    let details = ClientDetails {
        role: Role::Primary,
        session: SessionId([0; 16]),
    };
    greet_server::<_, _, ()>(reader, &mut writer, &details)
        .await
        .unwrap();
    let early = timeout(2 * HELLO_TIME_LIMIT, &mut served).await;
    assert!(early.is_err(), "the server left before the client");

    writer.shutdown().await.unwrap();
    served.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn stops_waiting_for_a_client_that_sends_nothing() {
    let (mut client, server) = duplex(1024);
    let (reader, writer) = split(server);
    let error = serve(reader, writer, Ok(server_details()))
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
