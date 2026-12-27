use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, duplex, split},
    time::timeout,
};

use super::*;
use crate::protocol::hello::{ClientDetails, Role, SessionId, greet_server};

#[tokio::test(start_paused = true)]
async fn serves_a_client_until_it_leaves() {
    let (client, server) = duplex(1024);
    let (server_reader, server_writer) = split(server);
    let mut served = tokio::spawn(serve(server_reader, server_writer));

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
    let error = serve(reader, writer).await.unwrap_err();
    assert!(matches!(error, ServeError::NoHello));
    // The client got the server's hello all the same.
    assert_eq!(client.read_u8().await.unwrap(), 0);
}
