//! The server's end of a connection, which `yonder serve` runs.

use tokio::io::{self, AsyncRead, AsyncWrite};

use crate::{
    protocol::hello::{HelloError, greet_client},
    transport::HELLO_TIME_LIMIT,
};

#[cfg(test)]
mod tests;

/// The reason that `yonder serve` stopped before the client closed the connection.
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error(transparent)]
    Hello(#[from] HelloError),
    #[error("the client sent no hello within {} seconds", HELLO_TIME_LIMIT.as_secs())]
    NoHello,
    #[error("could not read from the client: {0}")]
    Read(#[source] io::Error),
}

/// Answers a client's hello, and returns when the client closes the connection.
pub async fn serve<R, W>(reader: R, mut writer: W) -> Result<(), ServeError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let greeting = tokio::time::timeout(
        HELLO_TIME_LIMIT,
        greet_client::<_, _, ()>(reader, &mut writer),
    )
    .await
    .map_err(|_| ServeError::NoHello)??;
    let mut reader = greeting.frames.into_inner();
    io::copy(&mut reader, &mut io::sink())
        .await
        .map_err(ServeError::Read)?;
    Ok(())
}
