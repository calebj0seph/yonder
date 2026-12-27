//! The server's end of a connection, which `yonder serve` runs.

#[cfg(target_os = "linux")]
use std::path::Path;

use tokio::io::{self, AsyncRead, AsyncWrite};

use crate::{
    protocol::hello::{HelloError, Refusal, ServerDetails, greet_client, refuse_client},
    transport::HELLO_TIME_LIMIT,
};
#[cfg(target_os = "linux")]
use crate::{sandbox, transport::remote::DataRoot};

#[cfg(target_os = "linux")]
mod root;
#[cfg(test)]
mod tests;

/// The reason that `yonder serve` stopped before the client closed the connection.
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error(transparent)]
    Refused(#[from] Refusal),
    #[error(transparent)]
    Hello(#[from] HelloError),
    #[error("the client sent no hello within {} seconds", HELLO_TIME_LIMIT.as_secs())]
    NoHello,
    #[error("could not read from the client: {0}")]
    Read(#[source] io::Error),
}

/// Prepares the data root, and confines the process to it unless `is_sandboxed` is false.
///
/// Call it before the process reads anything from the client or starts a thread.
#[cfg(target_os = "linux")]
pub fn prepare(root: &DataRoot, is_sandboxed: bool) -> Result<ServerDetails, Refusal> {
    let home = etcetera::home_dir()
        .ok()
        .and_then(|home| home.into_os_string().into_string().ok());
    let path = root
        .expand(home.as_deref())
        .ok_or_else(|| Refusal::RootUnusable("the user has no home directory".to_owned()))?;
    let handle = root::prepare(Path::new(&path), home.as_deref().map(Path::new))
        .map_err(|error| Refusal::RootUnusable(error.to_string()))?;
    if is_sandboxed {
        sandbox::confine(&handle)
            .map_err(|error| Refusal::SandboxUnavailable(error.to_string()))?;
    }
    Ok(ServerDetails {
        root: path,
        home,
        is_sandboxed,
    })
}

/// Answers a client's hello, and returns when the client closes the connection.
///
/// After a refusal it reads nothing from the client, because the process may have no sandbox.
pub async fn serve<R, W>(
    reader: R,
    mut writer: W,
    prepared: Result<ServerDetails, Refusal>,
) -> Result<(), ServeError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let details = match prepared {
        Ok(details) => details,
        Err(refusal) => {
            refuse_client(&mut writer, &refusal).await?;
            return Err(refusal.into());
        }
    };
    let greeting = tokio::time::timeout(
        HELLO_TIME_LIMIT,
        greet_client::<_, _, ()>(reader, &mut writer, &details),
    )
    .await
    .map_err(|_| ServeError::NoHello)??;
    let mut reader = greeting.frames.into_inner();
    io::copy(&mut reader, &mut io::sink())
        .await
        .map_err(ServeError::Read)?;
    Ok(())
}
