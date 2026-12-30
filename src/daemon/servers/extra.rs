//! Extra SSH connections, which carry the stream of a primary connection together with it.

use std::{sync::Weak, time::Duration};

use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::{select, sync::watch, time::sleep};
use tracing::{info, warn};

use super::DialExtra;
use crate::{
    config::{MaxConnections, ServerName},
    daemon::primary::{Primary, unexpected},
    error::CliError,
    protocol::message::{Reply, Request},
    transport::{
        ExtraConnection, end_ssh, error::ConnectError, remote::SshCommand, stream::Connections,
    },
};

#[cfg(test)]
mod tests;

/// Maximum number of concurrent logins to one server for extra connections. Before raising it, read
/// [`MAX_HELPER_LOGINS`](super::MAX_HELPER_LOGINS).
pub const MAX_EXTRA_LOGINS: usize = 3;

/// Reason why an extra connection could not join.
#[derive(Debug, thiserror::Error)]
enum JoinError {
    #[error(transparent)]
    Connect(#[from] ConnectError),
    #[error("the server could not create the pipes for it")]
    NoPipes,
    #[error("{}", .0.message)]
    Adding(CliError),
    #[error("the primary connection has ended")]
    Ended,
}

impl From<CliError> for JoinError {
    fn from(error: CliError) -> Self {
        Self::Adding(error)
    }
}

/// Opens and closes the extra connections that belong to one primary connection.
pub struct ExtraConnections {
    pub name: ServerName,
    /// Doesn't keep the connection open.
    pub primary: Weak<Primary>,
    pub connections: Connections,
    pub ssh: SshCommand,
    pub dial: DialExtra,
    /// `max_connections` from the configuration.
    pub maximum: watch::Receiver<MaxConnections>,
}

impl ExtraConnections {
    /// Opens extra connections once the primary one is busy, and closes some when the user lowers
    /// `max_connections`. Finishes when the primary connection has `ended`.
    ///
    /// When the primary connection ends, the extra ones close too, and each `ssh` ends within about a second.
    /// When the runtime ends, each `ssh` is killed.
    pub async fn manage_until<E>(mut self, ended: impl Future<Output = E>) {
        let keep = async {
            // With the default of 1, this waits until the user raises it.
            let _ = self.maximum.wait_for(|maximum| maximum.get() > 1).await;
            wait_until_busy(&self.connections).await;
            self.open_all().await;

            while self.maximum.changed().await.is_ok() {
                let maximum = self.maximum.borrow_and_update().get();
                self.connections.keep_at_most(maximum);
            }
        };

        select! {
            _ = ended => {}
            () = keep => {}
        }
    }

    /// Opens as many connections as `max_connections` allows. After a failure, it starts no more, because an
    /// SSH server can block an address that fails repeatedly in quick succession.
    async fn open_all(&self) {
        let mut missing = self.maximum.borrow().get() - 1;
        let mut joining = FuturesUnordered::new();
        // The first one goes alone, so that a refused key fails once and not several times.
        let mut at_once = 1;

        loop {
            while missing > 0 && joining.len() < at_once {
                joining.push(self.join());
                missing -= 1;
            }

            match joining.next().await {
                Some(Ok(())) => at_once = MAX_EXTRA_LOGINS,
                Some(Err(error)) => {
                    warn!(
                        "could not open an extra connection to {}: {error}",
                        self.name
                    );
                    missing = 0;
                }
                None => return,
            }
        }
    }

    /// Opens an extra connection and adds it to the stream on both sides.
    async fn join(&self) -> Result<(), JoinError> {
        let ExtraConnection {
            connection,
            relay_name,
            ssh,
        } = (self.dial)(self.ssh.clone()).await?;
        let name = relay_name.ok_or(JoinError::NoPipes)?;

        let primary = self.primary.upgrade().ok_or(JoinError::Ended)?;
        let mut adding = primary.send(Request::AddRelay { name }).await?;
        drop(primary);
        match adding.answer().await?.0 {
            Reply::RelayAdded => {}
            reply => return Err(unexpected(&reply).into()),
        }

        let id = self.connections.add(connection);
        let closed = self.connections.closed(id);
        let name = self.name.clone();
        info!("opened an extra connection to {name}");
        tokio::spawn(async move {
            closed.await;
            info!("an extra connection to {name} ended");
            end_ssh(ssh).await;
        });
        Ok(())
    }
}

/// Waits until the stream has waited for room during most of each of three seconds in a row.
async fn wait_until_busy(connections: &Connections) {
    let mut busy_seconds = 0;
    let mut waited_before = connections.progress().waited;
    while busy_seconds < 3 {
        sleep(Duration::from_secs(1)).await;
        let waited = connections.progress().waited;
        let is_busy = waited - waited_before > Duration::from_millis(500);
        busy_seconds = if is_busy { busy_seconds + 1 } else { 0 };
        waited_before = waited;
    }
}
