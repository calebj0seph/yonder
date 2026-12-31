//! Extra SSH connections, which carry the stream of a primary connection together with it.

use std::{sync::Weak, time::Duration};

use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::{
    select,
    sync::watch,
    time::{Instant, MissedTickBehavior, interval},
};
use tracing::{info, warn};

use super::{DialExtra, Server};
use crate::{
    config::{MaxConnections, ServerName},
    daemon::primary::{Primary, unexpected},
    error::CliError,
    protocol::message::{Reply, Request},
    transport::{
        ExtraConnection, end_ssh, error::ConnectError, remote::SshCommand, stream::Connections,
    },
};

pub mod rule;
#[cfg(test)]
mod tests;

use rule::{Measured, Rule};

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
    /// Doesn't keep the server alive, because the server holds the primary connection.
    pub(super) server: Weak<Server>,
}

impl ExtraConnections {
    /// Opens and closes extra connections as the [rule](rule) decides, until the primary connection has
    /// `ended`.
    ///
    /// When the primary connection ends, the extra ones close too, and each `ssh` ends within about a second.
    /// When the runtime ends, each `ssh` is killed.
    pub async fn manage_until<E>(self, ended: impl Future<Output = E>) {
        select! {
            _ = ended => {}
            () = self.manage() => {}
        }
    }

    async fn manage(&self) {
        let mut setting = self.maximum.clone();
        let mut rule = Rule::default();
        let mut joining = FuturesUnordered::new();
        let mut seconds = interval(Duration::from_secs(1));
        seconds.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            let is_second_over = select! {
                _ = seconds.tick() => true,
                Ok(()) = setting.changed() => false,
                Some(joined) = joining.next() => {
                    if let Err(error) = joined {
                        warn!("could not open an extra connection to {}: {error}", self.name);
                    }
                    false
                }
            };

            let open = self.connections.count();
            // Without this, the rule would count the extra connections of an ended primary connection as
            // lost, and start a long wait.
            if open == 0 {
                return;
            }

            let Some(server) = self.server.upgrade() else {
                return;
            };
            let is_login_refused = server.state.lock().unwrap().refused_login().is_some();
            let measured = Measured {
                now: Instant::now(),
                progress: self.connections.progress(),
                open,
                joining: joining.len(),
                maximum: setting.borrow_and_update().get(),
                is_login_refused,
                is_second_over,
            };
            let wanted = rule.wanted(&mut server.extra_logins.lock().unwrap(), &measured);

            // The attempts belong to one step, so they end together.
            if open + joining.len() > wanted {
                joining.clear();
            }
            self.connections.keep_at_most(wanted);
            for _ in open + joining.len()..wanted {
                joining.push(self.join());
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
