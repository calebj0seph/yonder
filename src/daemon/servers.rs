//! The servers, with one primary connection to each.

use std::{
    collections::BTreeMap,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::time::Instant;
use tracing::{info, warn};

use super::primary::Primary;
use crate::{
    config::{Config, ServerName},
    error::CliError,
    protocol::hello::{ClientDetails, Role, SessionId},
    sync::id::Id,
    transport::{
        self, Connection,
        error::ConnectError,
        remote::{DataRoot, SshCommand},
    },
};

#[cfg(test)]
mod tests;

/// The shortest time between a failed attempt to connect and the next one. An SSH server can block
/// an address from which failures come quickly.
const RETRY_DELAY: Duration = Duration::from_secs(15);

type Connecting = Pin<Box<dyn Future<Output = Result<Connection, ConnectError>> + Send>>;

/// Opens a connection. Tests join it to a server in the same process.
pub type Dial = Box<dyn Fn(SshCommand, DataRoot) -> Connecting + Send + Sync>;

/// Returns the function that connects with the system's `ssh`.
pub fn dial_with_ssh() -> Dial {
    Box::new(|ssh, root| {
        Box::pin(async move {
            let details = ClientDetails {
                role: Role::Primary,
                session: SessionId::random(),
            };
            transport::connect(&ssh, &root, &details).await
        })
    })
}

pub struct Servers {
    client: Id,
    dial: Dial,
    attempts: Mutex<BTreeMap<ServerName, LastAttempt>>,
}

/// The last attempt to connect to a server. The lock makes commands that need the same server share
/// one login.
type LastAttempt = Arc<tokio::sync::Mutex<Option<Attempt>>>;

struct Attempt {
    /// A change in the configuration file changes this command, which makes the attempt obsolete.
    ssh: SshCommand,
    outcome: Outcome,
}

enum Outcome {
    Connected(Arc<Primary>),
    /// Only a command from the user allows another login, because an SSH server can block an
    /// address after a few that it refused.
    LoginRefused(CliError),
    Failed {
        error: CliError,
        at: Instant,
    },
}

impl Servers {
    pub fn new(client: Id, dial: Dial) -> Self {
        Self {
            client,
            dial,
            attempts: Mutex::default(),
        }
    }

    /// Returns the open connection to a server, or connects. Soon after a failure it returns the
    /// same error without another attempt.
    pub async fn primary(
        &self,
        config: &Config,
        name: &ServerName,
    ) -> Result<Arc<Primary>, CliError> {
        let server = config.server(name)?;
        let ssh = config.serve_command(server);
        let attempt = self.attempt(name);
        let mut attempt = attempt.lock().await;
        if let Some(last) = &*attempt
            && last.ssh == ssh
        {
            match &last.outcome {
                Outcome::Connected(primary) if primary.is_open() => return Ok(Arc::clone(primary)),
                Outcome::LoginRefused(error) => return Err(error.clone()),
                Outcome::Failed { error, at } if at.elapsed() < RETRY_DELAY => {
                    return Err(error.clone());
                }
                Outcome::Connected(_) | Outcome::Failed { .. } => {}
            }
        }
        // Closes a connection from before a change in the configuration, which would keep the data
        // root locked.
        *attempt = None;

        let failed = |mut error: CliError| {
            error.hint = Some(format!(
                "{} After a failure, Yonder tries again only after {} seconds, or after `yonder \
                 server check {name}` succeeds.",
                error.hint.unwrap_or_default(),
                RETRY_DELAY.as_secs(),
            ));
            let at = Instant::now();
            Outcome::Failed { error, at }
        };
        let outcome = match (self.dial)(ssh.clone(), server.root.clone()).await {
            Ok(connection) => {
                let primary = Primary::new(name.to_string(), connection);
                match primary.open_root(self.client.clone()).await {
                    Ok(()) => Outcome::Connected(Arc::new(primary)),
                    Err(error) => failed(error),
                }
            }
            Err(error) => {
                let mut reported = CliError::connect(&error, &server.destination);
                if matches!(error, ConnectError::LoginFailed(_)) {
                    let hint = reported.hint.unwrap_or_default();
                    reported.hint = Some(format!(
                        "{hint} Then run `yonder server check {name}`. Until that succeeds, Yonder \
                         does not try to log in by itself."
                    ));
                    Outcome::LoginRefused(reported)
                } else {
                    failed(reported)
                }
            }
        };
        let result = match &outcome {
            Outcome::Connected(primary) => {
                info!("connected to {name}");
                Ok(Arc::clone(primary))
            }
            Outcome::LoginRefused(error) | Outcome::Failed { error, .. } => {
                warn!("could not connect to {name}: {}", error.message);
                Err(error.clone())
            }
        };
        *attempt = Some(Attempt { ssh, outcome });
        result
    }

    /// Waits for a new reply from a server. An open connection does not show that the server is still
    /// there, because it takes 15 seconds to notice a silent one.
    pub async fn check(&self, primary: &Primary) -> Result<(), CliError> {
        primary.open_root(self.client.clone()).await
    }

    /// Lets the next command connect at once, because the user has just reached the server.
    pub async fn forget_failure(&self, name: &ServerName) {
        let attempt = self.attempt(name);
        let mut attempt = attempt.lock().await;
        if let Some(last) = &*attempt
            && !matches!(last.outcome, Outcome::Connected(_))
        {
            *attempt = None;
        }
    }

    /// Closes the connections to servers that the user has removed from the configuration, because
    /// each one keeps a data root locked.
    pub fn keep_only(&self, config: &Config) {
        let mut attempts = self.attempts.lock().unwrap();
        attempts.retain(|name, _| config.servers.contains_key(name));
    }

    fn attempt(&self, name: &ServerName) -> LastAttempt {
        let mut attempts = self.attempts.lock().unwrap();
        Arc::clone(attempts.entry(name.clone()).or_default())
    }
}
