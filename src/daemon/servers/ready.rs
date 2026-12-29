//! Connections that wait for the next `yonder exec`, so that a program starts without waiting for a login.
//!
//! Only commands lead to logins. Each command that gets its connection orders as many as are missing at that
//! moment. A connection that ends is not replaced before the next command, so neither a lost network nor a
//! server can cause more.

use std::{collections::VecDeque, pin::pin, sync::Arc, time::Duration};

use futures_util::future::{maybe_done, poll_immediate};
use tokio::{
    select,
    task::JoinSet,
    time::{Instant, timeout},
};

use super::{Caller, Servers};
use crate::{
    config::{ReadyCount, ServerName},
    error::CliError,
    transport::{helper::HelperConnection, remote::SshCommand},
};

/// How long a connection waits for a command. A program gets the account and the environment of the login, and
/// both can have changed since, for example in `~/.ssh/config`.
const AGE_LIMIT: Duration = Duration::from_secs(10 * 60);

/// How long a command waits for signs of life from ready connections in all, before it does without them.
const ANSWER_LIMIT: Duration = Duration::from_secs(2);

/// The ready connections to one server. Dropping this closes them, and ends the logins for others.
#[derive(Default)]
pub(super) struct Ready {
    /// The oldest one comes first, and the next command gets it.
    connections: VecDeque<Waiting>,
    /// The number of logins that commands have ordered and that have not ended. `refill` runs while there are any.
    ordered: usize,
    refill: JoinSet<()>,
}

/// A ready connection.
struct Waiting {
    /// As in [`State`](super::State). A command uses the connection only while the configuration says the same.
    ssh: SshCommand,
    helper: HelperConnection,
    since: Instant,
    /// Takes the connection out of the queue when it ends by itself, or after [`AGE_LIMIT`].
    _end: JoinSet<()>,
}

impl Waiting {
    fn is_over(&self) -> bool {
        self.helper.ended.is_finished() || self.since.elapsed() >= AGE_LIMIT
    }
}

impl Ready {
    /// Gives up what goes beyond this number, which the user can have lowered.
    pub(super) fn keep_at_most(&mut self, count: ReadyCount) {
        self.connections.truncate(count.get());
        self.ordered = self.ordered.min(count.get() - self.connections.len());
        if self.ordered == 0 {
            self.refill = JoinSet::new();
        }
    }
}

impl Servers {
    /// Returns a connection to the helper on a server, for one command. This is one that is ready, or that becomes
    /// ready while the command waits for a place to log in itself.
    pub async fn helper(self: &Arc<Self>, name: &ServerName) -> Result<HelperConnection, CliError> {
        let server = self.server(name);
        let helper = {
            let mut place = pin!(maybe_done(server.helper_logins.acquire()));
            // Commands that start while this one asks for a sign of life would otherwise get a place first.
            poll_immediate(place.as_mut()).await;
            let mut patience = ANSWER_LIMIT;
            loop {
                if let Some(helper) = self.take_ready(name, &mut patience).await {
                    break helper;
                }
                select! {
                    // A login could fail although the connection works.
                    biased;
                    () = server.became_ready.notified(), if !patience.is_zero() => {}
                    () = place.as_mut() => {
                        let place = place.as_mut().take_output();
                        let _place = place.expect("it is done").expect("nothing closes it");
                        break self.log_in_to_helper(name, Caller::Command).await?.1;
                    }
                }
            }
        };
        self.order(name).await;
        Ok(helper)
    }

    /// Returns a connection that has just answered. Nothing has been asked of it, so a command can log in
    /// instead of a dead one, and no program starts twice. `patience` is what is left of [`ANSWER_LIMIT`].
    async fn take_ready(
        &self,
        name: &ServerName,
        patience: &mut Duration,
    ) -> Option<HelperConnection> {
        let server = self.server(name);
        let take = || server.state.lock().unwrap().ready.connections.pop_front();
        while let Some(Waiting {
            ssh, mut helper, ..
        }) = take()
        {
            let asked = Instant::now();
            let answer = timeout(*patience, helper.link.probe.is_answered()).await;
            *patience = patience.saturating_sub(asked.elapsed());
            match answer {
                Ok(true) => {
                    // The server's name can lead to another account or machine since the login.
                    let config = self.existing_config().await.ok()?;
                    let configured = config.server(name).ok()?;
                    if config.serve_command(configured) == ssh {
                        return Some(helper);
                    }
                }
                Ok(false) => {}
                Err(_) => {
                    // The network was probably gone, so the others from before are dead too.
                    let ready = &mut server.state.lock().unwrap().ready;
                    ready.connections.retain(|waiting| waiting.since > asked);
                    return None;
                }
            }
        }
        None
    }

    /// Orders the logins that are missing, because a command has got its connection.
    async fn order(self: &Arc<Self>, name: &ServerName) {
        let config = self.existing_config().await;
        let configured = config.as_ref().ok();
        let configured = configured.and_then(|config| config.servers.get(name));
        let count = configured.map_or(0, |server| server.exec_ready.get());
        if count == 0 {
            return;
        }
        let server = self.server(name);
        let ready = &mut server.state.lock().unwrap().ready;
        let is_running = ready.ordered > 0;
        ready.ordered = count.saturating_sub(ready.connections.len());
        if !is_running && ready.ordered > 0 {
            ready.refill = JoinSet::new();
            ready.refill.spawn(Arc::clone(self).refill(name.clone()));
        }
    }

    /// Does the ordered logins, one after the other. A failure ends all of them, and no command learns of it
    /// unless the server has refused the login.
    async fn refill(self: Arc<Self>, name: ServerName) {
        let server = self.server(&name);
        while server.state.lock().unwrap().ready.ordered > 0 {
            // This takes none of the places, so that commands have as many as without ready connections.
            let login = self.log_in_to_helper(&name, Caller::Watcher);
            let Ok((ssh, helper)) = login.await else {
                break;
            };
            let mut end = JoinSet::new();
            end.spawn({
                let server = Arc::downgrade(&server);
                let mut round_trip = helper.link.round_trip.clone();
                async move {
                    let ended = async { while round_trip.changed().await.is_ok() {} };
                    let _ = timeout(AGE_LIMIT, ended).await;
                    if let Some(server) = server.upgrade() {
                        let ready = &mut server.state.lock().unwrap().ready;
                        ready.connections.retain(|waiting| !waiting.is_over());
                    }
                }
            });
            let ready = &mut server.state.lock().unwrap().ready;
            ready.connections.push_back(Waiting {
                ssh,
                helper,
                since: Instant::now(),
                _end: end,
            });
            ready.ordered -= 1;
            server.became_ready.notify_one();
        }
        server.state.lock().unwrap().ready.ordered = 0;
    }
}
