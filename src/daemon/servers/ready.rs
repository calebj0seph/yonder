//! Pre-opened helper connections waiting for the next `yonder exec`, so a program can start without waiting
//! for an SSH login.
//!
//! Only commands trigger refill logins. Each command that obtains a helper connection orders enough logins to
//! fill the configured pool. A connection that drops is not replaced until the next command, so neither a
//! lost network nor a server can cause unbounded reconnects.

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

/// Maximum age of a ready connection before it is discarded. A remote program inherits the login's account
/// and environment, either of which can change over time (for example via `~/.ssh/config`).
const AGE_LIMIT: Duration = Duration::from_secs(10 * 60);

/// Total time a command spends probing ready connections for liveness before falling back to a fresh login.
const ANSWER_LIMIT: Duration = Duration::from_secs(2);

/// Pool of ready helper connections to one server. Dropping it closes all ready connections and aborts
/// in-flight refill logins.
#[derive(Default)]
pub(super) struct Ready {
    /// FIFO queue of ready connections, so the oldest connection is handed to the next command.
    connections: VecDeque<Waiting>,
    /// Number of remaining refill logins ordered by commands. `refill` stays running while this is non-zero.
    ordered: usize,
    refill: JoinSet<()>,
}

/// One idle ready connection waiting in the pool.
struct Waiting {
    /// Configured `ssh` command at login time (as in [`State`](super::State)). The connection is only used
    /// while the configuration still matches.
    ssh: SshCommand,

    helper: HelperConnection,
    since: Instant,

    /// Background task that removes this connection from the queue if it closes or reaches [`AGE_LIMIT`].
    _end: JoinSet<()>,
}

impl Waiting {
    fn is_over(&self) -> bool {
        self.helper.ended.is_finished() || self.since.elapsed() >= AGE_LIMIT
    }
}

impl Ready {
    /// Drops ready connections and cancels ordered logins beyond `count`, in case the user lowered
    /// `exec_ready`.
    pub(super) fn keep_at_most(&mut self, count: ReadyCount) {
        self.connections.truncate(count.get());
        self.ordered = self.ordered.min(count.get() - self.connections.len());
        if self.ordered == 0 {
            self.refill = JoinSet::new();
        }
    }
}

impl Servers {
    /// Returns a helper connection to `name` for one command, reusing a ready connection (including one that
    /// finishes opening while waiting for a login slot) or opening a fresh one. Orders refill logins
    /// afterwards.
    pub async fn helper(self: &Arc<Self>, name: &ServerName) -> Result<HelperConnection, CliError> {
        let server = self.server(name);
        let helper = {
            let mut place = pin!(maybe_done(server.helper_logins.acquire()));

            // Register for a login slot before probing ready connections so later commands cannot jump the
            // queue.
            poll_immediate(place.as_mut()).await;

            let mut patience = ANSWER_LIMIT;
            loop {
                if let Some(helper) = self.take_ready(name, &mut patience).await {
                    break helper;
                }

                select! {
                    // Prefer a newly ready connection over starting a new login, which could fail even when
                    // the ready one works.
                    biased;
                    () = server.became_ready.notified(), if !patience.is_zero() => {}
                    () = place.as_mut() => {
                        let _place = place
                            .as_mut()
                            .take_output()
                            .expect("it is done")
                            .expect("nothing closes it");
                        break self.log_in_to_helper(name, Caller::Command).await?.1;
                    }
                }
            }
        };

        self.order(name).await;
        Ok(helper)
    }

    /// Pops and returns a ready connection that answers a liveness probe within the remaining `patience`
    /// budget (from [`ANSWER_LIMIT`]). Because no start request has been sent, discarding a dead connection
    /// and logging in fresh cannot run a program twice.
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
                    // Re-check configuration because `name` may point to a different account or machine since
                    // login.
                    let config = self.existing_config().await.ok()?;
                    let configured = config.server(name).ok()?;
                    if config.serve_command(configured) == ssh {
                        return Some(helper);
                    }
                }
                Ok(false) => {}
                Err(_) => {
                    // A probe timeout suggests the network dropped, so discard any older ready connections
                    // from before the probe.
                    let ready = &mut server.state.lock().unwrap().ready;
                    ready.connections.retain(|waiting| waiting.since > asked);
                    return None;
                }
            }
        }

        None
    }

    /// Orders enough refill logins to top up the ready pool after a command has obtained a connection.
    async fn order(self: &Arc<Self>, name: &ServerName) {
        let config = self.existing_config().await;
        let count = config
            .as_ref()
            .ok()
            .and_then(|config| config.servers.get(name))
            .map_or(0, |server| server.exec_ready.get());
        if count == 0 {
            return;
        }

        let server = self.server(name);
        let ready = &mut server.state.lock().unwrap().ready;
        let is_refilling = ready.ordered > 0;
        ready.ordered = count.saturating_sub(ready.connections.len());

        if !is_refilling && ready.ordered > 0 {
            ready.refill = JoinSet::new();
            ready.refill.spawn(Arc::clone(self).refill(name.clone()));
        }
    }

    /// Opens ordered ready connections sequentially. Any failure stops the remaining logins, and is hidden
    /// from commands unless the server refused authentication.
    async fn refill(self: Arc<Self>, name: ServerName) {
        let server = self.server(&name);
        while server.state.lock().unwrap().ready.ordered > 0 {
            // Do not take a `helper_logins` permit so commands keep the full login concurrency they have
            // without ready connections.
            let Ok((ssh, helper)) = self.log_in_to_helper(&name, Caller::Watcher).await else {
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
