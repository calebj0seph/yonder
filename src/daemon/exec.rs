//! Running `yonder exec` in the daemon, relaying messages between the command and the helper on a server.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::pending,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::SinkExt;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    select,
    sync::watch,
    time::timeout,
};
use tracing::info;

use super::{
    primary::SERVER_FAILED,
    syncs::{Syncs, exec::Starting},
};
use crate::{
    config::ServerName,
    error::CliError,
    ipc::exec::{Answer, ExecRequest, Frames, next, outcome_unknown},
    protocol::exec::{FromHelper, FromProgram, NotStarted, ToHelper, ToProgram, frame},
    sync::{id::Id, name::SyncName},
    transport::{helper::HelperConnection, link::Link},
};

#[cfg(test)]
mod tests;

/// The longest wait for a helper to end a program. The helper takes a little more than 5 seconds when the
/// program ignores `SIGTERM`.
const END_TIME_LIMIT: Duration = Duration::from_secs(10);

/// Tracks queued flushes and `yonder exec` commands (starting or running) so they can be notified when a sync
/// stops or is deleted.
#[derive(Default)]
pub struct Commands {
    /// Keyed by sync ID and server name. Sending on a channel cancels queued flushes and commands whose
    /// program has not started yet, and dropping the sender ends running programs as well.
    ends: Mutex<BTreeMap<(Id, ServerName), watch::Sender<()>>>,
}

/// Notification handle telling a command or flush when its sync is stopped or deleted.
pub struct End(watch::Receiver<()>);

impl End {
    /// Returns whether the sync has been stopped or deleted since this handle was registered, even if it was
    /// later restarted.
    pub fn is_stopped(&self) -> bool {
        self.0.has_changed().unwrap_or(true)
    }

    /// Waits until the sync is stopped or deleted.
    async fn stopped(&mut self) {
        let _ = self.0.changed().await;
    }

    /// Waits until the sync is deleted. A running program continues when its sync is only stopped.
    async fn deleted(&mut self) {
        while self.0.changed().await.is_ok() {}
    }
}

impl Commands {
    pub fn add(&self, sync: &Id, server: &ServerName) -> End {
        let mut ends = self.ends.lock().unwrap();
        let sender = ends.entry((sync.clone(), server.clone())).or_default();
        End(sender.subscribe())
    }

    /// Cancels queued flushes for `sync` and any `yonder exec` commands whose program has not started yet.
    /// Callers must hold the sync's [`LoneTurn`](super::syncs::turns::LoneTurn), because a start request
    /// could otherwise be in flight.
    pub fn stop(&self, sync: &Id) {
        for ((other, _), sender) in self.ends.lock().unwrap().iter() {
            if other == sync {
                sender.send_replace(());
            }
        }
    }

    /// Signals commands and running programs for `sync` on `servers` to end, without waiting for them.
    pub fn end(&self, sync: &Id, servers: &BTreeSet<ServerName>) {
        let mut ends = self.ends.lock().unwrap();
        ends.retain(|(other, server), _| other != sync || !servers.contains(server));
    }
}

/// Flushes the sync, runs the requested program, and returns once the program ends or the command
/// disconnects.
pub async fn run<S: AsyncRead + AsyncWrite>(
    request: ExecRequest,
    mut command: Frames<S, ToProgram, Answer>,
    syncs: &Arc<Syncs>,
) {
    // Returns `Err(None)` when the command disconnects, and `Err(Some(error))` for a failure to report.
    let startup = async {
        let (key, mut end) = syncs.add_exec(&request).await.map_err(Some)?;

        let prepare_and_start = async {
            let mut prepared = syncs
                .prepare_exec(&key, &request.server)
                .await
                .map_err(Some)?;

            // Ignore send errors here because sending `Answer::Starting` immediately below will fail as well.
            if let Some(warning) = prepared.warning.take() {
                let _ = command.outgoing.send(frame(Answer::Warning(warning))).await;
            }

            // Tell the command that startup is beginning before sending the start request to the helper.
            command
                .outgoing
                .send(frame(Answer::Starting))
                .await
                .map_err(|_| None)?;

            syncs
                .start_program(&request, &key, prepared)
                .await
                .map_err(Some)
        };

        let starting = select! {
            // When both are ready, a program must not start for a sync that was stopped.
            biased;
            () = end.stopped() => return Err(Some(syncs.not_started(&key, &request.server).await)),
            starting = prepare_and_start => starting,
        };

        Ok((starting?, end))
    };

    let last = select! {
        // When both are ready, do not start a program for a command that has already disconnected.
        biased;
        // The command sends nothing before the program starts, so `next` finishing means it disconnected.
        _ = next(&mut command.incoming) => None,
        started = startup => match started {
            Ok((starting, end)) => {
                info!("running a program in {} on {}", request.sync, request.server);
                relay(starting, end, &request, &mut command, syncs).await
            }
            Err(error) => error.map(Answer::Failed),
        },
    };

    if let Some(last) = last {
        // Wait for the command to close the connection after reading the final message, or disconnect early.
        select! {
            () = async {
                let _ = command.outgoing.send(frame(last)).await;
                pending().await
            } => {}
            () = async { while next(&mut command.incoming).await.is_some() {} } => {}
        }
    }
}

/// How a running program session ended.
enum Ending {
    /// The helper sent its final message.
    Ended(Answer),
    ConnectionLost,
    CommandGone,
    SyncDeleted,
}

/// Relays messages between the command and the helper after the start request has been sent. Returns the
/// final message for the command, or `None` if the command disconnected.
async fn relay<S: AsyncRead + AsyncWrite>(
    starting: Starting,
    mut end: End,
    request: &ExecRequest,
    command: &mut Frames<S, ToProgram, Answer>,
    syncs: &Syncs,
) -> Option<Answer> {
    let Starting {
        helper: HelperConnection { link, ended, ssh },
        primary,
        turn,
    } = starting;
    let mut turn = Some(turn);
    let Link {
        outgoing,
        mut incoming,
        ..
    } = link;

    let from_command = async {
        while let Some(message) = next(&mut command.incoming).await {
            // This fails only when the connection has ended, which `to_command` notices.
            let _ = outgoing.send(frame(ToHelper::ToProgram(message))).await;
        }
    };

    let to_command = async {
        while let Some(received) = incoming.recv().await {
            // Once the helper replies, the program has either started or failed to start, so release the sync
            // turn.
            drop(turn.take());

            let message = match received.message {
                FromHelper::NotStarted(reason) => {
                    if matches!(
                        reason,
                        NotStarted::OtherDirectory | NotStarted::Directory(_)
                    ) {
                        // The helper did not find the directory the flush used, so the open primary
                        // connection may point to another machine or data root. Drop it so the next flush
                        // does not reuse it.
                        syncs.servers.disconnect(&request.server, &primary);
                    }
                    return Ending::Ended(Answer::Failed(not_started(reason, request)));
                }
                FromHelper::FromProgram(last @ FromProgram::Ended { .. }) => {
                    return Ending::Ended(Answer::FromProgram(last));
                }
                FromHelper::FromProgram(message) => message,
            };

            let answer = frame(Answer::FromProgram(message));
            if command.outgoing.send(answer).await.is_err() {
                return Ending::CommandGone;
            }
        }

        Ending::ConnectionLost
    };

    let ending = select! {
        () = from_command => Ending::CommandGone,
        ending = to_command => ending,
        () = end.deleted() => Ending::SyncDeleted,
    };

    let last = match ending {
        Ending::Ended(last) => return Some(last),
        Ending::ConnectionLost => {
            let reason = match ended.await {
                Ok(Err(error)) => error.to_string(),
                _ => "connection closed".to_owned(),
            };
            let cause = format!("lost the connection to {} ({reason})", request.server);
            return Some(Answer::Failed(outcome_unknown(&cause)));
        }
        Ending::CommandGone => None,
        Ending::SyncDeleted => Some(Answer::Failed(deleted(&request.sync))),
    };

    let end_program = async {
        let _ = outgoing.send(frame(ToHelper::End)).await;
        // Drain remaining output so the helper is not blocked writing while trying to end the program.
        while incoming.recv().await.is_some() {}
    };

    // If the server stops responding, the helper ends the program on its own.
    let _ = timeout(END_TIME_LIMIT, end_program).await;
    drop(ssh);

    last
}

fn not_started(reason: NotStarted, request: &ExecRequest) -> CliError {
    let server = &request.server;
    match reason {
        NotStarted::OtherDirectory => CliError::new(
            "server-changed",
            4,
            format!(
                "the directory for `{}` on {server} does not match the directory Yonder just \
                 flushed to",
                request.sync
            ),
            "Nothing has run. Run the command again to flush the sync to the current directory on \
             the server."
                .to_owned(),
        ),
        NotStarted::Directory(failure) => CliError::new(
            SERVER_FAILED,
            1,
            format!(
                "{server} could not open the directory of the sync. {}",
                failure.quoted()
            ),
            "Fix the problem on the server and run the command again.".to_owned(),
        ),
        NotStarted::Shell(failure) => CliError::new(
            "program-not-started",
            1,
            format!(
                "could not start the login shell on {server}. {}",
                failure.quoted()
            ),
            "Nothing has run. Check your account's login shell on the server, which `echo $SHELL` \
             prints."
                .to_owned(),
        ),
    }
}

fn deleted(sync: &SyncName) -> CliError {
    CliError::new(
        "sync-deleted",
        6,
        format!("Yonder ended the command because `{sync}` is being deleted on the server"),
        "The program may have run in full or in part.".to_owned(),
    )
}
