//! `yonder exec` in the daemon, which passes messages on between the command and the helper on a server.

use std::{
    collections::BTreeMap,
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
    error::CliError,
    ipc::exec::{Answer, ExecRequest, Frames, next, outcome_unknown},
    protocol::{
        exec::{FromHelper, FromProgram, NotStarted, ToHelper, ToProgram, frame},
        message::Failure,
    },
    sync::{id::Id, name::SyncName},
    transport::{escape_controls, helper::HelperConnection, link::Link},
};

#[cfg(test)]
mod tests;

/// The longest wait for a helper to end a program. The helper takes a little more than 5 seconds when the
/// program ignores `SIGTERM`.
const END_TIME_LIMIT: Duration = Duration::from_secs(10);

/// The flushes that wait for their turn, and the commands that run a program on a server or are about to.
#[derive(Default)]
pub struct Commands {
    /// By the ID of the sync. A message tells the flushes and the commands that have not started their program
    /// yet to give up, and dropping the sender ends all of them.
    ends: Mutex<BTreeMap<Id, watch::Sender<()>>>,
}

/// Tells a command or a flush about the end of its sync.
pub struct End(watch::Receiver<()>);

impl End {
    /// Whether the sync was stopped or deleted since this was added, even if it is started again.
    pub fn is_stopped(&self) -> bool {
        self.0.has_changed().unwrap_or(true)
    }

    /// Waits until the sync is stopped or deleted.
    async fn stopped(&mut self) {
        let _ = self.0.changed().await;
    }

    /// Waits until the sync is deleted. A program goes on when its sync is stopped.
    async fn deleted(&mut self) {
        while self.0.changed().await.is_ok() {}
    }
}

impl Commands {
    pub fn add(&self, sync: &Id) -> End {
        let mut ends = self.ends.lock().unwrap();
        End(ends.entry(sync.clone()).or_default().subscribe())
    }

    /// Tells the flushes of a sync that wait, and the commands that have not started their program yet, to give
    /// up. Only the holder of the sync's [`LoneTurn`](super::syncs::turns::LoneTurn) may call this, because a
    /// request to start a program could be on its way otherwise.
    pub fn stop(&self, sync: &Id) {
        if let Some(sender) = self.ends.lock().unwrap().get(sync) {
            sender.send_replace(());
        }
    }

    /// Tells the programs of a sync to end, and does not wait for them.
    pub fn end(&self, sync: &Id) {
        self.ends.lock().unwrap().remove(sync);
    }
}

/// Flushes the sync, runs the program, and returns when it has ended or the command has gone.
pub async fn run<S: AsyncRead + AsyncWrite>(
    request: ExecRequest,
    mut command: Frames<S, ToProgram, Answer>,
    syncs: &Arc<Syncs>,
) {
    // Fails without an error when the command has gone.
    let started = async {
        let (key, mut end) = syncs.add_exec(&request).await.map_err(Some)?;
        let start = async {
            let prepared = syncs.prepare_exec(&key, &request.server).await;
            let mut prepared = prepared.map_err(Some)?;
            // If this fails, the next one does too.
            if let Some(warning) = prepared.warning.take() {
                let _ = command.outgoing.send(frame(Answer::Warning(warning))).await;
            }
            // The command has to know this before the request leaves.
            let sent = command.outgoing.send(frame(Answer::Starting)).await;
            sent.map_err(|_| None)?;
            let started = syncs.start_program(&request, &key, prepared).await;
            started.map_err(Some)
        };
        let started = select! {
            // When both are ready, a program must not start for a sync that was stopped.
            biased;
            () = end.stopped() => return Err(Some(syncs.not_started(&key, &request.server).await)),
            started = start => started,
        };
        Ok((started?, end))
    };
    let last = select! {
        // When both are ready, a program must not start for a command that has gone.
        biased;
        // The command sends nothing before the program has started, so it has gone.
        _ = next(&mut command.incoming) => None,
        started = started => match started {
            Ok((starting, end)) => {
                info!("running a program in {} on {}", request.sync, request.server);
                relay(starting, end, &request, &mut command, syncs).await
            }
            Err(error) => error.map(Answer::Failed),
        },
    };
    if let Some(last) = last {
        // The command closes the connection when it has the message, or goes away without reading it.
        select! {
            () = async {
                let _ = command.outgoing.send(frame(last)).await;
                pending().await
            } => {}
            () = async { while next(&mut command.incoming).await.is_some() {} } => {}
        }
    }
}

/// How a program came to its end.
enum Ending {
    /// With the last message of the helper.
    Ended(Answer),
    ConnectionLost,
    CommandGone,
    SyncDeleted,
}

/// Passes messages on after the request to start the program. Returns the last message for the command, or
/// `None` when it has gone.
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
            // The helper has started the program or has not.
            drop(turn.take());
            let message = match received.message {
                FromHelper::NotStarted(reason) => {
                    if matches!(
                        reason,
                        NotStarted::OtherDirectory | NotStarted::Directory(_)
                    ) {
                        // The helper did not find what the flush did, so the open connection may lead to
                        // another machine or data root. The next flush would otherwise use it.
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
                _ => "it was closed".to_owned(),
            };
            let cause = format!("lost the connection to {} ({reason})", request.server);
            return Some(Answer::Failed(outcome_unknown(&cause)));
        }
        Ending::CommandGone => None,
        Ending::SyncDeleted => Some(Answer::Failed(deleted(&request.sync))),
    };
    let ended = async {
        let _ = outgoing.send(frame(ToHelper::End)).await;
        // The program could not end while the helper waits for space to send its output.
        while incoming.recv().await.is_some() {}
    };
    // If the server does not answer any more, the helper ends the program by itself.
    let _ = timeout(END_TIME_LIMIT, ended).await;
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
                "the directory of `{}` on {server} is not the one to which the command flushed the sync",
                request.sync
            ),
            "Nothing has run. Run the command again to flush the sync to the new one. Someone can have \
             replaced the directory, or the name of the server leads to another machine now."
                .to_owned(),
        ),
        NotStarted::Directory(failure) => CliError::new(
            SERVER_FAILED,
            1,
            format!(
                "{server} could not open the directory of the sync. {}",
                failure.quoted()
            ),
            "Correct the cause on the server, and run the command again.".to_owned(),
        ),
        NotStarted::ProgramForbidden(failure) => program_not_started(
            request,
            &failure,
            "The file is probably not executable. Run `chmod +x` on it here, or on Windows \
             `git update-index --chmod=+x` after `git add`. Then run the command again.",
        ),
        NotStarted::InterpreterMissing(failure) => program_not_started(
            request,
            &failure,
            "The file is there, but the server does not have the interpreter that its first line names. The \
             file probably has Windows line endings, which become part of that name. Save it with LF line \
             endings, and run the command again.",
        ),
        NotStarted::Program(failure) => program_not_started(
            request,
            &failure,
            "The program has to be in the PATH that SSH commands get, or be a path from the directory of \
             the sync, such as `./build.sh`. Startup files can add more to the PATH of a login shell, for \
             example with `-- bash -lc 'cargo test'`.",
        ),
    }
}

fn program_not_started(request: &ExecRequest, failure: &Failure, hint: &str) -> CliError {
    let program = request
        .command
        .first()
        .map(|word| String::from_utf8_lossy(word));
    let program = escape_controls(&program.unwrap_or_default());
    let message = format!(
        "could not start `{program}` on {}. {}",
        request.server,
        failure.quoted()
    );
    CliError::new("program-not-started", 1, message, hint.to_owned())
}

fn deleted(sync: &SyncName) -> CliError {
    CliError::new(
        "sync-deleted",
        6,
        format!("Yonder has ended the command, because it deletes `{sync}` on its servers"),
        "The program may have run, as a whole or in part.".to_owned(),
    )
}
