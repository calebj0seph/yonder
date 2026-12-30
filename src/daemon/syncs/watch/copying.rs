//! Automatic flushes for one sync copy on one server.

use std::{
    convert::Infallible,
    future::pending,
    hash::{DefaultHasher, Hash, Hasher},
    sync::Weak,
    time::Duration,
};

use futures_util::future::OptionFuture;
use tokio::{
    select,
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use super::schedule::{Ending, LAST_RETRY, Schedule};
use crate::{
    config::ServerName,
    daemon::{
        registry::LocalKey,
        servers::{Caller, NOT_USED},
        syncs::{
            Syncs,
            flush::{INTERRUPTED, failure::EXECUTABLE_BIT_NOT_SET},
            scan::IGNORE_FILE_GONE,
        },
    },
    error::{CONFIG_MISSING, CliError, SERVER_NOT_FOUND, UNAVAILABLE},
    ipc::{flush::CopyChanges, sync::Watching},
    sync::name::SyncName,
    transport::error::LOGIN_REFUSED,
};

/// Automatically flushes `key` to `server` until this task is aborted or the daemon shuts down.
pub async fn keep_copying(syncs: Weak<Syncs>, key: LocalKey, server: ServerName) {
    let name = &key.name;
    let (turns, mut reached, interval) = {
        let Some(syncs) = syncs.upgrade() else { return };
        let turns = syncs.turns.of(&key.id);
        let interval = spread(syncs.check_interval, name, &server);
        (turns, syncs.servers.subscribe(&server), interval)
    };

    let copy = turns.copy(&server);
    let find_copied = || {
        let connection = syncs.upgrade()?.servers.current(&server);
        let copied = copy.copied(connection.as_ref());

        // When a connection ends, `servers.current` still holds the closed connection whose `ended()` future
        // is already ready, while the `ended` branch below resets `copied` to 0. Filtering on `copied > 0`
        // keeps that branch from firing repeatedly in a tight loop until another flush succeeds.
        let connection = connection.filter(|_| copied > 0);
        Some((copied, connection.map(|connection| connection.ended())))
    };

    let mut changes = turns.changes.subscribe();
    let mut watching = turns.watching.subscribe();
    let mut schedule = Schedule::default();
    loop {
        let count = *changes.borrow_and_update();
        let Some((copied, ended)) = find_copied() else {
            return;
        };

        let due = schedule.due(count, copied);
        let is_check = due.is_none();
        let flush_at = due.unwrap_or_else(|| {
            let compared_at = copy.compared_at().unwrap_or_else(Instant::now);
            compared_at + interval
        });

        select! {
            // Check the timer first so continuous local changes cannot starve a due flush. Check `reached`
            // before `ended` so a command notification from before the disconnect is consumed first rather
            // than triggering an immediate reconnect afterwards.
            biased;
            () = sleep_until(flush_at) => {}
            _ = changes.changed() => continue,
            () = copy.repaired.notified() => {
                schedule.retry_now();
                continue;
            }

            // Even when we were up to date, a command may have opened a new connection to a server that is
            // not up to date.
            _ = reached.changed(), if is_check || schedule.waits_for_server() => {
                schedule.retry_now();
                continue;
            }

            // Forget the copied state when the connection drops so we reconnect on schedule instead of
            // waiting until the next local change or command.
            Some(_) = OptionFuture::from(ended), if is_check => {
                copy.forget_copied();
                // The server can take a few seconds to release the data root.
                schedule.finish(Instant::now(), count, Ending::Lost);
                continue;
            }
        }

        copy.commands.none().await;
        let count = *changes.borrow();
        let Some((copied, _)) = find_copied() else {
            return;
        };
        if is_check != (count <= copied) {
            // Either a command already copied everything, or a new change arrived while we waited.
            continue;
        }

        if *watching.borrow_and_update() != Watching::On {
            // While watching is not active, only commands copy. When the watch restarts, it bumps the change
            // count so we scan again.
            watching
                .wait_for(|watching| *watching == Watching::On)
                .await
                .expect("the sender outlives this");
            continue;
        }

        let Some(syncs) = syncs.upgrade() else { return };

        let started = Instant::now();
        reached.borrow_and_update();

        let watch_ended = CancellationToken::new();
        let watch_ends = async {
            watching
                .wait_for(|watching| *watching != Watching::On)
                .await
                .expect("the sender outlives this");
            watch_ended.cancel();
            pending::<Infallible>().await
        };

        let (mut flushed, sent, _) = select! {
            flushed = syncs.flush_copy(&key, &server, Caller::Watcher, &watch_ended) => flushed,
            never = watch_ends => match never {},
        };
        drop(syncs);

        // Record sent files and bytes even if the flush failed or was interrupted.
        let mut history = copy.automatic.lock().unwrap();
        history.add_sent(sent.paths, sent.bytes);
        drop(history);

        let ending = match &flushed.error {
            None => Ending::UpToDate,
            Some(error) if error.code == INTERRUPTED => continue,
            Some(error)
                if error.exit_code == UNAVAILABLE
                    || [SERVER_NOT_FOUND, CONFIG_MISSING].contains(&&*error.code) =>
            {
                Ending::Unreachable
            }
            // Every other change reached the server, so do not retry on a failure schedule.
            Some(error) if error.code == EXECUTABLE_BIT_NOT_SET => Ending::UpToDate,
            Some(_) => Ending::Failed,
        };

        let has_changed = |changes: &CopyChanges| {
            changes.copied.count + changes.changed.count + changes.removed.count > 0
        };
        if is_check && flushed.changes.as_ref().is_some_and(has_changed) {
            warn!("periodic check of {name} found unreported changes for {server}");
        }

        if is_check && ending != Ending::UpToDate {
            // Clear the copied count so the failure schedule applies instead of waiting another full check
            // interval.
            copy.forget_copied();
        }

        schedule.finish(started, count, ending);
        if let Some(until) = copy.postponed.lock().unwrap().until() {
            schedule.retry_by(until);
        }

        let is_worth_telling = |error: &CliError| error.code != NOT_USED;
        if flushed.error.as_ref().is_none_or(is_worth_telling) {
            let error = flushed
                .error
                .take()
                .map(|error| with_retry(error, name, &server));
            let mut history = copy.automatic.lock().unwrap();
            history.add_flush(error);
        }
    }
}

/// Adds up to a fifth of `interval` as deterministic jitter per sync and server so periodic checks do not
/// all run at once.
fn spread(interval: Duration, name: &SyncName, server: &ServerName) -> Duration {
    let mut hasher = DefaultHasher::new();
    (name.to_string(), server.to_string()).hash(&mut hasher);
    let share = (hasher.finish() % 1000) as f64 / 1000.0;
    interval.mul_f64(1.0 + share / 5.0)
}

/// Appends retry guidance to `error`'s hint unless the error already requires user action first.
fn with_retry(error: CliError, name: &SyncName, server: &ServerName) -> CliError {
    // These errors already have hints explaining what the user must do first.
    if [LOGIN_REFUSED, IGNORE_FILE_GONE, EXECUTABLE_BIT_NOT_SET].contains(&&*error.code) {
        return error;
    }

    let retry = format!(
        "Yonder retries within {} minutes, or you can run `yonder flush {name} --server {server}` \
         to retry immediately.",
        LAST_RETRY.as_secs() / 60
    );

    CliError {
        hint: Some(match error.hint {
            Some(hint) => format!("{hint} {retry}"),
            None => retry,
        }),
        ..error
    }
}
