//! Flushing one sync to one server whenever something has changed.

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
        servers::{Caller, LOGIN_REFUSED, NOT_USED},
        syncs::{
            Syncs,
            flush::{INTERRUPTED, failure::EXECUTABLE_BIT_NOT_SET},
            scan::IGNORE_FILE_GONE,
        },
    },
    error::{CONFIG_MISSING, CliError},
    ipc::{flush::CopyChanges, sync::Watching},
    protocol::message::SyncKey,
    sync::name::SyncName,
};

/// The exit code of every error of a server that cannot be reached.
pub const UNAVAILABLE: u8 = 4;

/// The code of the error for a server that the user has removed from the configuration.
const NOT_CONFIGURED: &str = "server-not-found";

/// Runs until the task is aborted or the daemon has gone.
pub async fn keep_copying(syncs: Weak<Syncs>, key: SyncKey, server: ServerName) {
    let name = &key.name;
    let (turns, mut reached, interval) = {
        let Some(syncs) = syncs.upgrade() else { return };
        let turns = syncs.turns.of(&key.id);
        let interval = spread(syncs.check_interval, name, &server);
        (turns, syncs.servers.subscribe(&server), interval)
    };
    let copy = turns.copy(&server);
    let find_copied = || {
        let current = syncs.upgrade()?.servers.current(&server);
        let copied = copy.copied(current.as_ref());
        // The branch for the end sets this to 0, and only another flush changes that. The branch would otherwise
        // be ready again at once, and this loop would hold up the whole daemon.
        let current = current.filter(|_| copied > 0);
        Some((copied, current.map(|current| current.ended())))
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
        let at = due.unwrap_or_else(|| {
            let compared = copy.compared_at();
            compared.unwrap_or_else(Instant::now) + interval
        });
        select! {
            // The time comes first, because changes can come all the time. A command comes before the end of the
            // connection, because one from before that end is no reason to connect again.
            biased;
            () = sleep_until(at) => {}
            _ = changes.changed() => continue,
            () = copy.repaired.notified() => {
                schedule.retry_now();
                continue;
            }
            // Another connection can lead to a server that has less.
            _ = reached.changed(), if is_check || schedule.waits_for_server() => {
                schedule.retry_now();
                continue;
            }
            // Otherwise nothing would connect again before the next change or command.
            Some(_) = OptionFuture::from(ended), if is_check => {
                copy.forget_copied();
                // The server can need some seconds to release the data root.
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
            // A command has just copied everything, or there is a change now.
            continue;
        }
        if *watching.borrow_and_update() != Watching::On {
            // Without a watch, only a command copies. Everything counts as changed when it starts again.
            let is_on = watching.wait_for(|watching| *watching == Watching::On);
            is_on.await.expect("the sender outlives this");
            continue;
        }

        let Some(syncs) = syncs.upgrade() else { return };
        let started = Instant::now();
        reached.borrow_and_update();
        let watch_ended = CancellationToken::new();
        let watch_ends = async {
            let is_off = watching.wait_for(|watching| *watching != Watching::On);
            is_off.await.expect("the sender outlives this");
            watch_ended.cancel();
            pending::<Infallible>().await
        };
        let (mut flushed, sent, _) = select! {
            flushed = syncs.flush_copy(&key, &server, Caller::Watcher, &watch_ended) => flushed,
            never = watch_ends => match never {},
        };
        drop(syncs);
        // This counts however the flush ended.
        let mut history = copy.automatic.lock().unwrap();
        history.add_sent(sent.paths, sent.bytes);
        drop(history);
        let ending = match &flushed.error {
            None => Ending::UpToDate,
            Some(error) if error.code == INTERRUPTED => continue,
            Some(error)
                if error.exit_code == UNAVAILABLE
                    || [NOT_CONFIGURED, CONFIG_MISSING].contains(&&*error.code) =>
            {
                Ending::Unreachable
            }
            // The server has everything else.
            Some(error) if error.code == EXECUTABLE_BIT_NOT_SET => Ending::UpToDate,
            Some(_) => Ending::Failed,
        };
        let has_changed = |changes: &CopyChanges| {
            changes.copied.count + changes.changed.count + changes.removed.count > 0
        };
        if is_check && flushed.changes.as_ref().is_some_and(has_changed) {
            warn!("the regular check of {name} found changes for {server} that nobody reported");
        }
        if is_check && ending != Ending::UpToDate {
            // From now on, this is a change like any other.
            copy.forget_copied();
        }
        schedule.finish(started, count, ending);
        if let Some(until) = copy.postponed.lock().unwrap().until() {
            schedule.retry_by(until);
        }
        let is_worth_telling = |error: &CliError| error.code != NOT_USED;
        if flushed.error.as_ref().is_none_or(is_worth_telling) {
            let error = flushed.error.take();
            let error = error.map(|error| with_retry(error, name, &server));
            let mut history = copy.automatic.lock().unwrap();
            history.add_flush(error);
        }
    }
}

/// Adds up to a fifth to the interval between two checks, so that the syncs do not all check at the same
/// moment.
fn spread(interval: Duration, name: &SyncName, server: &ServerName) -> Duration {
    let mut hasher = DefaultHasher::new();
    (name.to_string(), server.to_string()).hash(&mut hasher);
    let share = (hasher.finish() % 1000) as f64 / 1000.0;
    interval.mul_f64(1.0 + share / 5.0)
}

/// Adds to the hint of an error what happens next.
fn with_retry(error: CliError, name: &SyncName, server: &ServerName) -> CliError {
    // Their hints say what has to happen first.
    if [LOGIN_REFUSED, IGNORE_FILE_GONE, EXECUTABLE_BIT_NOT_SET].contains(&&*error.code) {
        return error;
    }
    let retry = format!(
        "Yonder tries again by itself within {} minutes. `yonder flush {name} --server \
         {server}` does not wait for that.",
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
