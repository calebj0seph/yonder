//! Formatting for watched sync state, automatic flushes and related warnings.

use crate::{
    advice::{how_to_start, start_command},
    cli::paths::shorten,
    config::ServerName,
    daemon::LOGIN_REFUSED,
    error::{CliError, UNAVAILABLE},
    ipc::sync::{AutomaticFlushes, Creation, Reports, ServerReport, State, SyncReport, Watching},
    sync::name::SyncName,
    transport::escape_controls,
};

use super::status::size_text;

#[cfg(test)]
mod tests;

/// Formats the `WATCHED` column value for a sync.
pub fn watched_text(watching: Option<&Watching>) -> String {
    let text = match watching {
        None => "-",
        Some(Watching::On) => "yes",
        Some(Watching::Starting) => "starting",
        Some(Watching::Off) => "no",
        Some(Watching::Failed { .. }) => "failed",
    };
    text.to_owned()
}

/// Formats the `LAST AUTOMATIC FLUSH` column value for a server copy.
pub fn last_flush_text(flushes: Option<&AutomaticFlushes>) -> String {
    let last = flushes.and_then(|flushes| Some((flushes.last_seconds_ago?, &flushes.error)));
    match last {
        None => "-".to_owned(),
        Some((seconds, None)) => age_text(seconds),
        Some((seconds, Some(_))) => format!("failed {}", age_text(seconds)),
    }
}

fn age_text(seconds: u64) -> String {
    match seconds {
        0..60 => format!("{seconds} s ago"),
        60..3600 => format!("{} min ago", seconds / 60),
        3600..86400 => format!("{} h ago", seconds / 3600),
        86400..172_800 => "1 day ago".to_owned(),
        _ => format!("{} days ago", seconds / 86400),
    }
}

/// Returns `on`'s deletion error, skipping connectivity errors (`UNAVAILABLE`) when `reports` already
/// warns that the server is unavailable.
pub fn deletion_error<'a>(on: &'a ServerReport, reports: &Reports) -> Option<&'a CliError> {
    let mut unavailable = reports.unavailable_servers.iter();
    let is_told = unavailable.any(|unavailable| unavailable.server == on.server);

    let error = on.deletion_error.as_ref();
    error.filter(|error| !(error.exit_code == UNAVAILABLE && is_told))
}

/// Returns whether `on` has a refused SSH login error in `reports` or in its `deletion_error`, so Yonder
/// will not retry until the login works.
pub fn waits_for_login(on: &ServerReport, reports: &Reports) -> bool {
    let unavailable = reports.unavailable_servers.iter();
    let of_server = unavailable.filter(|unavailable| unavailable.server == on.server);
    let mut errors = of_server
        .map(|unavailable| &unavailable.error)
        .chain(&on.deletion_error);
    errors.any(|error| error.code == LOGIN_REFUSED)
}

/// Collects `(subject, error)` warnings for failed watches, failed last automatic flushes and blocked
/// deletions, skipping connectivity errors (`UNAVAILABLE`) for servers already in `unavailable_servers`.
pub fn warnings(reports: &Reports) -> Vec<(String, CliError)> {
    let unavailable: Vec<_> = reports
        .unavailable_servers
        .iter()
        .map(|unavailable| &unavailable.server)
        .collect();

    let mut warnings = Vec::new();
    for sync in &reports.syncs {
        if let Some(Watching::Failed { error }) = &sync.watching {
            warnings.push((format!("{} is not watched", sync.name), error.clone()));
        }

        for on in &sync.servers {
            let error = on.automatic_flushes.as_ref();
            if let Some(error) = error.and_then(|flushes| flushes.error.as_ref())
                && !(error.exit_code == UNAVAILABLE && unavailable.contains(&&on.server))
            {
                let what = format!(
                    "the last automatic flush of {} to {} failed",
                    sync.name, on.server
                );
                warnings.push((what, error.clone()));
            }

            if let Some(error) = deletion_error(on, reports) {
                let what = format!("{} has not been deleted on {} yet", sync.name, on.server);
                warnings.push((what, error.clone()));
            }
        }
    }

    warnings
}

/// Formats automatic flush statistics for each server that has them, or returns an empty string.
pub fn automatic_text(sync: &SyncReport) -> String {
    let mut text = String::new();
    for on in &sync.servers {
        let Some(flushes) = &on.automatic_flushes else {
            continue;
        };

        let last = last_flush_text(Some(flushes));
        text += &format!(
            "\n\nAutomatic flushes to {} since watching started:\n  count  {} (last: {last})\n  sent   \
             {} files ({} after compression)",
            on.server,
            flushes.flush_count,
            flushes.sent_files,
            size_text(flushes.sent_bytes),
        );

        if !flushes.most_sent.is_empty() {
            let lines = shorten(&flushes.most_sent, |sent| {
                format!(
                    "  at least {} times  {}",
                    sent.count,
                    escape_controls(&sent.path)
                )
            });
            text += &format!(
                "\n  sent most often (exclude them in `.yonderignore` if the server does not \
                 need them):\n  {}",
                lines.join("\n  ")
            );
        }
    }

    text
}

/// Returns the warnings about servers that have not confirmed the last changes.
pub fn unfinished_text(servers: &[ServerName]) -> String {
    let warnings = servers.iter().map(|server| {
        format!(
            "\n\nwarning: {server} has not confirmed the last changes yet, so files on that server may \
             still change for a while"
        )
    });
    warnings.collect()
}

/// Formats the guidance shown after `yonder sync create`, given whether the command requested watching
/// (`is_watched`).
pub fn after_creation(Creation { sync, is_new, .. }: &Creation, is_watched: bool) -> String {
    let name = &sync.name;
    if sync.servers.iter().any(|on| on.state == State::Stopped) {
        return if is_watched {
            // The command had no `--no-watch`, but the sync may have been stopped while it was not watched,
            // so we name both ways to start it.
            format!(
                "This sync is stopped, so nothing is being copied. {}",
                how_to_start(name)
            )
        } else {
            let start = start_command(name, false);
            format!(
                "This sync is stopped, so nothing is being copied. Run `{start}` to start it, then \
                 `yonder flush {name}` to copy missing changes to its servers."
            )
        };
    }

    let copied = after_start(name, sync.watching.as_ref().unwrap_or(&Watching::Off));

    if *is_new {
        format!("No files have been sent yet. {copied}")
    } else {
        copied
    }
}

/// Formats the guidance shown for a started sync explaining how changes reach its servers.
pub fn after_start(name: &SyncName, watching: &Watching) -> String {
    match watching {
        Watching::On | Watching::Starting => format!(
            "Yonder is copying the files in the background and will copy future changes automatically. \
             Run `yonder flush {name}` to wait until the servers have everything."
        ),
        Watching::Off => format!(
            "Yonder is not watching this sync. Run `yonder flush {name}` to copy changes to the servers."
        ),
        Watching::Failed { error } => {
            let hint = error.hint.as_deref().unwrap_or_default();
            format!(
                "Yonder cannot watch this sync, so run `yonder flush {name}` to copy changes.\n\n\
                 warning: {}\nhint: {hint}",
                error.message
            )
        }
    }
}
