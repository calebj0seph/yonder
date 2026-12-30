//! The text about watched syncs and automatic flushes.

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

/// Returns the cell that says whether a sync is watched.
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

/// Returns the cell about the last automatic flush.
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

/// Returns what stands in the way of a deletion, unless the reports warn about the server already.
pub fn deletion_error<'a>(on: &'a ServerReport, reports: &Reports) -> Option<&'a CliError> {
    let mut unavailable = reports.unavailable_servers.iter();
    let is_told = unavailable.any(|unavailable| unavailable.server == on.server);
    let error = on.deletion_error.as_ref();
    error.filter(|error| !(error.exit_code == UNAVAILABLE && is_told))
}

/// Whether Yonder goes on with a deletion only after the user has made the login work.
pub fn waits_for_login(on: &ServerReport, reports: &Reports) -> bool {
    let unavailable = reports.unavailable_servers.iter();
    let of_server = unavailable.filter(|unavailable| unavailable.server == on.server);
    let mut errors = of_server
        .map(|unavailable| &unavailable.error)
        .chain(&on.deletion_error);
    errors.any(|error| error.code == LOGIN_REFUSED)
}

/// Returns a warning for each sync that is not watched although it should be, for each last automatic flush
/// that failed, and for each deletion that something stands in the way of. The reports warn about a server
/// that cannot be reached already.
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
                let what = format!("{} is not deleted on {} yet", sync.name, on.server);
                warnings.push((what, error.clone()));
            }
        }
    }
    warnings
}

/// Returns the lines about what automatic flushes have sent, or nothing when there were none.
pub fn automatic_text(sync: &SyncReport) -> String {
    let mut text = String::new();
    for on in &sync.servers {
        let Some(flushes) = &on.automatic_flushes else {
            continue;
        };
        let last = last_flush_text(Some(flushes));
        text += &format!(
            "\n\nAutomatic flushes to {} since the watch started:\n  count  {} (last: {last})\n  sent   \
             {} files ({} of content after compression)",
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
                "\n  sent most often, so leave them out with `.yonderignore` if the server does not \
                 need them:\n  {}",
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
            "\n\nwarning: {server} has not confirmed the last changes, so files can still change there for \
             a while"
        )
    });
    warnings.collect()
}

/// Says after the creation of a sync how the files get to the servers. `is_watched` is what the command wants.
pub fn after_creation(Creation { sync, is_new, .. }: &Creation, is_watched: bool) -> String {
    let name = &sync.name;
    if sync.servers.iter().any(|on| on.state == State::Stopped) {
        return if is_watched {
            // Without `--no-watch`, the command does not say whether the user wants a watch.
            format!(
                "It is stopped, so nothing is copied. {}",
                how_to_start(name)
            )
        } else {
            let start = start_command(name, false);
            format!(
                "It is stopped, so nothing is copied. `{start}` starts it, and `yonder flush {name}` then \
                 copies what its servers do not have."
            )
        };
    }
    let copied = after_start(name, sync.watching.as_ref().unwrap_or(&Watching::Off));
    if *is_new {
        format!("Nothing has been sent yet. {copied}")
    } else {
        copied
    }
}

/// Says how the files of a sync that is started get to the servers.
pub fn after_start(name: &SyncName, watching: &Watching) -> String {
    match watching {
        Watching::On | Watching::Starting => format!(
            "Yonder now copies the files in the background, and then every change. `yonder flush {name}` \
             waits until the servers have everything."
        ),
        Watching::Off => format!(
            "Yonder does not watch this sync. `yonder flush {name}` copies what the servers do not have."
        ),
        Watching::Failed { error } => {
            let hint = error.hint.as_deref().unwrap_or_default();
            format!(
                "Yonder cannot watch this sync, so `yonder flush {name}` has to copy the changes.\n\n\
                 warning: {}\nhint: {hint}",
                error.message
            )
        }
    }
}
