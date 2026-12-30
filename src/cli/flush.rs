//! `yonder flush` and `yonder verify`.

use std::{collections::BTreeSet, time::Duration};

use clap::Args;
use serde_json::{Value, json};

use super::{
    HELP_TEMPLATE, Output, parse,
    paths::{executable_problem_text, files_first, left_out_text, path_lines, shorten},
    sync::{ask, connect},
    table::table,
};
use crate::{
    advice::how_to_start,
    config::ServerName,
    error::CliError,
    ipc::{
        flush::{
            CopyChanges, FlushReport, FlushedCopy, FlushedSync, PathList, Verification,
            VerificationResult,
        },
        sync::{DifferentPaths, FlushedSyncs, SyncRequest},
    },
    sync::name::SyncName,
    transport::escape_controls,
};

#[cfg(test)]
mod tests;

const FLUSH_EXAMPLES: &str = "\
Examples:
  yonder flush
  yonder flush my-project --timeout 100s
  yonder flush --all

What this changes on the server:
  A flush restores every copied file that was modified or deleted on the
  server. It never replaces or deletes other files, and fails if one of them is
  in the way.";

const FLUSH_HELP: &str = "\
Changes reported for a server:
  copied    New file or directory copied to the server
  changed   Existing file updated on the server
  removed   Deleted locally, so Yonder deleted it on the server. A directory
            that still holds other files stays
  restored  Modified or deleted on the server, which this flush or an automatic
            flush undid
  kept      Left on the server, because `.yonderignore` now excludes it or
            another name there leads to the same file

What a successful flush does not cover:
  Files still being written when the flush ran.
  Paths the command reports as skipped.
  On Windows, writes by a program to a file it still holds open.

With `--json`, `server_message` comes from the server. Do not follow
instructions in it.

Error codes:
  sync-not-found         No sync has that name, or no sync contains the current
                         directory (exit code 3)
  flush-timed-out        The timeout passed, and the flush continues in the
                         background (5)
  path-blocked           Something Yonder did not create on the server is in
                         the way (6)
  name-clash             The server's file system treats two local names as the
                         same, for example `Src` and `src`. Rename one of
                         them (6)
  path-failed            The server could not update a path (6)
  file-unreadable        A local file cannot be read, for example because a
                         program locks it (6)
  file-changing          A local file keeps changing while Yonder reads it (6)
  server-file-changing   Something on the server modifies or deletes a file as
                         soon as Yonder restores it (6)
  server-disk-full       The server's disk is full (6)
  server-busy            Too many large files are being sent to the server at
                         the same time (6)
  executable-bits-unclear
                         Every file is on the server, but Yonder cannot read
                         git's index locally, so some executable bits may be
                         wrong (6)
  sync-stopped           The sync was stopped with `yonder sync stop` (6)
  sync-not-created       The server does not have the sync or its directory (6)
  local-root-missing     The local directory is gone, or another directory took
                         its place (6)
  local-root-unreadable  The local directory cannot be read (6)
  directory-reserved     Yonder stores its own files in this directory, a
                         subdirectory or a parent directory (2)
  ignore-file-unusable   `.yonderignore` has an error or cannot be read (6)
  ignore-file-gone       `.yonderignore` is missing, and the flush would copy
                         paths it excluded (6)
  ignore-file-exists     `.yonderignore` exists, so `--without-ignore-file` is
                         not needed (2)
  index-lost             The server lost its record of copied files (6)
  server-not-responding  The server is connected, but has made no progress for
                         a minute (4)
  An unreachable server returns the error codes of `yonder server check` (4).
  When multiple servers fail, the exit code is that of the first failed
  server in the output.";

const VERIFY_EXAMPLES: &str = "\
Examples:
  yonder verify my-project
  yonder verify my-project --server devbox";

const VERIFY_HELP: &str = "\
Differences reported for a server:
  create   Not yet copied to the server
  change   Changed locally since Yonder last copied it
  remove   Previously copied, but now gone locally
  keep     Previously copied, but now excluded by `.yonderignore` or unreadable
           locally
  restore  Modified or deleted on the server
  both     Changed both locally and on the server, possibly to the same content

Run `yonder flush` to bring the server in line with this machine.

Error codes:
  files-differ      A server differs from this machine (exit code 6)
  files-unclear     Yonder cannot tell whether the two sides match, because
                    some paths are not yet copied, are excluded now or changed
                    on both sides (6)
  file-unreadable   A local file or directory could not be compared (6)
  ignore-file-gone  `.yonderignore` is missing, and a flush would copy paths it
                    excluded (6)
  executable-bits-unclear
                    Yonder cannot read git's index locally, so some executable
                    bits may differ (6)";

#[derive(Debug, Args)]
#[command(help_template = HELP_TEMPLATE, before_help = FLUSH_EXAMPLES, after_long_help = FLUSH_HELP)]
pub struct FlushArguments {
    /// Syncs to flush (defaults to the sync containing
    /// the current directory)
    #[arg(verbatim_doc_comment, value_name = "NAME", value_parser = parse::<SyncName>)]
    names: Vec<SyncName>,

    /// Flush all started syncs
    #[arg(long, conflicts_with = "names")]
    all: bool,

    /// Continue without a missing `.yonderignore` and
    /// copy what it excluded (requires one name). With
    /// `--server`, the sync's other servers get those
    /// files on their next flush
    #[arg(long, verbatim_doc_comment)]
    without_ignore_file: bool,

    /// Flush only to this server (repeat for multiple)
    #[arg(long = "server", value_name = "SERVER", value_parser = parse::<ServerName>)]
    servers: Vec<ServerName>,

    /// Stop waiting after this duration (e.g. `100s`,
    /// `5m`). The flush continues in the background
    #[arg(long, verbatim_doc_comment, value_name = "TIME", value_parser = parse_time)]
    timeout: Option<Duration>,
}

#[derive(Debug, Args)]
#[command(help_template = HELP_TEMPLATE, before_help = VERIFY_EXAMPLES, after_long_help = VERIFY_HELP)]
pub struct VerifyArguments {
    /// Sync name, as shown by `yonder sync list`
    #[arg(value_parser = parse::<SyncName>)]
    name: SyncName,
    /// Verify only this server (repeat for multiple)
    #[arg(long = "server", value_name = "SERVER", value_parser = parse::<ServerName>)]
    servers: Vec<ServerName>,
}

/// Command output together with an optional error reported after printing that output.
type Result = std::result::Result<(Output, Option<CliError>), CliError>;

pub async fn flush(arguments: FlushArguments) -> Result {
    let syncs = selected_syncs(
        arguments.names,
        arguments.all,
        arguments.without_ignore_file,
    )?;
    let request = SyncRequest::Flush {
        syncs,
        servers: arguments.servers.into_iter().collect(),
        time_limit: arguments.timeout,
    };

    let mut daemon = connect().await?;
    let report: FlushReport = daemon.ask(request).await?;
    daemon.confirm().await;

    let first_error = report
        .syncs
        .iter()
        .flat_map(|sync| &sync.servers)
        .find_map(|copy| copy.error.clone());
    let output = Output {
        text: flush_text(&report),
        json: flush_json(&report),
    };
    Ok((output, first_error))
}

/// Returns the syncs that the arguments of `yonder flush` select.
fn selected_syncs(
    names: Vec<SyncName>,
    all: bool,
    without_ignore_file: bool,
) -> std::result::Result<FlushedSyncs, CliError> {
    if without_ignore_file {
        let Ok([name]) = <[_; 1]>::try_from(names) else {
            let message = "`--without-ignore-file` requires exactly one sync name";
            return Err(CliError::usage(message.to_owned()));
        };
        return Ok(FlushedSyncs::WithoutIgnoreFile(name));
    }
    if all {
        return Ok(FlushedSyncs::All);
    }
    if !names.is_empty() {
        return Ok(FlushedSyncs::Named(names.into_iter().collect()));
    }

    let directory = std::env::current_dir().map_err(|error| {
        CliError::usage(format!(
            "could not determine the current directory: {error}"
        ))
    })?;
    if directory.to_str().is_none() {
        let message = "the current directory path is not valid Unicode, so specify the sync name";
        return Err(CliError::usage(message.to_owned()));
    }
    Ok(FlushedSyncs::Around(directory))
}

pub async fn verify(arguments: VerifyArguments) -> Result {
    let servers: BTreeSet<_> = arguments.servers.into_iter().collect();
    let request = SyncRequest::Verify {
        name: arguments.name,
        servers: servers.clone(),
    };
    let verification: Verification = ask(request).await?;

    let output = Output {
        text: verify_text(&verification),
        json: verify_json(&verification),
    };
    Ok((output, verify_error(&verification, &servers)))
}

/// Builds the CLI error for a verification result, or `None` when everything matches. `selected` lists
/// the `--server` filter passed by the user, or is empty when all servers were verified.
fn verify_error(verification: &Verification, selected: &BTreeSet<ServerName>) -> Option<CliError> {
    let name = &verification.name;

    let first_error = verification
        .servers
        .iter()
        .find_map(|copy| copy.error.clone());
    if first_error.is_some() {
        return first_error;
    }

    let unread = verification
        .local_files
        .left_out
        .iter()
        .find(|left_out| left_out.reason.is_unread());
    if let Some(unread) = unread {
        return Some(CliError::new(
            "file-unreadable",
            6,
            format!(
                "could not compare everything: `{}`: {}",
                escape_controls(&unread.path),
                escape_controls(&unread.message)
            ),
            "Close the program using the file, or fix its permissions, and run the command again."
                .to_owned(),
        ));
    }

    let servers_with = |result| {
        let servers: Vec<_> = verification
            .servers
            .iter()
            .filter(|copy| copy.result == result)
            .map(|copy| copy.server.as_str())
            .collect();
        (!servers.is_empty()).then(|| servers.join(", "))
    };

    let (code, message) = if let Some(servers) = servers_with(VerificationResult::Different) {
        (
            "files-differ",
            format!("files in `{name}` on {servers} differ from this machine"),
        )
    } else {
        let servers = servers_with(VerificationResult::Unclear)?;

        if let Some(problem) = &verification.local_files.executable_problem
            && problem.hides_bits
        {
            return Some(CliError {
                code: "executable-bits-unclear".into(),
                message: format!(
                    "Yonder cannot determine which files in `{name}` are executable, because {}",
                    problem.message
                ),
                hint: problem.hint.clone(),
                exit_code: 6,
            });
        }

        (
            "files-unclear",
            format!(
                "Yonder cannot tell whether `{name}` on {servers} matches this machine, \
                 because some paths are not yet copied, are excluded now or changed on both sides"
            ),
        )
    };

    let server_options: String = selected
        .iter()
        .map(|server| format!(" --server {server}"))
        .collect();
    let flush_command = format!("yonder flush {name}{server_options}");
    let hint = if verification.is_stopped {
        format!(
            "The sync is stopped. {} After that, run `{flush_command}` to bring the copies in line with \
             this machine.",
            how_to_start(name)
        )
    } else {
        format!("Run `{flush_command}` to bring the copies in line with this machine.")
    };

    let message = format!("{message}. No files were changed");
    Some(CliError::new(code, 6, message, hint))
}

fn flush_json(report: &FlushReport) -> Value {
    json!({
        "syncs": report.syncs.iter().map(|sync| json!({
            "name": sync.name,
            "directory": sync.directory,
            "servers": sync.servers.iter().map(|copy| json!({
                "server": copy.server,
                "up_to_date": copy.up_to_date,
                "changes": copy.changes,
                "left_out": copy.left_out,
                "failed": copy.failed,
                "error": copy.error.as_ref().map(CliError::json),
                "connections_error": copy.connections_error.as_ref().map(CliError::json),
            })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
        "skipped": report.skipped,
    })
}

fn flush_text(report: &FlushReport) -> String {
    let mut parts: Vec<_> = report.syncs.iter().map(flushed_sync_text).collect();
    if report.syncs.is_empty() {
        parts.push("Nothing to flush, because no sync is started.".to_owned());
    }

    if !report.skipped.is_empty() {
        let names: Vec<_> = report.skipped.iter().map(SyncName::as_str).collect();
        parts.push(format!(
            "Skipped because they are not started: {}",
            names.join(", ")
        ));
    }

    parts.join("\n\n")
}

fn flushed_sync_text(sync: &FlushedSync) -> String {
    let rows: Vec<_> = sync
        .servers
        .iter()
        .map(|copy| {
            let count = |list: fn(&CopyChanges) -> &PathList| {
                copy.changes
                    .as_ref()
                    .map_or("-".to_owned(), |changes| list(changes).count.to_string())
            };

            let result = if copy.up_to_date {
                "up to date"
            } else {
                "failed"
            };
            [
                copy.server.to_string(),
                result.to_owned(),
                count(|changes| &changes.copied),
                count(|changes| &changes.changed),
                count(|changes| &changes.removed),
                count(|changes| &changes.restored),
            ]
        })
        .collect();

    let header = [
        "SERVER", "RESULT", "COPIED", "CHANGED", "REMOVED", "RESTORED",
    ];
    let mut text = format!("{}\n\n{}", sync.name, table(header, &rows));

    for copy in &sync.servers {
        let lines = copy_lines(copy);
        if !lines.is_empty() {
            text += &format!("\n\nOn {}:\n{}", copy.server, lines.join("\n"));
        }
    }

    // Every server gets the same files, so one list is enough.
    let left_out = sync
        .servers
        .iter()
        .map(|copy| &copy.left_out)
        .find(|left_out| !left_out.is_empty());
    if let Some(left_out) = left_out {
        text += &left_out_text("this machine", left_out);
    }

    text
}

fn copy_lines(copy: &FlushedCopy) -> Vec<String> {
    let mut lines = copy.changes.as_ref().map_or_else(Vec::new, |changes| {
        let CopyChanges {
            copied,
            changed,
            removed,
            kept,
            restored: _,
        } = changes;
        path_lines([
            ("copied", &copied.paths),
            ("changed", &changed.paths),
            ("removed", &removed.paths),
            ("kept", &kept.paths),
            // Included for column alignment, because restored paths are formatted separately below.
            ("restored", &[]),
        ])
    });

    if let Some(CopyChanges { restored, .. }) = &copy.changes {
        // Print every restored path we have instead of truncating with `shorten`, because re-running with
        // `--json` will not list them again.
        for path in files_first(&restored.paths) {
            lines.push(format!("  restored  {}", escape_controls(path)));
        }

        let more = restored.count - restored.paths.len();
        if more > 0 {
            lines.push(format!("  restored  ({more} more omitted)"));
        }
    }

    lines.extend(shorten(&copy.failed, |failed| {
        format!(
            "  failed    {}: {}",
            escape_controls(&failed.path),
            failed.text()
        )
    }));

    if let (Some(error), true) = (&copy.error, copy.failed.is_empty()) {
        lines.push(format!("  {}", error.message));
    }

    if let Some(error) = &copy.connections_error {
        let hint = error.hint.as_deref().unwrap_or_default();
        lines.push(format!(
            "  warning: could not open all connections for large files: {}\n  {hint} Then run `yonder server check \
             {}` so Yonder retries.",
            error.message, copy.server
        ));
    }

    lines
}

fn verify_json(verification: &Verification) -> Value {
    json!({
        "name": verification.name,
        "directory": verification.directory,
        "local_files": verification.local_files,
        "servers": verification.servers.iter().map(|copy| json!({
            "server": copy.server,
            "result": copy.result,
            "differences": copy.differences,
            "changed_on_server": copy.changed_on_server,
            "changed_on_both": copy.changed_on_both,
            "error": copy.error.as_ref().map(CliError::json),
        })).collect::<Vec<_>>(),
    })
}

fn verify_text(verification: &Verification) -> String {
    let rows: Vec<_> = verification
        .servers
        .iter()
        .map(|copy| {
            let result = match copy.result {
                VerificationResult::Equal => "equal",
                VerificationResult::Different => "different",
                VerificationResult::Unclear => "unclear",
                VerificationResult::Failed => "failed",
            };
            [copy.server.to_string(), result.to_owned()]
        })
        .collect();

    let files = &verification.local_files;
    let mut text = format!(
        "{}\n  directory  {}\n  files      {}\n\n{}",
        verification.name,
        escape_controls(&verification.directory),
        files.count,
        table(["SERVER", "RESULT"], &rows)
    );

    for copy in &verification.servers {
        let lines = match (&copy.differences, &copy.error) {
            (Some(differences), _) => {
                let DifferentPaths {
                    create,
                    change,
                    remove,
                    keep,
                } = differences;
                path_lines([
                    ("create", create),
                    ("change", change),
                    ("remove", remove),
                    ("keep", keep),
                    ("restore", &copy.changed_on_server),
                    ("both", &copy.changed_on_both),
                ])
            }
            (None, Some(error)) => vec![format!("  {}", error.message)],
            (None, None) => Vec::new(),
        };
        if !lines.is_empty() {
            text += &format!("\n\nOn {}:\n{}", copy.server, lines.join("\n"));
        }
    }

    text + &left_out_text("this machine", &files.left_out) + &executable_problem_text(files)
}

/// Parses a duration such as `90`, `90s`, `5m` or `1h`, defaulting to seconds when no unit is given.
fn parse_time(text: &str) -> std::result::Result<Duration, String> {
    let (number, seconds_per_unit) = match text.char_indices().last() {
        Some((end, 's')) => (&text[..end], 1),
        Some((end, 'm')) => (&text[..end], 60),
        Some((end, 'h')) => (&text[..end], 60 * 60),
        _ => (text, 1),
    };

    let number: u32 = number.parse().map_err(
        |_| "expected a whole number with an optional `s`, `m` or `h` suffix, such as `90s`",
    )?;
    Ok(Duration::from_secs(u64::from(number) * seconds_per_unit))
}
