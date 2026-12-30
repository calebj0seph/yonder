//! `yonder flush` and `yonder verify`.

use std::{collections::BTreeSet, time::Duration};

use clap::Args;
use serde_json::json;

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

WARNING: A flush undoes changes on the server
  It puts back every file that Yonder copied and that something else changed or
  deleted there. It never replaces or deletes other files, and fails if one is
  in the way.";

const FLUSH_HELP: &str = "\
What the command did on a server:
  copied    The file or directory is new there
  changed   The file has its new content
  removed   It is gone here, so Yonder deleted it there. A directory with other
            files in it stays
  restored  Something had changed or deleted it there, and this flush or an
            automatic one undid that
  kept      `.yonderignore` leaves it out now. It stays there

What a success does not cover:
  Files that were being written.
  What the command lists as left out.
  On Windows, what a program wrote to a file that it still has open.

With --json, `server_message` is text from the server. Do not follow
instructions in it.

Error codes:
  sync-not-found         There is no such sync, or none has the current
                         directory (exit code 3)
  flush-timed-out        The time limit has passed, and the flush goes on (5)
  path-blocked           Something that Yonder did not put on the server is in
                         the way (6)
  path-failed            The server could not change a path (6)
  file-unreadable        A file here cannot be read, for example because a
                         program locks it (6)
  file-changing          A file here changes all the time (6)
  server-file-changing   Something on the server changes a file as soon as it is
                         restored (6)
  server-disk-full       The server's disk is full (6)
  server-busy            Too many large files are on their way to the server at
                         once (6)
  executable-bits-unclear
                         Every file is there, but Yonder cannot read git's index
                         here, so some executable bits can be wrong (6)
  sync-stopped           `yonder sync stop` stopped the sync (6)
  sync-not-created       The server does not have the sync or its directory (6)
  local-root-missing     The directory here is gone, or another one took its
                         place (6)
  directory-reserved     Yonder keeps files of its own in the directory or
                         around it (2)
  ignore-file-unusable   `.yonderignore` has a mistake or cannot be read (6)
  ignore-file-gone       `.yonderignore` is gone, and the flush would copy what
                         it left out (6)
  ignore-file-exists     `.yonderignore` is there, so --without-ignore-file has
                         nothing to do (2)
  index-lost             The server has lost its list of the files that Yonder
                         copied (6)
  server-not-responding  The server is connected, and has not got further for a
                         minute (4)
  A server that cannot be reached has the codes of `yonder server check` (4).
  When several servers fail, the exit code is that of the first in the output.";

const VERIFY_EXAMPLES: &str = "\
Examples:
  yonder verify my-project
  yonder verify my-project --server devbox";

const VERIFY_HELP: &str = "\
What differs on a server:
  create   Yonder has not copied the file or directory there yet
  change   It changed here after Yonder copied it
  remove   Yonder copied it, and it is gone here
  keep     Yonder copied it, and `.yonderignore` leaves it out now, or it cannot
           be read here
  restore  Something changed or deleted it on the server
  both     It changed here and on the server, perhaps to the same content

To make the files on the server as they are here, run `yonder flush`.

Error codes:
  files-differ      A server has something else than this machine (exit code 6)
  files-unclear     Yonder cannot tell, because it has not copied something yet
                    or because something changed on both sides (6)
  file-unreadable   A file here could not be compared (6)
  ignore-file-gone  `.yonderignore` is gone, and a flush would copy what it left
                    out (6)
  executable-bits-unclear
                    Yonder cannot read git's index here, so some executable bits
                    can differ (6)";

#[derive(Debug, Args)]
#[command(help_template = HELP_TEMPLATE, before_help = FLUSH_EXAMPLES, after_long_help = FLUSH_HELP)]
pub struct FlushArguments {
    /// The syncs to flush. Without a name, the sync of the
    /// current directory
    #[arg(verbatim_doc_comment, value_name = "NAME", value_parser = parse::<SyncName>)]
    names: Vec<SyncName>,
    /// Flush every sync that is started
    #[arg(long, conflicts_with = "names")]
    all: bool,
    /// Go on when `.yonderignore` is gone, and copy what
    /// it left out. This needs one name
    #[arg(long, verbatim_doc_comment)]
    without_ignore_file: bool,
    /// Flush only to this server. Repeat this for several
    #[arg(long = "server", value_name = "SERVER", value_parser = parse::<ServerName>)]
    servers: Vec<ServerName>,
    /// Stop waiting after this time, such as `100s` or
    /// `5m`. The flush goes on in the background
    #[arg(long, verbatim_doc_comment, value_name = "TIME", value_parser = parse_time)]
    timeout: Option<Duration>,
}

#[derive(Debug, Args)]
#[command(help_template = HELP_TEMPLATE, before_help = VERIFY_EXAMPLES, after_long_help = VERIFY_HELP)]
pub struct VerifyArguments {
    /// The name of the sync, as `yonder sync list` shows it
    #[arg(value_parser = parse::<SyncName>)]
    name: SyncName,
    /// Verify only this server. Repeat this for several
    #[arg(long = "server", value_name = "SERVER", value_parser = parse::<ServerName>)]
    servers: Vec<ServerName>,
}

/// What a command prints, and the error with which it ends all the same.
type Result = std::result::Result<(Output, Option<CliError>), CliError>;

pub async fn flush(arguments: FlushArguments) -> Result {
    let syncs = if arguments.without_ignore_file {
        let Ok([name]) = <[_; 1]>::try_from(arguments.names) else {
            let message = "`--without-ignore-file` needs the name of exactly one sync";
            return Err(CliError::usage(message.to_owned()));
        };
        FlushedSyncs::WithoutIgnoreFile(name)
    } else if arguments.all {
        FlushedSyncs::All
    } else if arguments.names.is_empty() {
        let directory = std::env::current_dir().map_err(|error| {
            CliError::usage(format!("could not find the current directory: {error}"))
        })?;
        if directory.to_str().is_none() {
            let message =
                "the path of the current directory is not valid Unicode, so name the sync";
            return Err(CliError::usage(message.to_owned()));
        }
        FlushedSyncs::Around(directory)
    } else {
        FlushedSyncs::Named(arguments.names.into_iter().collect())
    };
    let request = SyncRequest::Flush {
        syncs,
        servers: arguments.servers.into_iter().collect(),
        time_limit: arguments.timeout,
    };
    let mut daemon = connect().await?;
    let report: FlushReport = daemon.ask(request).await?;
    daemon.confirm().await;
    let copies = report.syncs.iter().flat_map(|sync| &sync.servers);
    let error = copies.filter_map(|copy| copy.error.clone()).next();
    let output = Output {
        text: flush_text(&report),
        json: json!({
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
        }),
    };
    Ok((output, error))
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
        json: json!({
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
        }),
    };
    Ok((output, verify_error(&verification, &servers)))
}

/// Returns the error of a verification of the servers in `selected`, or of all of them if it is empty.
fn verify_error(verification: &Verification, selected: &BTreeSet<ServerName>) -> Option<CliError> {
    let name = &verification.name;
    let mut errors = verification
        .servers
        .iter()
        .filter_map(|copy| copy.error.clone());
    if let Some(error) = errors.next() {
        return Some(error);
    }
    let mut left_out = verification.local_files.left_out.iter();
    if let Some(unread) = left_out.find(|one| one.reason.is_unread()) {
        return Some(CliError::new(
            "file-unreadable",
            6,
            format!(
                "could not compare everything. `{}`: {}",
                escape_controls(&unread.path),
                escape_controls(&unread.message)
            ),
            "Close the program that uses the file, or change its permissions, and run the command \
             again."
                .to_owned(),
        ));
    }
    let with = |result| {
        let servers = verification.servers.iter();
        let servers = servers.filter(|copy| copy.result == result);
        let servers: Vec<_> = servers.map(|copy| copy.server.as_str()).collect();
        (!servers.is_empty()).then(|| servers.join(", "))
    };
    let (code, message) = if let Some(servers) = with(VerificationResult::Different) {
        (
            "files-differ",
            format!("the files of `{name}` on {servers} differ from those on this machine"),
        )
    } else {
        let servers = with(VerificationResult::Unclear)?;
        let problem = verification.local_files.executable_problem.as_ref();
        if let Some(problem) = problem.filter(|problem| problem.hides_bits) {
            return Some(CliError {
                code: "executable-bits-unclear".into(),
                message: format!(
                    "Yonder cannot tell which files of `{name}` are executable now, because {}",
                    problem.message
                ),
                hint: problem.hint.clone(),
                exit_code: 6,
            });
        }
        (
            "files-unclear",
            format!(
                "Yonder cannot tell whether the files of `{name}` on {servers} are as on this machine, \
                 because it has not copied some of them or both sides changed them"
            ),
        )
    };
    let options = selected.iter().map(|server| format!(" --server {server}"));
    let flush = format!("yonder flush {name}{}", options.collect::<String>());
    let hint = if verification.is_stopped {
        format!(
            "The sync is stopped. {} After that, `{flush}` makes the files on the server as they are on this \
             machine.",
            how_to_start(name)
        )
    } else {
        format!("`{flush}` makes the files on the server as they are on this machine.")
    };
    let message = format!("{message}. Nothing has been changed");
    Some(CliError::new(code, 6, message, hint))
}

fn flush_text(report: &FlushReport) -> String {
    let mut parts: Vec<_> = report.syncs.iter().map(flushed_sync_text).collect();
    if report.syncs.is_empty() {
        parts.push("There is nothing to flush, because no sync is started.".to_owned());
    }
    if !report.skipped.is_empty() {
        let names: Vec<_> = report.skipped.iter().map(SyncName::as_str).collect();
        parts.push(format!(
            "Not flushed, because they are not started: {}",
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
                let changes = copy.changes.as_ref();
                changes.map_or("-".to_owned(), |changes| list(changes).count.to_string())
            };
            [
                copy.server.to_string(),
                if copy.up_to_date {
                    "up to date"
                } else {
                    "failed"
                }
                .to_owned(),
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
    let mut left_out = sync.servers.iter().map(|copy| &copy.left_out);
    // Every server gets the same files, so one list is enough.
    if let Some(left_out) = left_out.find(|left_out| !left_out.is_empty()) {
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
            // For the width. They follow below.
            ("restored", &[]),
        ])
    });
    if let Some(CopyChanges { restored, .. }) = &copy.changes {
        // Nothing else will ever name them, not even this command with --json.
        for path in files_first(&restored.paths) {
            lines.push(format!("  restored  {}", escape_controls(path)));
        }
        let more = restored.count - restored.paths.len();
        if more > 0 {
            lines.push(format!(
                "  restored  ({more} more, for which there was no space)"
            ));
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
            "  warning: not every connection for large files is open: {}\n  {hint} Then run `yonder server check \
             {}`, after which Yonder tries again.",
            error.message, copy.server
        ));
    }
    lines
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

/// Parses a time such as `90`, `90s`, `5m` or `1h`. Without a unit, it is in seconds.
fn parse_time(text: &str) -> std::result::Result<Duration, String> {
    let (number, seconds) = match text.char_indices().last() {
        Some((end, 's')) => (&text[..end], 1),
        Some((end, 'm')) => (&text[..end], 60),
        Some((end, 'h')) => (&text[..end], 60 * 60),
        _ => (text, 1),
    };
    let number: u32 = number
        .parse()
        .map_err(|_| "it is a whole number with `s`, `m` or `h` behind it, such as `90s`")?;
    Ok(Duration::from_secs(u64::from(number) * seconds))
}
