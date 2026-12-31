//! Failures that keep a server from being up to date, formatted for command output.

use std::collections::BTreeSet;

use super::outgoing::Unread;
use crate::{
    config::ServerName,
    error::{CliError, DISK_FULL_HINT},
    ipc::flush::FailedPath,
    protocol::{
        change::{self, FailureReason},
        message::Failure,
    },
    sync::{
        git,
        name::SyncName,
        path::WirePath,
        scan::{LeftOut, Reason},
    },
    transport::escape_controls,
};

/// Maximum number of failed paths we keep.
pub const MAX_FAILED: usize = 1000;

/// Error code when the server has every file, but some executable bits may not be right.
pub const EXECUTABLE_BITS_UNCLEAR: &str = "executable-bits-unclear";

/// Error code when only a user command may replace a file, because an automatic flush could undo an edit.
pub const EXECUTABLE_BIT_NOT_SET: &str = "executable-bit-not-set";

const UNREADABLE: &str = "file-unreadable";
const CHANGING: &str = "file-changing";

/// Describes a path where a change failed on the server. We supply the message and hint ourselves, and keep
/// the server's own explanation separate.
pub fn on_server(failed: &change::FailedPath, name: &SyncName, server: &ServerName) -> FailedPath {
    let find = format!("Run `yonder path {name} --server {server}` to find the directory.");
    let (code, message, reason, hint) = match &failed.reason {
        FailureReason::Blocked(reason) => (
            "path-blocked",
            "something else is in the way on the server, or something is mounted there",
            Some(reason),
            format!(
                "{find} Move whatever is in the way somewhere else, or unmount it, and try again."
            ),
        ),
        FailureReason::DiskFull(reason) => (
            "server-disk-full",
            "the server's disk is full",
            Some(reason),
            DISK_FULL_HINT.to_owned(),
        ),
        FailureReason::NoRoom => (
            "server-busy",
            "too many large files are being sent to the server at the same time",
            None,
            "Wait for the other flushes to this server to finish, then try again. Yonder will send \
             the file."
                .to_owned(),
        ),
        FailureReason::NeedsNewFile => (
            EXECUTABLE_BIT_NOT_SET,
            "setting the executable bit requires replacing the file on the server",
            None,
            format!("Run `yonder flush {name} --server {server}` to replace the file."),
        ),
        FailureReason::Failed(reason) => (
            "path-failed",
            "the server could not update this path",
            Some(reason),
            format!(
                "{find} Check, for example, who can write to that path on the server, then try \
                 again."
            ),
        ),
    };

    FailedPath {
        server_message: reason.map(Failure::text).filter(|text| !text.is_empty()),
        ..new(failed.path.as_str(), code, message.to_owned(), &hint)
    }
}

/// Describes paths that could not be read during the scan, and files that could not be read afterwards.
pub fn unread(left_out: &[LeftOut], after_scan: Vec<(WirePath, Unread)>) -> Vec<FailedPath> {
    let in_scan = left_out.iter().filter_map(|one| {
        let message = one.message.clone();
        match one.reason {
            Reason::Unreadable => Some(unreadable(&one.path, message)),
            Reason::Changing => Some(changing(&one.path, message)),
            Reason::SpecialFile | Reason::Symlink | Reason::UnsupportedName => None,
            Reason::Mounted | Reason::TooDeep | Reason::TooMany => None,
        }
    });

    let after_scan = after_scan.into_iter().map(|(path, reason)| match reason {
        Unread::Unreadable(message) => unreadable(path.as_str(), message),
        Unread::Changing => {
            let message = "changed while Yonder was reading it";
            changing(path.as_str(), message.to_owned())
        }
    });

    in_scan.chain(after_scan).collect()
}

pub fn is_unread(failed: &FailedPath) -> bool {
    [UNREADABLE, CHANGING].contains(&&*failed.code)
}

fn unreadable(path: &str, message: String) -> FailedPath {
    let hint = "Check that the drive is connected, close any program using that path, or change its \
                permissions, then try again. If the server does not need that path, exclude it with \
                `.yonderignore`.";
    new(path, UNREADABLE, message, hint)
}

fn changing(path: &str, message: String) -> FailedPath {
    let hint = "Try again when nothing is writing to that path. If the server does not need that \
                path, exclude it with `.yonderignore`.";
    new(path, CHANGING, message, hint)
}

/// Describes files that another program on the server changes or deletes as soon as we restore them.
pub fn changing_on_server(paths: &BTreeSet<WirePath>) -> Vec<FailedPath> {
    let failed = paths.iter().take(MAX_FAILED).map(|path| {
        new(
            path.as_str(),
            "server-file-changing",
            "changed or deleted on the server as soon as Yonder restores it".to_owned(),
            "Stop the program on the server that is changing or deleting the file, and try again. \
             If that program creates the file, exclude it with `.yonderignore`.",
        )
    });
    failed.collect()
}

fn new(path: &str, code: &'static str, message: String, hint: &str) -> FailedPath {
    FailedPath {
        path: path.to_owned(),
        code: code.into(),
        message,
        server_message: None,
        hint: hint.to_owned(),
    }
}

/// Reports that the server has every file, though some may still have an earlier executable bit. Returns
/// `None` when there is no problem, or when git has no executable bits either, because no command can
/// determine them.
pub fn executable_bits(
    name: &SyncName,
    server: &ServerName,
    problem: Option<&git::Problem>,
) -> Option<CliError> {
    let problem = problem.filter(|problem| problem.hides_bits)?;

    Some(CliError {
        code: EXECUTABLE_BITS_UNCLEAR.into(),
        message: format!(
            "{server} has the content of every file in `{name}`, but Yonder cannot tell which \
             files are executable and which are symlinks because {}",
            problem.message
        ),
        hint: problem.hint.clone(),
        exit_code: 6,
    })
}

/// Combines the failed paths into a single error, using the code and hint of the first failure that another
/// flush can help, or the first failure overall if none qualifies. `more_failed` counts additional failed
/// paths omitted from `failed`.
pub fn error(
    name: &SyncName,
    server: &ServerName,
    failed: &[FailedPath],
    more_failed: usize,
) -> Option<CliError> {
    let first = failed
        .iter()
        .find(|one| one.code != EXECUTABLE_BIT_NOT_SET)
        .or(failed.first())?;

    let more = match failed.len() - 1 + more_failed {
        0 => String::new(),
        1 => ", and 1 more path failed".to_owned(),
        count => format!(", and {count} more paths failed"),
    };

    Some(CliError {
        code: first.code.clone(),
        message: format!(
            "{server} does not have every change for `{name}`. `{}`: {}{more}",
            escape_controls(&first.path),
            first.text()
        ),
        hint: Some(first.hint.clone()),
        exit_code: 6,
    })
}
