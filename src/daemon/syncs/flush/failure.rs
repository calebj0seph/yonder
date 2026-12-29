//! What keeps a server from being up to date, as the command shows it.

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

/// The number of paths that failed that we keep.
pub const MAX_FAILED: usize = 1000;

/// The code of the error for a server that has every file, but maybe not every executable bit.
pub const EXECUTABLE_BITS_UNCLEAR: &str = "executable-bits-unclear";

/// The code of the error for a file that only a command replaces, because an automatic flush could undo an edit.
pub const EXECUTABLE_BIT_NOT_SET: &str = "executable-bit-not-set";

const UNREADABLE: &str = "file-unreadable";
const CHANGING: &str = "file-changing";

/// Describes a path at which the server did not do what we asked. The message and the hint are our own, and
/// what the server says is apart from them.
pub fn on_server(failed: &change::FailedPath, name: &SyncName, server: &ServerName) -> FailedPath {
    let place = format!("in the directory that `yonder path {name} --server {server}` prints");
    let (code, message, reason, hint) = match &failed.reason {
        FailureReason::Blocked(reason) => (
            "path-blocked",
            "something that Yonder did not put there is in the way on the server, or something is \
             mounted there",
            Some(reason),
            format!(
                "Look at the path {place}. Move what is there somewhere else, or unmount it, and try again."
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
            "too many large files are on their way to the server at once",
            None,
            "Wait until the other flushes to this server have ended, and try again. Yonder then sends the \
             file."
                .to_owned(),
        ),
        FailureReason::NeedsNewFile => (
            EXECUTABLE_BIT_NOT_SET,
            "its executable bit needs a new file on the server, because the one that is there belongs to \
             another user, has another name or cannot be read",
            None,
            format!("Run `yonder flush {name} --server {server}`, which replaces the file."),
        ),
        FailureReason::Failed(reason) => (
            "path-failed",
            "the server could not change it",
            Some(reason),
            format!("Look at the path {place}, for example at who can write there, and try again."),
        ),
    };
    FailedPath {
        server_message: reason.map(Failure::text).filter(|text| !text.is_empty()),
        ..new(failed.path.as_str(), code, message.to_owned(), &hint)
    }
}

/// Describes what could not be read during the scan, and the files that could not be read after it.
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
            let message = "it changed while Yonder read it";
            changing(path.as_str(), message.to_owned())
        }
    });
    in_scan.chain(after_scan).collect()
}

pub fn is_unread(failed: &FailedPath) -> bool {
    [UNREADABLE, CHANGING].contains(&&*failed.code)
}

fn unreadable(path: &str, message: String) -> FailedPath {
    let hint = "Close the program that uses it, or change its permissions, and try again. If the \
                server does not need it, leave it out with `.yonderignore`.";
    new(path, UNREADABLE, message, hint)
}

fn changing(path: &str, message: String) -> FailedPath {
    let hint = "Try again when nothing writes there. If the server does not need it, leave it out \
                with `.yonderignore`.";
    new(path, CHANGING, message, hint)
}

/// Describes files that something on the server changes again and again.
pub fn changing_on_server(paths: &BTreeSet<WirePath>) -> Vec<FailedPath> {
    let paths = paths.iter().take(MAX_FAILED).map(|path| {
        new(
            path.as_str(),
            "server-file-changing",
            "something on the server changes or deletes it as soon as Yonder has restored it"
                .to_owned(),
            "Stop the program on the server that does this, and try again. If that program \
             makes the file, leave it out with `.yonderignore`.",
        )
    });
    paths.collect()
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

/// Says that the server has all files, and that some can have an old executable bit. Returns `None` when git
/// does not have the bits either, because no command can then find them out.
pub fn executable_bits(
    name: &SyncName,
    server: &ServerName,
    problem: Option<&git::Problem>,
) -> Option<CliError> {
    let problem = problem.filter(|problem| problem.hides_bits)?;
    Some(CliError {
        code: EXECUTABLE_BITS_UNCLEAR.into(),
        message: format!(
            "{server} has the content of every file of `{name}`, but Yonder cannot tell which files are \
             executable now, because {}",
            problem.message
        ),
        hint: problem.hint.clone(),
        exit_code: 6,
    })
}

/// Makes one error of the paths that failed, with the code and the hint of the first. That is one that another
/// flush can help, if there is any. `more_failed` is the number of those that `failed` does not have.
pub fn error(
    name: &SyncName,
    server: &ServerName,
    failed: &[FailedPath],
    more_failed: usize,
) -> Option<CliError> {
    let mut others = failed.iter();
    let first = others.find(|one| one.code != EXECUTABLE_BIT_NOT_SET);
    let first = first.or(failed.first())?;
    let more = match failed.len() - 1 + more_failed {
        0 => String::new(),
        1 => ", and 1 more path failed".to_owned(),
        count => format!(", and {count} more paths failed"),
    };
    Some(CliError {
        code: first.code.clone(),
        message: format!(
            "{server} does not have every change of `{name}`. `{}`: {}{more}",
            escape_controls(&first.path),
            first.text()
        ),
        hint: Some(first.hint.clone()),
        exit_code: 6,
    })
}
