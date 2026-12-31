//! Connection failure errors and SSH diagnostics.

use std::{io, path::PathBuf};

use super::{
    CONNECT_TIME_LIMIT,
    destination::Destination,
    output::{SshOutput, escape_controls},
    remote::DataRoot,
};
use crate::protocol::{
    frame::FrameError,
    hello::{HelloError, Refusal},
};

#[cfg(test)]
mod tests;

/// Error code for a refused SSH login, which is not retried until the user clears it with a command.
pub const LOGIN_REFUSED: &str = "server-auth-failed";

/// Hint for a data root that a newer version of Yonder has used.
pub const NEWER_VERSION_HINT: &str =
    "Use that version or a newer one, on this machine and on the server.";

/// Reason connecting to a server failed.
///
/// [`LoginFailed`](Self::LoginFailed) is permanent: an SSH server can block every client at an address after
/// a few failed logins, so nothing may retry it without the user.
#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("could not start `{}`: {source}", .program.display())]
    Start { program: PathBuf, source: io::Error },
    #[error("the SSH server refused the login{0}")]
    LoginFailed(SshOutput),
    #[error("the server's host key is not in your known hosts file{0}")]
    UnknownHostKey(SshOutput),
    #[error("the server's host key does not match your known hosts file{0}")]
    ChangedHostKey(SshOutput),
    #[error("the server could not find the `yonder` command{0}")]
    BinaryMissing(SshOutput),
    #[error("this login can only sync files, because the SSH server runs a fixed command for it")]
    NoHelper,
    #[error("the server printed unexpected output before Yonder's first message: {0}")]
    OutputCorrupt(#[source] HelloError),
    #[error(transparent)]
    VersionMismatch(HelloError),
    #[error("the server is running a different build of the same protocol version: {0}")]
    UnknownMessage(FrameError),
    #[error("yonder on the server refused to start: {}", escape_controls(&.0.to_string()))]
    Refused(Refusal),
    #[error(transparent)]
    UnusablePath(HelloError),
    #[error(
        "the server uses the data root `{}`, but this client expects `{}`",
        escape_controls(.actual), .configured.as_str()
    )]
    RootMismatch {
        configured: DataRoot,
        actual: String,
    },
    #[error("the connection closed before Yonder answered{0}")]
    Closed(SshOutput),
    #[error("yonder did not answer within {limit} seconds{0}", limit = CONNECT_TIME_LIMIT.as_secs())]
    NoAnswer(SshOutput),
    #[error(
        "yonder started on the server but did not answer a ping, so input from this machine is probably \
         not reaching it. The time limit for the login and the ping together is {limit} seconds{0}",
        limit = CONNECT_TIME_LIMIT.as_secs()
    )]
    NoReply(SshOutput),
}

impl ConnectError {
    /// Returns a stable error code for scripts.
    pub fn code(&self) -> &'static str {
        match self {
            Self::LoginFailed(_) => LOGIN_REFUSED,
            Self::BinaryMissing(_) => "server-binary-missing",
            Self::NoHelper => "exec-unavailable",
            Self::OutputCorrupt(_) => "server-output-corrupt",
            Self::VersionMismatch(_) | Self::UnknownMessage(_) => "server-version-mismatch",
            Self::Refused(Refusal::KernelTooOld(_)) => "server-kernel-too-old",
            Self::Refused(Refusal::SandboxUnavailable(_)) => "server-sandbox-unavailable",
            Self::Refused(Refusal::RootUnusable(_) | Refusal::RootTooNew(_))
            | Self::UnusablePath(_) => "server-root-unusable",
            Self::RootMismatch { .. } => "server-root-mismatch",
            Self::Start { .. }
            | Self::UnknownHostKey(_)
            | Self::ChangedHostKey(_)
            | Self::Closed(_)
            | Self::NoAnswer(_)
            | Self::NoReply(_) => "server-unreachable",
        }
    }

    /// Returns an actionable hint for resolving the failure.
    pub fn hint(&self, destination: &Destination) -> String {
        match self {
            Self::Start { .. } => {
                "Install the OpenSSH client, or specify another `ssh` program with `--ssh` or in \
                 the configuration file."
                    .to_owned()
            }
            Self::LoginFailed(_) => format!(
                "Make `ssh {destination}` log in without asking for anything, for example by \
                 loading the key into an SSH agent. Do not try again before that, because more \
                 failed logins can block your address."
            ),
            Self::UnknownHostKey(_) => format!(
                "Run `ssh {destination}` in a terminal, compare the fingerprint with the server's, \
                 and accept the key."
            ),
            Self::ChangedHostKey(_) => format!(
                "Find out why the key changed before you connect, because another machine may be \
                 posing as the server. If the change is expected, remove the old key with \
                 `ssh-keygen -R <host>` and run `ssh {destination}` to accept the new one."
            ),
            Self::BinaryMissing(_) => {
                "Install Yonder on the server. If it is already installed, set its path with \
                 `remote_command` in the configuration file, or pass `--remote-command \
                 \"~/path/to/yonder\"` when adding the server."
                    .to_owned()
            }
            Self::NoHelper => {
                "`yonder exec` needs an SSH login with shell access. Use a server configured with \
                 a shell login, or ask the server's administrator for one."
                    .to_owned()
            }
            Self::OutputCorrupt(_) => {
                "Make sure shell startup files on the server, such as `~/.bashrc`, stay silent in \
                 non-interactive shells."
                    .to_owned()
            }
            Self::VersionMismatch(_) | Self::UnknownMessage(_) => {
                "Install the same build of Yonder on this machine and on the server.".to_owned()
            }
            Self::Refused(Refusal::KernelTooOld(_)) => {
                "Use a server with a newer Linux kernel. Yonder needs Linux 6.2 or later with the \
                 sandbox, or Linux 5.8 or later without the sandbox."
                    .to_owned()
            }
            Self::Refused(Refusal::SandboxUnavailable(_)) => {
                "If the server cannot support the sandbox, run `yonder serve --help` on the server \
                 to see how to use `--no-sandbox`."
                    .to_owned()
            }
            Self::Refused(Refusal::RootUnusable(_)) => {
                "Fix the directory on the server, or choose a different directory with `root` in \
                 the configuration file or `--root` when adding the server."
                    .to_owned()
            }
            Self::Refused(Refusal::RootTooNew(_)) => {
                NEWER_VERSION_HINT.to_owned()
            }
            Self::UnusablePath(_) => {
                "Rename the directory on the server, or use a different data root or user."
                    .to_owned()
            }
            Self::RootMismatch { .. } => {
                "The server runs a fixed command for this login, and that command sets the data root. Use \
                 the same path with `--root` when you add the server, or as `root` in the \
                 configuration file."
                    .to_owned()
            }
            Self::NoReply(_) => {
                "Check the server for a startup file or a wrapper script for `yonder` that reads standard \
                 input, because only Yonder may read it."
                    .to_owned()
            }
            Self::Closed(_) | Self::NoAnswer(_) => format!(
                "Check that `ssh {destination}` connects. If logins failed recently, the server \
                 may block your address for a few minutes."
            ),
        }
    }

    /// Returns whether retrying with ordinary pipes could succeed. Any output on `ssh` stderr proves the
    /// overlapped pipes worked.
    #[cfg(windows)]
    pub(super) fn could_be_caused_by_pipes(&self) -> bool {
        match self {
            Self::Start { .. } => true,
            Self::Closed(output) | Self::NoAnswer(output) | Self::NoReply(output) => {
                output.is_empty()
            }
            Self::LoginFailed(_)
            | Self::UnknownHostKey(_)
            | Self::ChangedHostKey(_)
            | Self::BinaryMissing(_)
            | Self::NoHelper
            | Self::OutputCorrupt(_)
            | Self::VersionMismatch(_)
            | Self::UnknownMessage(_)
            | Self::Refused(_)
            | Self::UnusablePath(_)
            | Self::RootMismatch { .. } => false,
        }
    }
}

/// How `ssh` ended before the connection became ready.
#[derive(Clone, Copy, Debug)]
pub(super) enum Ending {
    /// Stdout closed. `exit_code` is `None` if a signal terminated `ssh` or `ssh` did not exit in time.
    Closed { exit_code: Option<i32> },
    /// No hello or banner arrived within [`CONNECT_TIME_LIMIT`].
    TimedOut,
}

/// Diagnoses why a connection failed before becoming ready.
///
/// `ssh` exits with 255 for its own failures and otherwise with the remote command's exit code. Even without
/// an exit code, `ssh`'s stderr can still reveal a refused login, which must never look like a failure worth
/// retrying.
pub(super) fn diagnose(ending: Ending, output: SshOutput) -> ConnectError {
    match ending {
        // Exit code 127 is how a shell reports that the remote command does not exist.
        Ending::Closed {
            exit_code: Some(127),
        } => return ConnectError::BinaryMissing(output),
        Ending::Closed {
            exit_code: Some(255) | None,
        }
        | Ending::TimedOut => {}
        Ending::Closed { exit_code: Some(_) } => return ConnectError::Closed(output),
    }

    // The opening parenthesis introduces the list of auth methods. A remote program that lacks file
    // permissions prints the same phrase without one.
    if output.contains(": Permission denied (")
        || output.contains("Too many authentication failures")
    {
        return ConnectError::LoginFailed(output);
    }
    if output.contains("REMOTE HOST IDENTIFICATION HAS CHANGED") {
        return ConnectError::ChangedHostKey(output);
    }
    if output.contains("Host key verification failed") {
        return ConnectError::UnknownHostKey(output);
    }

    match ending {
        Ending::Closed { .. } => ConnectError::Closed(output),
        Ending::TimedOut => ConnectError::NoAnswer(output),
    }
}
