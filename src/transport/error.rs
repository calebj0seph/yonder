//! The ways in which connecting to a server can fail.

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

/// The reason that a connection to a server failed.
///
/// [`LoginFailed`](Self::LoginFailed) is permanent. An SSH server can block every client at an
/// address after a few failed logins, so nothing may retry one without the user.
#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("could not start `{}`: {source}", .program.display())]
    Start { program: PathBuf, source: io::Error },
    #[error("the SSH server refused the login{0}")]
    LoginFailed(SshOutput),
    #[error("the server's host key is not in your known hosts file{0}")]
    UnknownHostKey(SshOutput),
    #[error("the server's host key is not the one in your known hosts file{0}")]
    ChangedHostKey(SshOutput),
    #[error("the server could not find the `yonder` command{0}")]
    BinaryMissing(SshOutput),
    #[error(
        "this login cannot run programs, because a command on the server fixes what it does, and that \
         command only syncs files"
    )]
    NoHelper,
    #[error("the server sent something else before yonder's hello: {0}")]
    OutputCorrupt(#[source] HelloError),
    #[error(transparent)]
    VersionMismatch(HelloError),
    #[error("the server runs another build of the same protocol version: {0}")]
    UnknownMessage(FrameError),
    #[error("yonder on the server refused to start: {}", escape_controls(&.0.to_string()))]
    Refused(Refusal),
    #[error(transparent)]
    UnusablePath(HelloError),
    #[error(
        "the server uses the data root `{}`, and this client expects `{}`",
        escape_controls(.actual), .configured.as_str()
    )]
    RootMismatch {
        configured: DataRoot,
        actual: String,
    },
    #[error("the connection ended before yonder answered{0}")]
    Closed(SshOutput),
    #[error("yonder did not answer within {limit} seconds{0}", limit = CONNECT_TIME_LIMIT.as_secs())]
    NoAnswer(SshOutput),
    #[error(
        "yonder started on the server but did not answer a ping, so nothing that this machine sends \
         seems to reach it. The login and the ping together can take {limit} seconds{0}",
        limit = CONNECT_TIME_LIMIT.as_secs()
    )]
    NoReply(SshOutput),
}

impl ConnectError {
    /// Returns the stable code that scripts can match.
    pub fn code(&self) -> &'static str {
        match self {
            Self::LoginFailed(_) => "server-auth-failed",
            Self::BinaryMissing(_) => "server-binary-missing",
            Self::NoHelper => "exec-unavailable",
            Self::OutputCorrupt(_) => "server-output-corrupt",
            Self::VersionMismatch(_) | Self::UnknownMessage(_) => "server-version-mismatch",
            Self::Refused(Refusal::KernelTooOld(_)) => "server-kernel-too-old",
            Self::Refused(Refusal::SandboxUnavailable(_)) => "server-sandbox-unavailable",
            Self::Refused(Refusal::RootUnusable(_)) | Self::UnusablePath(_) => {
                "server-root-unusable"
            }
            Self::RootMismatch { .. } => "server-root-mismatch",
            Self::Start { .. }
            | Self::UnknownHostKey(_)
            | Self::ChangedHostKey(_)
            | Self::Closed(_)
            | Self::NoAnswer(_)
            | Self::NoReply(_) => "server-unreachable",
        }
    }

    /// Returns what the user can do about the failure.
    pub fn hint(&self, destination: &Destination) -> String {
        match self {
            Self::Start { .. } => {
                "Install the OpenSSH client, or name another `ssh` program with `--ssh` or in the \
                 configuration file."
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
                "Install Yonder on the server. If it is there already, name its path with \
                 `remote_command` in the configuration file, or with `--remote-command \
                 \"~/path/to/yonder\"` when you add the server."
                    .to_owned()
            }
            Self::NoHelper => {
                "`yonder exec` needs a login with a shell. Use a server whose destination is such a login, \
                 or ask the administrator of this one."
                    .to_owned()
            }
            Self::OutputCorrupt(_) => {
                "Shell startup files on the server, such as `~/.bashrc`, must print nothing when \
                 the shell is not interactive."
                    .to_owned()
            }
            Self::VersionMismatch(_) | Self::UnknownMessage(_) => {
                "Install the same build of Yonder on this machine and on the server.".to_owned()
            }
            Self::Refused(Refusal::KernelTooOld(_)) => {
                "Use a server with a newer system. Without the sandbox, Yonder works there from Linux 5.8, and \
                 with it from 6.2."
                    .to_owned()
            }
            Self::Refused(Refusal::SandboxUnavailable(_)) => {
                "A Linux server needs version 6.2 or later, with Landlock and seccomp filters \
                 enabled. If it cannot have that, `yonder serve --help` on the server \
                 explains `--no-sandbox`."
                    .to_owned()
            }
            Self::Refused(Refusal::RootUnusable(_)) => {
                "Correct the directory on the server, or name another one with `root` in the \
                 configuration file, or with `--root` when you add the server."
                    .to_owned()
            }
            Self::UnusablePath(_) => {
                "Rename the directory on the server, or use another data root or another user there."
                    .to_owned()
            }
            Self::RootMismatch { .. } => {
                "A command on the server fixes the data root for this login. Name the same path with \
                 `--root` when you add the server, or with `root` in the configuration file."
                    .to_owned()
            }
            Self::NoReply(_) => {
                "Look on the server for a startup file or a script around `yonder` that reads \
                 standard input, which it must leave to Yonder."
                    .to_owned()
            }
            Self::Closed(_) | Self::NoAnswer(_) => format!(
                "Check that `ssh {destination}` connects. If logins failed recently, the server \
                 may refuse your address for a few minutes."
            ),
        }
    }

    /// Whether ordinary pipes could give another result. Anything that `ssh` printed shows that the
    /// pipes worked.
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

/// How `ssh` stopped before the server's hello.
#[derive(Clone, Copy, Debug)]
pub(super) enum Ending {
    /// The output ended. The exit code is missing when a signal ended `ssh`, or when `ssh` did
    /// not exit in time.
    Closed { exit_code: Option<i32> },
    /// No hello came within [`CONNECT_TIME_LIMIT`].
    TimedOut,
}

/// Finds the reason that a connection failed before the server's hello.
///
/// `ssh` exits with 255 for its own failures, and otherwise with the exit code of the remote
/// command. Without an exit code, what `ssh` printed still shows a refused login, which must
/// never look like a failure that is worth another try.
pub(super) fn diagnose(ending: Ending, output: SshOutput) -> ConnectError {
    match ending {
        // The code with which a shell reports that a command does not exist.
        Ending::Closed {
            exit_code: Some(127),
        } => return ConnectError::BinaryMissing(output),
        Ending::Closed {
            exit_code: Some(255) | None,
        }
        | Ending::TimedOut => {}
        Ending::Closed { exit_code: Some(_) } => return ConnectError::Closed(output),
    }
    // The parenthesis starts the list of login methods. A remote program that lacks a file
    // permission prints the same words without one.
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
