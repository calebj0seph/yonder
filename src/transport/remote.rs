//! Remote command formatting and `ssh` argument construction.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::{destination::Destination, program::SshProgram};
use crate::protocol::hello::ServerDetails;

#[cfg(test)]
mod tests;

/// Directory on a server holding all syncs. Must be an absolute path or start with `~/`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct DataRoot(String);

impl DataRoot {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the absolute path, or `None` if expanding `~/` requires a home directory and `home` is `None`.
    pub fn expand(&self, home: Option<&str>) -> Option<String> {
        match self.0.strip_prefix("~/") {
            Some(rest) => home.map(|home| format!("{home}/{rest}")),
            None => Some(self.0.clone()),
        }
    }

    /// Returns whether this data root matches the path reported by a server.
    ///
    /// Ignores repeated and trailing slashes, and does not resolve symlinks because only the server can.
    pub fn matches(&self, server: &ServerDetails) -> bool {
        fn components(path: &str) -> impl Iterator<Item = &str> {
            path.split('/').filter(|component| !component.is_empty())
        }

        self.expand(server.home.as_deref())
            .is_some_and(|path| components(&path).eq(components(&server.root)))
    }
}

/// Name or path of the `yonder` executable on a server. Paths may start with `~/`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct RemoteCommand(String);

impl RemoteCommand {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for RemoteCommand {
    fn default() -> Self {
        Self("yonder".to_owned())
    }
}

/// Reason a string is not a valid [`DataRoot`] or [`RemoteCommand`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidRemotePath {
    #[error("the value is empty")]
    Empty,
    #[error("the value contains a control character")]
    ControlCharacter,
    #[error(
        "the data root must start with `/` or `~/`. Your shell may have rewritten the path, so \
         quote paths starting with `~`, and in Git Bash set MSYS_NO_PATHCONV=1 for paths starting \
         with `/`"
    )]
    NotAbsolute,
}

impl TryFrom<String> for DataRoot {
    type Error = InvalidRemotePath;

    fn try_from(path: String) -> Result<Self, InvalidRemotePath> {
        check_text(&path)?;
        if !path.starts_with('/') && !path.starts_with("~/") {
            return Err(InvalidRemotePath::NotAbsolute);
        }
        Ok(Self(path))
    }
}

impl TryFrom<String> for RemoteCommand {
    type Error = InvalidRemotePath;

    fn try_from(command: String) -> Result<Self, InvalidRemotePath> {
        check_text(&command)?;
        Ok(Self(command))
    }
}

fn check_text(text: &str) -> Result<(), InvalidRemotePath> {
    if text.is_empty() {
        return Err(InvalidRemotePath::Empty);
    }
    if text.contains(char::is_control) {
        return Err(InvalidRemotePath::ControlCharacter);
    }
    Ok(())
}

/// SSH options that stop the user's SSH configuration from breaking or weakening connections. `ssh` honours
/// the first value it sees for each option and parses command-line flags before config files.
const OPTIONS: [&str; 7] = [
    // `INFO` makes `ssh` log every diagnostic message we inspect on failure. At `ERROR` it stays silent when
    // the server drops the connection, which looks like a pipe fault.
    "LogLevel=INFO",
    // Never forward the user's SSH agent, or a compromised server could use their keys.
    "ForwardAgent=no",
    "ForwardX11=no",
    "ClearAllForwardings=yes",
    // Clear any `RemoteCommand` from the user's config, because `ssh` refuses to combine it with ours.
    "RemoteCommand=none",
    // Disable `LocalCommand`, which could write to stdout and corrupt the server's hello.
    "PermitLocalCommand=no",
    // Don't let the user's own `ssh` share our connection, because their session would then end together with
    // it. We still use a connection that the user shares.
    "ControlMaster=no",
];

/// Configured `ssh` executable and its argument list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SshCommand {
    pub program: PathBuf,
    pub arguments: Vec<String>,
}

impl SshCommand {
    /// Builds the `ssh` command that starts `yonder serve` on a server, failing immediately instead of
    /// prompting for a password, passphrase or host key approval.
    pub fn serve(
        program: &SshProgram,
        destination: &Destination,
        remote_command: &RemoteCommand,
        root: &DataRoot,
    ) -> Self {
        let remote = format!(
            "{} serve --stdio --root {}",
            quote(remote_command.as_str()),
            quote(root.as_str())
        );
        Self::new(
            program,
            &["BatchMode=yes", "Compression=no"],
            destination,
            remote,
        )
    }

    /// Builds the `ssh` command that starts `yonder exec-helper` on a server.
    ///
    /// The remote command omits the program to run because the server's shell parses it. We also enable SSH
    /// keepalives alongside our own pings, so `ssh` exits instead of outliving a daemon that crashed while
    /// the network was down.
    pub fn exec_helper(
        program: &SshProgram,
        destination: &Destination,
        remote_command: &RemoteCommand,
        root: &DataRoot,
    ) -> Self {
        let remote = format!(
            "{} exec-helper --root {}",
            quote(remote_command.as_str()),
            quote(root.as_str())
        );
        Self::new(
            program,
            &[
                "BatchMode=yes",
                "Compression=no",
                "ServerAliveInterval=5",
                "ServerAliveCountMax=3",
            ],
            destination,
            remote,
        )
    }

    /// Builds the `ssh` command for interactively approving a server's host key on the terminal. `ssh` stops
    /// after host key verification without attempting keys or asking for a password.
    pub fn approve_host_key(program: &SshProgram, destination: &Destination) -> Self {
        Self::new(
            program,
            &["BatchMode=no", "PreferredAuthentications=none"],
            destination,
            "exit".to_owned(),
        )
    }

    /// Returns the command with a TCP connection of its own. Otherwise, `ssh` can run it over the connection
    /// of another process if the user's SSH configuration sets `ControlPath`.
    pub fn without_sharing(&self) -> Self {
        let mut arguments = vec!["-o".to_owned(), "ControlPath=none".to_owned()];
        arguments.extend_from_slice(&self.arguments);
        Self {
            program: self.program.clone(),
            arguments,
        }
    }

    fn new(
        program: &SshProgram,
        options: &[&str],
        destination: &Destination,
        remote: String,
    ) -> Self {
        let mut arguments = vec!["-T".to_owned()];
        for option in OPTIONS.iter().chain(options) {
            arguments.extend(["-o".to_owned(), (*option).to_owned()]);
        }
        arguments.extend(["--".to_owned(), destination.as_str().to_owned(), remote]);

        Self {
            program: program.as_path().to_owned(),
            arguments,
        }
    }
}

/// Escapes a word for the server's shell while letting the shell expand a leading `~/`.
///
/// Escapes every special character with a backslash rather than single quotes, because shells such as `fish`
/// treat backslashes inside single quotes differently from POSIX shells.
fn quote(word: &str) -> String {
    let (home, rest) = match word.strip_prefix("~/") {
        Some(rest) => ("~/", rest),
        None => ("", word),
    };

    let mut quoted = home.to_owned();
    for character in rest.chars() {
        let is_plain = !character.is_ascii()
            || character.is_ascii_alphanumeric()
            || "-_./".contains(character);
        if !is_plain {
            quoted.push('\\');
        }
        quoted.push(character);
    }

    quoted
}
