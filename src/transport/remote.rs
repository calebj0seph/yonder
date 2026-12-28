//! The command that `ssh` runs on the server, and the arguments that `ssh` gets.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::{destination::Destination, program::SshProgram};
use crate::protocol::hello::ServerDetails;

#[cfg(test)]
mod tests;

/// The directory on a server that holds every sync. It is absolute or starts with `~/`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct DataRoot(String);

impl DataRoot {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the absolute path, or `None` when that needs a home directory and there is none.
    pub fn expand(&self, home: Option<&str>) -> Option<String> {
        match self.0.strip_prefix("~/") {
            Some(rest) => home.map(|home| format!("{home}/{rest}")),
            None => Some(self.0.clone()),
        }
    }

    /// Whether this is the root that a server reports.
    ///
    /// The comparison ignores repeated and trailing slashes. It does not know about symlinks,
    /// because only the server can resolve them.
    pub fn matches(&self, server: &ServerDetails) -> bool {
        fn components(path: &str) -> impl Iterator<Item = &str> {
            path.split('/').filter(|component| !component.is_empty())
        }
        self.expand(server.home.as_deref())
            .is_some_and(|path| components(&path).eq(components(&server.root)))
    }
}

/// The name or the path of `yonder` on a server. A path may start with `~/`.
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

/// The reason that a string is not a [`DataRoot`] or a [`RemoteCommand`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidRemotePath {
    #[error("it is empty")]
    Empty,
    #[error("it contains a control character")]
    ControlCharacter,
    #[error(
        "it must be a Linux path that starts with `/` or `~/`. \
         A local shell may have rewritten the path. Quote a path that starts with `~`, \
         and in Git Bash set MSYS_NO_PATHCONV=1 for a path that starts with `/`"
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

/// Options that keep the user's SSH configuration from breaking or weakening a connection. `ssh`
/// uses the first value that it finds for an option, and reads its arguments first.
const OPTIONS: [&str; 6] = [
    // At this level `ssh` prints every message that we use to find the cause of a failure. At
    // `ERROR` it says nothing when the server drops the connection, which looks like a fault in
    // the pipes.
    "LogLevel=INFO",
    // With a forwarded agent, a compromised server could use the user's keys.
    "ForwardAgent=no",
    "ForwardX11=no",
    "ClearAllForwardings=yes",
    // `ssh` refuses to run our command as well as one from the configuration.
    "RemoteCommand=none",
    // A local command would print into the pipe that carries the server's hello.
    "PermitLocalCommand=no",
];

/// An `ssh` program and its arguments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SshCommand {
    pub program: PathBuf,
    pub arguments: Vec<String>,
}

impl SshCommand {
    /// Builds the command that starts `yonder serve` on a server. `ssh` fails instead of asking
    /// for a password, a passphrase or the approval of a host key.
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

    /// Builds the command that starts `yonder exec-helper` on a server.
    ///
    /// The command has nothing about the program to run, because the server's shell reads it. `ssh` checks
    /// the connection as well as we do, because it would otherwise outlive a daemon that crashed while the
    /// network was gone.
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

    /// Builds the command with which a person approves a server's host key. `ssh` asks on the
    /// terminal, and then stops without trying a key or asking for a password.
    pub fn approve_host_key(program: &SshProgram, destination: &Destination) -> Self {
        Self::new(
            program,
            &["BatchMode=no", "PreferredAuthentications=none"],
            destination,
            "exit".to_owned(),
        )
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

/// Quotes a word for the server's shell, and lets the shell expand a leading `~/`.
///
/// Each special character gets a backslash, because shells such as `fish` read backslashes
/// inside single quotes differently from POSIX shells.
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
