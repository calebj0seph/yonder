//! Errors as the command line reports them.

use std::{borrow::Cow, io};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    config::ConfigError,
    daemon::DaemonError,
    server::ServeError,
    transport::{destination::Destination, error::ConnectError},
};

/// What to do about a server that syncs use and the configuration does not have.
pub const MISSING_SERVER_ADVICE: &str = "\
Add the server again under this name, or change its name back in the configuration file. If the server \
is gone for good, run `yonder sync delete <NAME> --skip-unreachable` for each sync that uses \
it. That also deletes the sync on its other servers.";

/// The code of the error for a server that the configuration does not have.
pub const SERVER_NOT_FOUND: &str = "server-not-found";

/// The exit code of every error of a server that cannot be reached.
pub const UNAVAILABLE: u8 = 4;

/// The code of the error for a configuration file that does not exist.
pub const CONFIG_MISSING: &str = "config-missing";

/// What to do about a full disk on a server.
pub const DISK_FULL_HINT: &str = "Free some space on the server's disk, and try again. Yonder leaves 16 MiB of it free for its own lists of files.";

/// An error with a stable code for scripts, and a message and a hint for people. The daemon sends
/// its errors to the command in this form.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CliError {
    pub code: Cow<'static, str>,
    pub message: String,
    pub hint: Option<String>,
    pub exit_code: u8,
}

impl CliError {
    pub fn new(code: &'static str, exit_code: u8, message: String, hint: String) -> Self {
        Self {
            code: code.into(),
            message,
            hint: Some(hint),
            exit_code,
        }
    }

    pub fn unexpected(code: &'static str, message: String) -> Self {
        Self {
            code: code.into(),
            message,
            hint: None,
            exit_code: 1,
        }
    }

    /// Returns the object that `--json` prints. The process itself ends with the exit code.
    pub fn json(&self) -> Value {
        json!({ "code": self.code, "message": self.message, "hint": self.hint })
    }

    pub fn usage(message: String) -> Self {
        Self {
            code: "usage".into(),
            message,
            hint: None,
            exit_code: 2,
        }
    }

    pub fn connect(error: &ConnectError, destination: &Destination) -> Self {
        Self::new(error.code(), 4, error.to_string(), error.hint(destination))
    }
}

impl From<ConfigError> for CliError {
    fn from(error: ConfigError) -> Self {
        let message = error.to_string();
        let (code, exit_code, hint) = match error {
            ConfigError::NoHomeDirectory(_) | ConfigError::Io { .. } => {
                return Self::unexpected("config-unavailable", message);
            }
            ConfigError::Invalid { .. } => (
                "config-invalid",
                2,
                "Correct the file by hand. Yonder has not changed it.".to_owned(),
            ),
            ConfigError::Missing(_) => (
                CONFIG_MISSING,
                2,
                "Without it, Yonder knows no server. Put the file back, or create an empty one if you have no \
                 servers any more. Then run the command again."
                    .to_owned(),
            ),
            ConfigError::ServerExists(name) => (
                "server-exists",
                2,
                format!("Choose another name, or run `yonder server remove {name}` first."),
            ),
            ConfigError::ServerNotFound(_) => (
                SERVER_NOT_FOUND,
                3,
                "Run `yonder server list` to see the names.".to_owned(),
            ),
        };
        Self::new(code, exit_code, message, hint)
    }
}

impl From<DaemonError> for CliError {
    fn from(error: DaemonError) -> Self {
        let message = error.to_string();
        let (code, hint) = match error {
            DaemonError::Config(error) => return error.into(),
            DaemonError::Registry { source, .. } if source.kind() == io::ErrorKind::InvalidData => {
                let hint = "Correct the file, or restore a copy of it. If you delete it, this \
                            machine forgets its syncs, and every server that has some treats it as \
                            another client. The error that you then get says how to go on.";
                return Self::new("state-unavailable", 1, message, hint.to_owned());
            }
            DaemonError::NoHomeDirectory(_)
            | DaemonError::StateDirectory { .. }
            | DaemonError::Registry { .. } => {
                return Self::unexpected("state-unavailable", message);
            }
            DaemonError::NotAnswering | DaemonError::EndpointFile { .. } => (
                "daemon-not-answering",
                "End the `yonder daemon run` process, and try again.",
            ),
            DaemonError::OtherBuild { .. } => {
                ("daemon-other-build", "Run `yonder daemon restart`.")
            }
            DaemonError::Start(_) => (
                "daemon-start-failed",
                "Run `yonder daemon run`, which shows what happens.",
            ),
            DaemonError::Stopped => ("daemon-stopped", "Run the command again."),
        };
        Self::new(code, 7, message, hint.to_owned())
    }
}

impl From<ServeError> for CliError {
    fn from(error: ServeError) -> Self {
        Self::unexpected("serve-failed", error.to_string())
    }
}

impl From<io::Error> for CliError {
    fn from(error: io::Error) -> Self {
        Self::unexpected(
            "output-failed",
            format!("could not print the result: {error}"),
        )
    }
}
