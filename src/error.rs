//! Errors as the command line reports them.

use std::{borrow::Cow, io};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    config::ConfigError,
    daemon::{DaemonError, registry::OpenError},
    server::ServeError,
    sync::name::SyncName,
    transport::{destination::Destination, error::ConnectError},
};

/// Error code when a server is missing from the configuration.
pub const SERVER_NOT_FOUND: &str = "server-not-found";

/// Exit code for errors when a server cannot be reached.
pub const UNAVAILABLE: u8 = 4;

/// Error code when the configuration file does not exist.
pub const CONFIG_MISSING: &str = "config-missing";

/// Hint shown when a server's disk is full.
pub const DISK_FULL_HINT: &str = "Free some space on the server's disk (Yonder keeps 16 MiB free for \
                                  itself), then run the command again.";

/// Hint shown when a local path cannot be read.
pub const UNREADABLE_HINT: &str = "Close the program that uses that path, or fix its permissions, \
                                   then run the command again. If the server does not need the path, \
                                   exclude it with `.yonderignore`.";

/// Returns the first half of a hint on starting `name`, for a caller that does not know whether the user
/// wants automatic copying.
pub fn how_to_start(name: &SyncName) -> String {
    format!(
        "Start it with `yonder sync start {name}` (add `--no-watch` if only commands should copy \
         changes)"
    )
}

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

    /// Returns the JSON object that `--json` prints, without the exit code.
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
        Self::new(
            error.code(),
            UNAVAILABLE,
            error.to_string(),
            error.hint(destination),
        )
    }
}

impl From<ConfigError> for CliError {
    fn from(error: ConfigError) -> Self {
        let message = error.to_string();

        let (code, exit_code, hint) = match error {
            ConfigError::NoHomeDirectory(_) | ConfigError::Io { .. } => {
                return Self::unexpected("config-unavailable", message);
            }
            ConfigError::Invalid { .. } => {
                return Self {
                    code: "config-invalid".into(),
                    ..Self::usage(message)
                };
            }
            ConfigError::Missing(_) => (
                CONFIG_MISSING,
                2,
                "Restore the file, because Yonder's list of servers is in it. If you no longer \
                 have any servers, create an empty file at that path."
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
                "Run `yonder server list` to see the configured servers.".to_owned(),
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
            DaemonError::Registry {
                source: OpenError::TooNew,
                ..
            } => {
                let hint =
                    "Install the newest version of Yonder on the client and on every server.";
                return Self::new("state-unavailable", 1, message, hint.to_owned());
            }
            DaemonError::Registry {
                source: OpenError::Damaged(_),
                ..
            } => {
                let hint = "Fix the file, or restore a backup of it. Do not delete it, because \
                            the servers would then refuse this client.";
                return Self::new("state-unavailable", 1, message, hint.to_owned());
            }
            DaemonError::NoHomeDirectory(_)
            | DaemonError::StateDirectory { .. }
            | DaemonError::Registry { .. } => {
                return Self::unexpected("state-unavailable", message);
            }
            DaemonError::NotAnswering | DaemonError::EndpointFile { .. } => (
                "daemon-not-answering",
                "Terminate the `yonder daemon run` process, then run the command again.",
            ),
            DaemonError::OtherBuild { .. } => (
                "daemon-other-build",
                "Run `yonder daemon restart` (this ends running flushes and `yonder exec` commands).",
            ),
            DaemonError::Start(_) => (
                "daemon-start-failed",
                "Run `yonder daemon run` to see the daemon's log output in this terminal.",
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
            format!("could not write the output: {error}"),
        )
    }
}
